use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arb_types::split_symbol;
use parking_lot::RwLock;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

/// 确定性 64 位 FNV-1a 哈希函数，确保分布式多节点对同一币对的分片映射完全一致。
pub fn fnv1a_hash64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// 按基础资产亲和性（如 `"ETH/BTC"` 与 `"ETH/USDT"` 共享 `"ETH"`）将交易对映射至分片 `[0..num_shards)`。
pub fn consistent_shard_for_symbol(symbol: &str, num_shards: usize) -> usize {
    let shards = num_shards.max(1);
    let partition_key = split_symbol(symbol).map(|(base, _)| base).unwrap_or(symbol);
    (fnv1a_hash64(partition_key.as_bytes()) as usize) % shards
}

/// 单个交易对的零拷贝路由分发表项：使用 `Arc` 切片与驻留字符串，使热路径查询仅产生原子引用计数增减。
#[derive(Debug, Clone)]
pub struct SymbolDispatchEntry {
    pub interned_symbol: Arc<str>,
    pub shard_id: usize,
    pub strategy_ids: Arc<[String]>,
    pub triangle_indices: Arc<[usize]>,
}

#[derive(Debug, Clone)]
struct DispatchTableInner {
    num_shards: usize,
    entries: HashMap<String, SymbolDispatchEntry>,
    total_strategies: usize,
    total_bindings: usize,
    pruned_pct: Decimal,
}

/// RCU 风格 `O(1)` 币对到策略实例与三角环路的倒排路由索引，消除逐帧全表扫描与字符串重复分配。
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

    /// 当路由规则、策略租约或分片数变更时，在后台构建新表并原子替换 RCU 指针。
    pub fn rebuild(
        &self,
        enabled_symbols: &[String],
        strategy_bindings: &[(String, Vec<String>)],
        triangles: &[(String, String, String)],
        num_shards: usize,
    ) {
        let shards = num_shards.clamp(1, 64);
        let all_syms = collect_all_indexed_symbols(enabled_symbols, strategy_bindings, triangles);
        let (entries, total_bindings) =
            build_dispatch_entries(&all_syms, strategy_bindings, triangles, shards);
        let pruned_pct = compute_pruned_pct(entries.len(), strategy_bindings.len(), total_bindings);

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
        self.resolve_shard_and_symbol(symbol).0
    }

    /// 同时在一次读锁快照中解析目标分片编号与预驻留的 `Arc<str>` 符号，实现热路径零堆分配入队。
    pub fn resolve_shard_and_symbol(&self, symbol: &str) -> (usize, Option<Arc<str>>) {
        let snap = Arc::clone(&self.inner.read());
        match snap.entries.get(symbol) {
            Some(entry) => (entry.shard_id, Some(Arc::clone(&entry.interned_symbol))),
            None => (consistent_shard_for_symbol(symbol, snap.num_shards), None),
        }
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

fn collect_all_indexed_symbols(
    enabled_symbols: &[String],
    strategy_bindings: &[(String, Vec<String>)],
    triangles: &[(String, String, String)],
) -> HashSet<String> {
    let mut all_syms: HashSet<String> = enabled_symbols.iter().cloned().collect();
    for (_, syms) in strategy_bindings {
        for sym in syms {
            all_syms.insert(sym.clone());
        }
    }
    for (l1, l2, l3) in triangles {
        all_syms.insert(l1.clone());
        all_syms.insert(l2.clone());
        all_syms.insert(l3.clone());
    }
    all_syms
}

fn build_dispatch_entries(
    all_syms: &HashSet<String>,
    strategy_bindings: &[(String, Vec<String>)],
    triangles: &[(String, String, String)],
    shards: usize,
) -> (HashMap<String, SymbolDispatchEntry>, usize) {
    let mut strat_map: HashMap<String, Vec<String>> = HashMap::with_capacity(all_syms.len());
    let mut tri_map: HashMap<String, Vec<usize>> = HashMap::with_capacity(all_syms.len());

    let mut total_bindings = 0usize;
    for (inst_id, syms) in strategy_bindings {
        for sym in syms {
            if all_syms.contains(sym) {
                let list = strat_map.entry(sym.clone()).or_default();
                if !list.contains(inst_id) {
                    list.push(inst_id.clone());
                    total_bindings += 1;
                }
            }
        }
    }

    for (idx, (l1, l2, l3)) in triangles.iter().enumerate() {
        for leg_sym in [l1, l2, l3] {
            if all_syms.contains(leg_sym) {
                let list = tri_map.entry(leg_sym.clone()).or_default();
                if !list.contains(&idx) {
                    list.push(idx);
                }
            }
        }
    }

    let mut entries = HashMap::with_capacity(all_syms.len());
    for sym in all_syms {
        let strats = strat_map.remove(sym).unwrap_or_default();
        let tris = tri_map.remove(sym).unwrap_or_default();
        entries.insert(
            sym.clone(),
            SymbolDispatchEntry {
                interned_symbol: Arc::from(sym.as_str()),
                shard_id: consistent_shard_for_symbol(sym, shards),
                strategy_ids: Arc::from(strats),
                triangle_indices: Arc::from(tris),
            },
        );
    }
    (entries, total_bindings)
}

fn compute_pruned_pct(n_entries: usize, m_strategies: usize, total_bindings: usize) -> Decimal {
    let n_pairs = n_entries.max(1);
    let m_strats = m_strategies.max(1);
    let naive_per_tick = (n_pairs * m_strats) as u64;
    let avg_targeted_per_tick = ((total_bindings as f64) / (n_pairs as f64)).max(1.0);
    let pruned_ratio = (1.0 - (avg_targeted_per_tick / (naive_per_tick as f64))).clamp(0.0, 0.9999);
    Decimal::from_f64_retain(pruned_ratio * 100.0)
        .unwrap_or(dec!(95.0))
        .round_dp(2)
}
