pub mod feature_store;
pub mod ml_trainer;
pub mod parquet_writer;
pub mod strategy;

use std::collections::{HashMap, VecDeque};

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::config::ExchangesConfig;
use crate::market::store::MarketStore;
use crate::quant::ml_trainer::MlAutoTrainStatusSnapshot;
use crate::quant::parquet_writer::ParquetFileEntry;
use crate::types::{ExchangeId, InstrumentType, OrderBookSnapshot};

pub const FEATURE_SAMPLE_INTERVAL_MS: i64 = 15_000;
pub const LABEL_HORIZON_1M_MS: i64 = 60_000;
pub const LABEL_HORIZON_5M_MS: i64 = 300_000;
pub const LABEL_HORIZON_15M_MS: i64 = 900_000;

const MAX_SERIES_BARS: usize = 72;
const MAX_BOOK_STALENESS_MS: i64 = 25_000;
const MAX_ONCHAIN_TELEMETRY_STALENESS_MS: i64 = 90_000;
const LIQUID_VENUE_PRIORITY: [ExchangeId; 6] = [
    ExchangeId::Binance,
    ExchangeId::Okx,
    ExchangeId::Bybit,
    ExchangeId::Hyperliquid,
    ExchangeId::Hotcoin,
    ExchangeId::Astralx,
];

/// 单套规则量化策略在到期持仓窗口后的真实盘口扣费模拟验真统计。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QuantPaperStrategyStat {
    pub algorithm_key: String,
    pub label_zh: String,
    pub label_en: String,
    pub horizon_secs: u64,
    pub signals_emitted: u64,
    pub open_tickets: usize,
    pub closed_trades: u64,
    pub winning_trades: u64,
    pub win_rate_pct: Decimal,
    pub avg_realized_net_bps: Decimal,
    pub cumulative_realized_pnl_usd: Decimal,
}

/// 嵌入式列式 Parquet 特征库与规则量化策略实盘验真汇总状态快照。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FeatureStoreStatusSnapshot {
    pub enabled: bool,
    pub storage_dir: String,
    pub sample_interval_secs: u64,
    pub label_horizon_secs: u64,
    pub feature_columns_count: usize,
    pub active_symbols_tracked: usize,
    pub pending_alignment_rows: usize,
    pub matured_rows_flushed_total: u64,
    pub parquet_files_count: usize,
    pub total_disk_bytes: u64,
    pub latest_file_name: Option<String>,
    pub last_flush_at_ms: Option<i64>,
    pub files: Vec<ParquetFileEntry>,
    pub quant_paper_stats: Vec<QuantPaperStrategyStat>,
    #[serde(default)]
    pub ml_auto_train: MlAutoTrainStatusSnapshot,
}

/// 单币种在 `t0` 时刻提取的标准化量化特征与可执行买卖盘口快照。
#[derive(Debug, Clone)]
pub struct SymbolFeatureSnapshot {
    pub timestamp_ms: i64,
    pub symbol: String,
    pub primary_exchange: ExchangeId,
    pub best_bid: f64,
    pub best_ask: f64,
    pub mid_price_usd: f32,
    pub perp_taker_fee_bps: f32,
    pub spread_bps: f32,
    pub obi_top1: f32,
    pub obi_top5: f32,
    pub obi_top10: f32,
    pub book_pressure_bps: f32,
    pub depth_top5_usd_log: f32,
    pub ret_15s_bps: f32,
    pub ret_1m_bps: f32,
    pub ret_5m_bps: f32,
    pub ret_15m_bps: f32,
    pub realized_vol_5m_bps: f32,
    pub zscore_5m: f32,
    pub xs_momentum_rank: f32,
    pub lead_lag_div_bps: f32,
    pub spot_perp_basis_bps: f32,
    pub funding_rate_bps: f32,
    pub cross_funding_spread_bps: f32,
    pub hl_oi_change_1m_pct: f32,
    pub hl_oi_change_5m_pct: f32,
    pub hl_oracle_premium_bps: f32,
    pub hl_hourly_funding_bps: f32,
    pub prev_high_15m: f64,
    pub prev_low_15m: f64,
    pub consensus_venues: usize,
    pub bars_count: usize,
}

#[derive(Clone, Copy)]
struct TimedBarPoint {
    ts_ms: i64,
    mid: f64,
}

/// 维护单币种最近 18 分钟（72 个 15 秒切片）的价格与链上持仓量（OI）序列，计算动量、波动率、高低通道及爆仓去杠杆斜率。
#[derive(Default)]
pub struct RollingFeatureTracker {
    series: HashMap<String, VecDeque<TimedBarPoint>>,
    oi_series: HashMap<String, VecDeque<TimedBarPoint>>,
}

impl RollingFeatureTracker {
    /// 对全部活跃 USDT 币对采样最新多所盘口与资金费率，推进滚动序列并计算截面强弱分位。
    pub fn sample_universe(
        &mut self,
        symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<SymbolFeatureSnapshot> {
        let mut snaps = Vec::with_capacity(symbols.len());
        for sym in symbols {
            if !sym.ends_with("/USDT") {
                continue;
            }
            if let Some(snap) = self.sample_single_symbol(sym, store, exchanges, now_ms) {
                snaps.push(snap);
            }
        }
        assign_cross_sectional_ranks(&mut snaps);
        snaps
    }

    /// 返回当前已追踪的有效 USDT 币对数量。
    pub fn tracked_symbols_count(&self) -> usize {
        self.series.len()
    }

    fn sample_single_symbol(
        &mut self,
        symbol: &str,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Option<SymbolFeatureSnapshot> {
        let (primary_ex, primary_book, venue_mids) =
            select_primary_perp_and_peers(symbol, store, exchanges, now_ms)?;
        let bid = primary_book.best_bid()?.price.to_f64()?;
        let ask = primary_book.best_ask()?.price.to_f64()?;
        if bid <= 0.0 || ask <= 0.0 || ask < bid {
            return None;
        }
        let mid = 0.5 * (bid + ask);
        let spread_bps = (((ask - bid) / mid) * 10_000.0) as f32;
        let (obi1, obi5, obi10, pressure_bps, depth5_log) =
            compute_orderbook_micro_features(&primary_book, bid, ask, mid);
        let lead_lag_div_bps = compute_lead_lag_divergence_bps(&venue_mids, mid);
        let spot_perp_basis_bps =
            compute_spot_perp_basis_bps(primary_ex, symbol, mid, store, now_ms);
        let (funding_bps, cross_funding_spread_bps) =
            compute_funding_features(primary_ex, symbol, store, exchanges);

        let ring = self.series.entry(symbol.to_string()).or_default();
        let (prev_high_15m, prev_low_15m) = compute_prior_extremes(ring, mid);
        let should_append = ring.back().is_none_or(|last| {
            now_ms.saturating_sub(last.ts_ms) >= FEATURE_SAMPLE_INTERVAL_MS - 500
        });
        if should_append {
            if ring.len() >= MAX_SERIES_BARS {
                ring.pop_front();
            }
            ring.push_back(TimedBarPoint { ts_ms: now_ms, mid });
        }
        let (ret_15s, ret_1m, ret_5m, ret_15m, vol_5m, z_5m) =
            compute_rolling_return_stats(ring, mid, now_ms);
        let bars_count = ring.len();
        let (hl_oi_1m, hl_oi_5m, hl_prem_bps, hl_hourly_bps) =
            self.sample_hyperliquid_onchain_features(symbol, store, now_ms);
        let perp_fee_bps = exchanges
            .get(primary_ex)
            .perp_taker_fee_bps
            .to_f32()
            .unwrap_or(5.0);

        Some(SymbolFeatureSnapshot {
            timestamp_ms: now_ms,
            symbol: symbol.to_string(),
            primary_exchange: primary_ex,
            best_bid: bid,
            best_ask: ask,
            mid_price_usd: mid as f32,
            perp_taker_fee_bps: perp_fee_bps,
            spread_bps,
            obi_top1: obi1,
            obi_top5: obi5,
            obi_top10: obi10,
            book_pressure_bps: pressure_bps,
            depth_top5_usd_log: depth5_log,
            ret_15s_bps: ret_15s,
            ret_1m_bps: ret_1m,
            ret_5m_bps: ret_5m,
            ret_15m_bps: ret_15m,
            realized_vol_5m_bps: vol_5m,
            zscore_5m: z_5m,
            xs_momentum_rank: 0.5,
            lead_lag_div_bps,
            spot_perp_basis_bps,
            funding_rate_bps: funding_bps,
            cross_funding_spread_bps,
            hl_oi_change_1m_pct: hl_oi_1m,
            hl_oi_change_5m_pct: hl_oi_5m,
            hl_oracle_premium_bps: hl_prem_bps,
            hl_hourly_funding_bps: hl_hourly_bps,
            prev_high_15m,
            prev_low_15m,
            consensus_venues: venue_mids.len(),
            bars_count,
        })
    }

    fn sample_hyperliquid_onchain_features(
        &mut self,
        symbol: &str,
        store: &MarketStore,
        now_ms: i64,
    ) -> (f32, f32, f32, f32) {
        let Some(tel) = store.get_onchain_telemetry(ExchangeId::Hyperliquid, symbol) else {
            return (0.0, 0.0, 0.0, 0.0);
        };
        if now_ms.saturating_sub(tel.timestamp_ms) > MAX_ONCHAIN_TELEMETRY_STALENESS_MS {
            return (0.0, 0.0, 0.0, 0.0);
        }
        let cur_oi = tel.open_interest_base.to_f64().unwrap_or(0.0);
        let prem_bps = tel.oracle_premium_bps.to_f32().unwrap_or(0.0);
        let hourly_bps = tel.hourly_funding_bps.to_f32().unwrap_or(0.0);
        if cur_oi <= 0.0 {
            return (0.0, 0.0, prem_bps, hourly_bps);
        }
        let oi_ring = self.oi_series.entry(symbol.to_string()).or_default();
        let should_append = oi_ring.back().is_none_or(|last| {
            now_ms.saturating_sub(last.ts_ms) >= FEATURE_SAMPLE_INTERVAL_MS - 500
        });
        if should_append {
            if oi_ring.len() >= MAX_SERIES_BARS {
                oi_ring.pop_front();
            }
            oi_ring.push_back(TimedBarPoint {
                ts_ms: now_ms,
                mid: cur_oi,
            });
        }
        let oi_1m = compute_pct_change(oi_ring, cur_oi, now_ms - LABEL_HORIZON_1M_MS);
        let oi_5m = compute_pct_change(oi_ring, cur_oi, now_ms - LABEL_HORIZON_5M_MS);
        (oi_1m, oi_5m, prem_bps, hourly_bps)
    }
}

fn compute_pct_change(ring: &VecDeque<TimedBarPoint>, cur_val: f64, target_ts_ms: i64) -> f32 {
    let anchor = ring
        .iter()
        .rev()
        .find(|p| p.ts_ms <= target_ts_ms)
        .or_else(|| ring.front());
    match anchor {
        Some(p) if p.mid > 0.0 => (((cur_val - p.mid) / p.mid) * 100.0).clamp(-50.0, 50.0) as f32,
        _ => 0.0,
    }
}

type PrimaryPerpWithPeers = (
    ExchangeId,
    std::sync::Arc<OrderBookSnapshot>,
    Vec<(ExchangeId, f64)>,
);

fn select_primary_perp_and_peers(
    symbol: &str,
    store: &MarketStore,
    exchanges: &ExchangesConfig,
    now_ms: i64,
) -> Option<PrimaryPerpWithPeers> {
    let mut primary: Option<(ExchangeId, std::sync::Arc<OrderBookSnapshot>)> = None;
    let mut peers = Vec::with_capacity(5);
    for ex in LIQUID_VENUE_PRIORITY {
        if !exchanges.get(ex).enabled {
            continue;
        }
        let Some(book) = store.get_book(ex, symbol, InstrumentType::Perp) else {
            continue;
        };
        if now_ms.saturating_sub(book.timestamp_ms) > MAX_BOOK_STALENESS_MS {
            continue;
        }
        if let Some(mid) = book.mid_price().and_then(|d| d.to_f64()) {
            if mid > 0.0 {
                peers.push((ex, mid));
                if primary.is_none() {
                    primary = Some((ex, book));
                }
            }
        }
    }
    let (p_ex, p_book) = primary?;
    Some((p_ex, p_book, peers))
}

fn compute_orderbook_micro_features(
    book: &OrderBookSnapshot,
    bid1: f64,
    ask1: f64,
    mid: f64,
) -> (f32, f32, f32, f32, f32) {
    let sum_qty = |levels: &[crate::types::PriceLevel], n: usize| -> f64 {
        levels
            .iter()
            .take(n)
            .filter_map(|l| l.quantity.to_f64())
            .sum()
    };
    let b1 = sum_qty(&book.bids, 1);
    let a1 = sum_qty(&book.asks, 1);
    let b5 = sum_qty(&book.bids, 5);
    let a5 = sum_qty(&book.asks, 5);
    let b10 = sum_qty(&book.bids, 10);
    let a10 = sum_qty(&book.asks, 10);

    let ratio = |b: f64, a: f64| -> f32 {
        let tot = b + a;
        if tot <= 1e-12 {
            0.0
        } else {
            ((b - a) / tot).clamp(-1.0, 1.0) as f32
        }
    };
    let microprice = if (b1 + a1) > 1e-12 {
        (bid1 * a1 + ask1 * b1) / (b1 + a1)
    } else {
        mid
    };
    let pressure_bps = (((microprice - mid) / mid) * 10_000.0) as f32;
    let depth5_usd = (b5 + a5) * mid;
    let depth5_log = (1.0 + depth5_usd.max(0.0)).ln() as f32;
    (
        ratio(b1, a1),
        ratio(b5, a5),
        ratio(b10, a10),
        pressure_bps,
        depth5_log,
    )
}

fn compute_lead_lag_divergence_bps(peers: &[(ExchangeId, f64)], leader_mid: f64) -> f32 {
    if peers.len() < 2 || leader_mid <= 0.0 {
        return 0.0;
    }
    let follower_sum: f64 = peers.iter().skip(1).map(|(_, m)| *m).sum();
    let follower_avg = follower_sum / ((peers.len() - 1) as f64);
    if follower_avg <= 0.0 {
        return 0.0;
    }
    (((leader_mid - follower_avg) / follower_avg) * 10_000.0).clamp(-300.0, 300.0) as f32
}

fn compute_spot_perp_basis_bps(
    ex: ExchangeId,
    symbol: &str,
    perp_mid: f64,
    store: &MarketStore,
    now_ms: i64,
) -> f32 {
    let Some(spot_book) = store.get_book(ex, symbol, InstrumentType::Spot) else {
        return 0.0;
    };
    if now_ms.saturating_sub(spot_book.timestamp_ms) > MAX_BOOK_STALENESS_MS {
        return 0.0;
    }
    let Some(spot_mid) = spot_book.mid_price().and_then(|d| d.to_f64()) else {
        return 0.0;
    };
    if spot_mid <= 0.0 {
        return 0.0;
    }
    (((perp_mid - spot_mid) / spot_mid) * 10_000.0).clamp(-300.0, 300.0) as f32
}

fn compute_funding_features(
    primary_ex: ExchangeId,
    symbol: &str,
    store: &MarketStore,
    exchanges: &ExchangesConfig,
) -> (f32, f32) {
    let primary_bps = store
        .get_funding(primary_ex, symbol)
        .and_then(|f| f.funding_rate_bps().to_f32())
        .unwrap_or(0.0);
    let mut min_f = f32::MAX;
    let mut max_f = f32::MIN;
    let mut cnt = 0usize;
    for ex in LIQUID_VENUE_PRIORITY {
        if !exchanges.get(ex).enabled {
            continue;
        }
        if let Some(bps) = store
            .get_funding(ex, symbol)
            .and_then(|f| f.funding_rate_bps().to_f32())
        {
            min_f = min_f.min(bps);
            max_f = max_f.max(bps);
            cnt += 1;
        }
    }
    let spread = if cnt >= 2 { max_f - min_f } else { 0.0 };
    (primary_bps, spread)
}

fn compute_prior_extremes(ring: &VecDeque<TimedBarPoint>, fallback_mid: f64) -> (f64, f64) {
    if ring.is_empty() {
        return (fallback_mid, fallback_mid);
    }
    let mut hi = f64::MIN;
    let mut lo = f64::MAX;
    for pt in ring.iter() {
        hi = hi.max(pt.mid);
        lo = lo.min(pt.mid);
    }
    (hi, lo)
}

fn compute_rolling_return_stats(
    ring: &VecDeque<TimedBarPoint>,
    cur_mid: f64,
    now_ms: i64,
) -> (f32, f32, f32, f32, f32, f32) {
    let lookup_ret = |horizon_ms: i64| -> f32 {
        let target_ts = now_ms - horizon_ms;
        let anchor = ring
            .iter()
            .rev()
            .find(|p| p.ts_ms <= target_ts)
            .or_else(|| ring.front());
        match anchor {
            Some(p) if p.mid > 0.0 => (((cur_mid - p.mid) / p.mid) * 10_000.0) as f32,
            _ => 0.0,
        }
    };
    let r15s = lookup_ret(FEATURE_SAMPLE_INTERVAL_MS);
    let r1m = lookup_ret(LABEL_HORIZON_1M_MS);
    let r5m = lookup_ret(LABEL_HORIZON_5M_MS);
    let r15m = lookup_ret(LABEL_HORIZON_15M_MS);

    let recent_5m: Vec<f64> = ring.iter().rev().skip(1).take(20).map(|p| p.mid).collect();
    if recent_5m.len() < 3 {
        return (r15s, r1m, r5m, r15m, 5.0, 0.0);
    }
    let mean_p: f64 = recent_5m.iter().sum::<f64>() / (recent_5m.len() as f64);
    let var_p: f64 = recent_5m
        .iter()
        .map(|p| {
            let d = ((*p - mean_p) / mean_p.max(1e-12)) * 10_000.0;
            d * d
        })
        .sum::<f64>()
        / ((recent_5m.len() - 1) as f64);
    let std_bps = var_p.sqrt().max(2.5);
    let cur_dev_bps = ((cur_mid - mean_p) / mean_p.max(1e-12)) * 10_000.0;
    let zscore = (cur_dev_bps / std_bps).clamp(-8.0, 8.0) as f32;
    (r15s, r1m, r5m, r15m, std_bps as f32, zscore)
}

fn assign_cross_sectional_ranks(snaps: &mut [SymbolFeatureSnapshot]) {
    let n = snaps.len();
    if n <= 1 {
        return;
    }
    let mut scored: Vec<(usize, f32)> = snaps
        .iter()
        .enumerate()
        .map(|(i, s)| (i, s.ret_15m_bps / s.realized_vol_5m_bps.max(4.0)))
        .collect();
    scored.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
    let denom = (n - 1) as f32;
    for (rank, (orig_idx, _)) in scored.into_iter().enumerate() {
        snaps[orig_idx].xs_momentum_rank = (rank as f32) / denom;
    }
}
