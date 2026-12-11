use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use parking_lot::Mutex;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio::sync::watch;

use crate::config::FeedMode;
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::types::{
    ExchangeId, FeedSource, FundingRateTick, InstrumentType, OrderBookSnapshot, PriceLevel,
};

#[derive(Debug, Clone)]
pub enum InjectedScenario {
    SpatialDislocation {
        symbol: String,
        cheap_exchange: ExchangeId,
        rich_exchange: ExchangeId,
        spread_bps: Decimal,
    },
    FundingSpike {
        symbol: String,
        exchange: ExchangeId,
        funding_rate_bps: Decimal,
    },
    TriangularDislocation {
        exchange: ExchangeId,
        cross_symbol: String,
        discount_bps: Decimal,
    },
    /// Simulates a single-venue liquidity vacuum / flash-wick dislocation while keeping the other 2 anchor venues steady
    WickDislocation {
        symbol: String,
        target_exchange: ExchangeId,
        wick_drop_bps: Decimal,
    },
}

#[derive(Clone)]
pub struct SimulationController {
    pending: Arc<Mutex<Vec<(InjectedScenario, i64)>>>,
    seq: Arc<AtomicU64>,
}

impl Default for SimulationController {
    fn default() -> Self {
        Self::new()
    }
}

impl SimulationController {
    pub fn new() -> Self {
        Self {
            pending: Arc::new(Mutex::new(Vec::new())),
            seq: Arc::new(AtomicU64::new(1)),
        }
    }

    pub fn inject(&self, scenario: InjectedScenario, duration_ms: i64) {
        let expires_at = Utc::now().timestamp_millis() + duration_ms;
        self.pending.lock().push((scenario, expires_at));
    }

    fn active_scenarios(&self, now_ms: i64) -> Vec<InjectedScenario> {
        let mut guard = self.pending.lock();
        guard.retain(|(_, exp)| *exp > now_ms);
        guard.iter().map(|(s, _)| s.clone()).collect()
    }

    fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::Relaxed)
    }
}

pub async fn run_market_simulator(
    config_mgr: ConfigManager,
    store: MarketStore,
    controller: SimulationController,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut rng = StdRng::from_entropy();
    let mut fair_prices: HashMap<String, f64> = HashMap::from([
        ("BTC/USDT".to_string(), 95_200.0),
        ("ETH/USDT".to_string(), 3_420.0),
        ("SOL/USDT".to_string(), 192.5),
        ("BNB/USDT".to_string(), 685.0),
        ("ARB/USDT".to_string(), 0.985),
        ("XRP/USDT".to_string(), 2.38),
        ("DOGE/USDT".to_string(), 0.382),
        ("PAXG/USDT".to_string(), 2_685.0),
        ("HYPE/USDT".to_string(), 24.50),
        ("USDC/USDT".to_string(), 1.0000),
        ("FDUSD/USDT".to_string(), 0.9999),
    ]);

    let mut venue_offsets_bps: HashMap<(ExchangeId, String), f64> = HashMap::new();
    let mut funding_bps_state: HashMap<(ExchangeId, String), f64> = HashMap::new();

    for ex in ExchangeId::ALL {
        for sym in [
            "BTC/USDT",
            "ETH/USDT",
            "SOL/USDT",
            "ARB/USDT",
            "PAXG/USDT",
            "HYPE/USDT",
        ] {
            funding_bps_state.insert((ex, sym.to_string()), rng.gen_range(1.2..3.6));
        }
    }

    if config_mgr.get().feed_mode == FeedMode::HybridAuto {
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(2_500)) => {}
            _ = shutdown.changed() => return,
        }
    }

    let mut tick_interval = tokio::time::interval(Duration::from_millis(200));
    let mut tick_count: u64 = 0;

    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            _ = tick_interval.tick() => {
                tick_count += 1;
                let config = config_mgr.get();
                let now_ms = Utc::now().timestamp_millis();
                let active = controller.active_scenarios(now_ms);

                // In pure Live mode, only act if operator explicitly injected a simulation drill
                if config.feed_mode == FeedMode::Live && active.is_empty() {
                    continue;
                }

                for sym in [
                    "BTC/USDT",
                    "ETH/USDT",
                    "SOL/USDT",
                    "ARB/USDT",
                    "XRP/USDT",
                    "DOGE/USDT",
                    "PAXG/USDT",
                    "HYPE/USDT",
                ] {
                    if let Some(live_mid) = store.live_reference_mid(sym).and_then(|d| d.to_f64()) {
                        fair_prices.insert(sym.to_string(), live_mid);
                    } else if let Some(price) = fair_prices.get_mut(sym) {
                        let shock = rng.gen_range(-0.00045..0.00045);
                        *price = (*price * (1.0 + shock)).max(0.01);
                    }
                }

                let btc = fair_prices["BTC/USDT"];
                let eth = fair_prices["ETH/USDT"];
                let sol = fair_prices["SOL/USDT"];
                fair_prices.insert("ETH/BTC".to_string(), eth / btc);
                fair_prices.insert("SOL/BTC".to_string(), sol / btc);
                fair_prices.insert("SOL/ETH".to_string(), sol / eth);

                let natural_pulse = tick_count.is_multiple_of(25);
                let enabled_exchanges = config.exchanges.enabled_exchanges();

                let mut sim_symbols = config.symbols.clone();
                for extra in [
                    "ARB/USDT",
                    "PAXG/USDT",
                    "HYPE/USDT",
                    "USDC/USDT",
                    "FDUSD/USDT",
                ] {
                    if !sim_symbols.iter().any(|s| s == extra) {
                        sim_symbols.push(extra.to_string());
                    }
                }

                for &ex in &enabled_exchanges {
                    for sym in &sim_symbols {
                        let Some(&base_fair) = fair_prices.get(sym) else {
                            continue;
                        };

                        let is_stable = sym == "USDC/USDT" || sym == "FDUSD/USDT";
                        let offset = venue_offsets_bps.entry((ex, sym.clone())).or_insert(0.0);
                        if is_stable {
                            *offset = *offset * 0.5 + rng.gen_range(-0.25..0.25);
                        } else {
                            *offset = *offset * 0.72 + rng.gen_range(-2.2..2.2);
                        }

                        if natural_pulse && ex == ExchangeId::Bybit && sym == "BTC/USDT" {
                            *offset += if rng.gen_bool(0.5) { 26.0 } else { -26.0 };
                        }
                        if tick_count.is_multiple_of(29)
                            && ex == ExchangeId::Astralx
                            && sym == "SOL/USDT"
                        {
                            *offset += if rng.gen_bool(0.5) { 28.0 } else { -28.0 };
                        }
                        if tick_count.is_multiple_of(31) && ex == ExchangeId::Bybit && sym == "ARB/USDT" {
                            *offset += 29.0;
                        }
                        if tick_count.is_multiple_of(37) && ex == ExchangeId::Binance && sym == "ETH/BTC" {
                            *offset -= 32.0;
                        }
                        if tick_count.is_multiple_of(43)
                            && ex == ExchangeId::Astralx
                            && sym == "ETH/USDT"
                        {
                            *offset -= 27.0;
                        }

                        let mut forced_override = false;
                        let mut applied_offset_bps = *offset;
                        for scen in &active {
                            match scen {
                                InjectedScenario::SpatialDislocation {
                                    symbol,
                                    cheap_exchange,
                                    rich_exchange,
                                    spread_bps,
                                } if symbol == sym => {
                                    let half = spread_bps.to_f64().unwrap_or(30.0) / 2.0;
                                    if *cheap_exchange == ex {
                                        applied_offset_bps = -half;
                                        forced_override = true;
                                    } else if *rich_exchange == ex {
                                        applied_offset_bps = half;
                                        forced_override = true;
                                    }
                                }
                                InjectedScenario::TriangularDislocation {
                                    exchange,
                                    cross_symbol,
                                    discount_bps,
                                } if *exchange == ex && cross_symbol == sym => {
                                    applied_offset_bps = -discount_bps.to_f64().unwrap_or(38.0);
                                    forced_override = true;
                                }
                                InjectedScenario::WickDislocation {
                                    symbol,
                                    target_exchange,
                                    wick_drop_bps,
                                } if symbol == sym => {
                                    if *target_exchange == ex {
                                        applied_offset_bps =
                                            -wick_drop_bps.to_f64().unwrap_or(320.0);
                                    } else {
                                        // Hold anchor venues tight near fair value so Dual-Anchor Consensus passes cleanly
                                        applied_offset_bps = 0.0;
                                    }
                                    forced_override = true;
                                }
                                _ => {}
                            }
                        }

                        let should_write_spot = forced_override
                            || config.feed_mode == FeedMode::Simulated
                            || (config.feed_mode == FeedMode::HybridAuto
                                && !store.has_fresh_live_book(ex, sym, InstrumentType::Spot, 30_000));

                        if should_write_spot {
                            let mid = base_fair * (1.0 + applied_offset_bps / 10_000.0);
                            let book = build_synthetic_book(
                                ex,
                                sym,
                                InstrumentType::Spot,
                                mid,
                                now_ms,
                                controller.next_seq(),
                            );
                            store.update_book(book);
                        }
                    }

                    for sym in [
                        "BTC/USDT",
                        "ETH/USDT",
                        "SOL/USDT",
                        "PAXG/USDT",
                        "HYPE/USDT",
                    ] {
                        let spot_mid = store
                            .get_book(ex, sym, InstrumentType::Spot)
                            .and_then(|b| b.mid_price())
                            .and_then(|d| d.to_f64())
                            .unwrap_or(fair_prices[sym]);

                        let f_bps = funding_bps_state
                            .entry((ex, sym.to_string()))
                            .or_insert(2.0);
                        *f_bps = (*f_bps * 0.94 + rng.gen_range(-0.25..0.32)).clamp(-4.0, 7.5);

                        let mut forced_funding: Option<f64> = None;
                        for scen in &active {
                            if let InjectedScenario::FundingSpike {
                                symbol,
                                exchange,
                                funding_rate_bps,
                            } = scen
                            {
                                if symbol == sym && *exchange == ex {
                                    forced_funding = Some(funding_rate_bps.to_f64().unwrap_or(6.5));
                                }
                            }
                        }

                        let active_f_bps = forced_funding.unwrap_or(*f_bps);
                        let perp_basis_bps = active_f_bps * 0.8 + 1.5;
                        let perp_mid = spot_mid * (1.0 + perp_basis_bps / 10_000.0);

                        let has_wick_drill = active.iter().any(|s| {
                            matches!(s, InjectedScenario::WickDislocation { symbol, .. } if symbol == sym)
                        });
                        let should_write_perp = forced_funding.is_some()
                            || has_wick_drill
                            || config.feed_mode == FeedMode::Simulated
                            || (config.feed_mode == FeedMode::HybridAuto
                                && !store.has_fresh_live_book(ex, sym, InstrumentType::Perp, 30_000));

                        if should_write_perp {
                            let perp_book = build_synthetic_book(
                                ex,
                                sym,
                                InstrumentType::Perp,
                                perp_mid,
                                now_ms,
                                controller.next_seq(),
                            );
                            store.update_book(perp_book);
                        }

                        let should_write_funding = forced_funding.is_some()
                            || config.feed_mode == FeedMode::Simulated
                            || (config.feed_mode == FeedMode::HybridAuto
                                && !store.has_fresh_live_funding(ex, sym, 60_000));

                        if should_write_funding {
                            let is_hl = ex == ExchangeId::Hyperliquid;
                            let raw_rate = if is_hl {
                                (active_f_bps / 8.0) / 10_000.0
                            } else {
                                active_f_bps / 10_000.0
                            };
                            let rate_dec = Decimal::from_f64(raw_rate).unwrap_or(dec!(0.0002));
                            let mark_dec =
                                Decimal::from_f64(perp_mid).unwrap_or(dec!(1)).round_dp(4);
                            let idx_dec =
                                Decimal::from_f64(spot_mid).unwrap_or(dec!(1)).round_dp(4);
                            let interval_ms = if is_hl { 3_600_000 } else { 28_800_000 };
                            let next_funding_ms = ((now_ms / interval_ms) + 1) * interval_ms;
                            if is_hl {
                                store.set_funding_interval_hours(ex, sym, 1);
                            }

                            store.update_funding(FundingRateTick {
                                exchange: ex,
                                symbol: sym.to_string(),
                                funding_rate: rate_dec.round_dp(6),
                                mark_price: mark_dec,
                                index_price: idx_dec,
                                next_funding_time_ms: next_funding_ms,
                                timestamp_ms: now_ms,
                                source: FeedSource::Simulated,
                            });
                            if is_hl {
                                let oi_base = Decimal::from_f64((1_500_000.0 / perp_mid).max(10.0))
                                    .unwrap_or(dec!(100))
                                    .round_dp(2);
                                let prem_bps = Decimal::from_f64(perp_basis_bps)
                                    .unwrap_or(Decimal::ZERO)
                                    .round_dp(2);
                                store.update_onchain_telemetry(
                                    crate::types::OnchainPerpTelemetry {
                                        exchange: ex,
                                        symbol: sym.to_string(),
                                        open_interest_base: oi_base,
                                        day_notional_volume_usd: dec!(45000000),
                                        oracle_price: idx_dec,
                                        mark_price: mark_dec,
                                        oracle_premium_bps: prem_bps,
                                        impact_bid_price: mark_dec,
                                        impact_ask_price: mark_dec,
                                        hourly_funding_bps: (rate_dec * dec!(10000)).round_dp(4),
                                        funding_interval_hours: 1,
                                        timestamp_ms: now_ms,
                                    },
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}

fn build_synthetic_book(
    exchange: ExchangeId,
    symbol: &str,
    instrument: InstrumentType,
    mid: f64,
    timestamp_ms: i64,
    sequence: u64,
) -> OrderBookSnapshot {
    let decimals = if mid >= 1000.0 {
        2
    } else if mid >= 1.0 {
        4
    } else {
        6
    };

    let half_spread_bps = 0.8;
    let usd_ref = if symbol.ends_with("/USDT") {
        mid
    } else if symbol.starts_with("ETH/") {
        3_400.0
    } else {
        190.0
    };
    let base_unit_qty = (8_000.0 / usd_ref.max(0.01)).max(0.05);

    let mut bids = Vec::with_capacity(5);
    let mut asks = Vec::with_capacity(5);

    for lvl in 0..5 {
        let step_bps = half_spread_bps + (lvl as f64) * 1.1;
        let bid_p = mid * (1.0 - step_bps / 10_000.0);
        let ask_p = mid * (1.0 + step_bps / 10_000.0);
        let qty = base_unit_qty * (1.0 + (lvl as f64) * 0.45);

        let bid_dec = Decimal::from_f64(bid_p)
            .unwrap_or(dec!(1))
            .round_dp(decimals);
        let ask_dec = Decimal::from_f64(ask_p)
            .unwrap_or(dec!(1))
            .round_dp(decimals);
        let qty_dec = Decimal::from_f64(qty).unwrap_or(dec!(1)).round_dp(4);

        bids.push(PriceLevel::new(bid_dec, qty_dec));
        asks.push(PriceLevel::new(ask_dec, qty_dec));
    }

    OrderBookSnapshot {
        exchange,
        symbol: symbol.to_string(),
        instrument,
        bids,
        asks,
        timestamp_ms,
        sequence,
        source: FeedSource::Simulated,
    }
}
