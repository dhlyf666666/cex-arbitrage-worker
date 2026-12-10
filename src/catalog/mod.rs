use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use parking_lot::RwLock;
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::types::{split_symbol, AssetWalletStatus, ExchangeId, InstrumentType};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstrumentSpec {
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub base_asset: String,
    pub quote_asset: String,
    pub price_tick: Decimal,
    pub qty_step: Decimal,
    pub min_qty: Decimal,
    pub min_notional_usd: Decimal,
    /// Base asset units per 1 contract (1.0 for Spot/Linear base-denominated; 0.01 BTC on OKX BTC-USDT-SWAP)
    pub contract_multiplier: Decimal,
    /// Dynamic funding settlement cycle (1h, 4h, or 8h)
    pub funding_interval_hours: u32,
    /// Base-asset deposit status on `exchange` (e.g. `BTC` on `BTC/USDT`)
    pub deposit_enabled: bool,
    /// Base-asset withdrawal status on `exchange` (e.g. `BTC` on `BTC/USDT`)
    pub withdraw_enabled: bool,
    /// Quote-asset deposit status on `exchange` (e.g. `USDT` on `BTC/USDT`, or `BTC` on `ETH/BTC`)
    #[serde(default = "default_chain_open")]
    pub quote_deposit_enabled: bool,
    /// Quote-asset withdrawal status on `exchange` (e.g. `USDT` on `BTC/USDT`, or `BTC` on `ETH/BTC`)
    #[serde(default = "default_chain_open")]
    pub quote_withdraw_enabled: bool,
}

impl InstrumentSpec {
    /// Effective minimum base-asset increment per order step (`qty_step * contract_multiplier`).
    pub fn effective_base_step(&self) -> Decimal {
        (self.qty_step * self.contract_multiplier).normalize()
    }

    /// Effective minimum order size expressed in base-asset units (`min_qty * contract_multiplier`).
    pub fn effective_min_base_qty(&self) -> Decimal {
        (self.min_qty * self.contract_multiplier).normalize()
    }

    /// Floors a base quantity to an exact valid multiple of `effective_base_step()`.
    pub fn floor_base_qty(&self, raw_base_qty: Decimal) -> Decimal {
        let step = self.effective_base_step();
        if step <= Decimal::ZERO || raw_base_qty <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let steps = (raw_base_qty / step).floor();
        (steps * step).normalize()
    }

    /// Rounds a limit price cleanly to `price_tick` (buy ceilings slightly or floors cleanly).
    pub fn round_price_to_tick(&self, raw_price: Decimal, round_up: bool) -> Decimal {
        if self.price_tick <= Decimal::ZERO || raw_price <= Decimal::ZERO {
            return raw_price;
        }
        let ratio = raw_price / self.price_tick;
        let ticks = if round_up {
            ratio.ceil()
        } else {
            ratio.floor()
        };
        (ticks * self.price_tick).normalize()
    }
}

fn default_chain_open() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChainNetworkRoute {
    pub asset: String,
    pub chain: String,
    pub binance_open: bool,
    pub okx_open: bool,
    pub bybit_open: bool,
    #[serde(default = "default_chain_open")]
    pub astralx_open: bool,
    #[serde(default = "default_chain_open")]
    pub hotcoin_open: bool,
    pub withdraw_fee_asset: Decimal,
    pub withdraw_fee_usd: Decimal,
    pub confirmations: u32,
    pub eta_secs: u32,
}

impl ChainNetworkRoute {
    pub fn is_open_on(&self, ex: ExchangeId) -> bool {
        match ex {
            ExchangeId::Binance => self.binance_open,
            ExchangeId::Okx => self.okx_open,
            ExchangeId::Bybit => self.bybit_open,
            ExchangeId::Astralx => self.astralx_open,
            ExchangeId::Hotcoin => self.hotcoin_open,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuantizedDualLegPlan {
    /// Exact net hedged base quantity matched across both Leg A and Leg B
    pub matched_net_base_qty: Decimal,
    /// Actual buy leg order quantity (grossed up when Spot Buy fee is deducted in Base Asset!)
    pub buy_order_base_qty: Decimal,
    /// Actual sell leg order quantity
    pub sell_order_base_qty: Decimal,
    /// Common base-asset step multiple used
    pub common_base_step: Decimal,
    /// Residual base-asset dust remaining after step quantization (if any)
    pub expected_base_dust: Decimal,
    pub buy_ioc_limit_price: Decimal,
    pub sell_ioc_limit_price: Decimal,
}

/// Computes the coarser / common multiple of two decimal step sizes (powers of 10 or integer multiples).
pub fn common_base_step(step_a: Decimal, step_b: Decimal) -> Decimal {
    let a = step_a.abs().normalize();
    let b = step_b.abs().normalize();
    if a.is_zero() {
        return b;
    }
    if b.is_zero() {
        return a;
    }
    let larger = a.max(b);
    let smaller = a.min(b);
    if (larger % smaller).is_zero() {
        larger
    } else {
        // Compute LCM at shared scale
        let scale = a.scale().max(b.scale());
        let factor = Decimal::from(10u64.pow(scale));
        let ia = (a * factor).to_string().parse::<u64>().unwrap_or(1).max(1);
        let ib = (b * factor).to_string().parse::<u64>().unwrap_or(1).max(1);
        let gcd = gcd_u64(ia, ib);
        let lcm = (ia / gcd).saturating_mul(ib);
        (Decimal::from(lcm) / factor).normalize()
    }
}

fn gcd_u64(mut a: u64, mut b: u64) -> u64 {
    while b != 0 {
        let t = b;
        b = a % b;
        a = t;
    }
    a.max(1)
}

/// Quantizes a dual-leg arbitrage order across two exchanges, aligning contract/lot steps,
/// applying Spot Fee-in-Base Gross-Up when `buy_fee_deducted_in_base` is true, and computing
/// tick-aligned IOC Limit slippage-cap prices.
pub fn quantize_dual_leg(
    buy_spec: &InstrumentSpec,
    sell_spec: &InstrumentSpec,
    target_notional_usd: Decimal,
    expected_buy_price: Decimal,
    expected_sell_price: Decimal,
    max_slippage_bps: Decimal,
    buy_fee_rate_in_base: Option<Decimal>,
) -> Option<QuantizedDualLegPlan> {
    if expected_buy_price <= Decimal::ZERO || expected_sell_price <= Decimal::ZERO {
        return None;
    }

    let c_step = common_base_step(
        buy_spec.effective_base_step(),
        sell_spec.effective_base_step(),
    );
    if c_step <= Decimal::ZERO {
        return None;
    }

    let raw_base = target_notional_usd / expected_buy_price;
    let matched_net = ((raw_base / c_step).floor() * c_step).normalize();
    if matched_net <= Decimal::ZERO {
        return None;
    }

    // If Spot Buy deducts fee in Base Asset (no BNB/OKB discount), gross up buy leg so net received >= matched_net!
    let (buy_qty, dust) = match buy_fee_rate_in_base {
        Some(rate) if rate > Decimal::ZERO && rate < dec!(0.05) => {
            let needed_gross = matched_net / (dec!(1) - rate);
            let buy_step = buy_spec.effective_base_step();
            let steps = (needed_gross / buy_step).ceil();
            let quantized_gross = (steps * buy_step).normalize();
            let net_after_fee = quantized_gross * (dec!(1) - rate);
            let residual_dust = (net_after_fee - matched_net).max(Decimal::ZERO);
            (quantized_gross, residual_dust.round_dp(8))
        }
        _ => (matched_net, Decimal::ZERO),
    };

    let sell_qty = matched_net;

    // Validate exchange minimums in base-asset units
    if buy_qty < buy_spec.effective_min_base_qty() || sell_qty < sell_spec.effective_min_base_qty()
    {
        return None;
    }
    if buy_qty * expected_buy_price < buy_spec.min_notional_usd
        || sell_qty * expected_sell_price < sell_spec.min_notional_usd
    {
        return None;
    }

    let slip_mult = max_slippage_bps.max(dec!(1.0)) / dec!(10000);
    let buy_cap = buy_spec.round_price_to_tick(expected_buy_price * (dec!(1) + slip_mult), false);
    let sell_floor =
        sell_spec.round_price_to_tick(expected_sell_price * (dec!(1) - slip_mult), true);

    Some(QuantizedDualLegPlan {
        matched_net_base_qty: matched_net,
        buy_order_base_qty: buy_qty,
        sell_order_base_qty: sell_qty,
        common_base_step: c_step,
        expected_base_dust: dust,
        buy_ioc_limit_price: buy_cap,
        sell_ioc_limit_price: sell_floor,
    })
}

type SpecKey = (ExchangeId, String, InstrumentType);
type WalletKey = (ExchangeId, String);

fn asset_priority_rank(asset: &str) -> u8 {
    match asset {
        "USDT" => 0,
        "BTC" => 1,
        "ETH" => 2,
        "SOL" => 3,
        "BNB" => 4,
        "ARB" => 5,
        "XRP" => 6,
        "DOGE" => 7,
        "USDC" => 8,
        "FDUSD" => 9,
        _ => 50,
    }
}

#[derive(Clone)]
pub struct InstrumentCatalog {
    specs: Arc<RwLock<HashMap<SpecKey, InstrumentSpec>>>,
    wallets: Arc<RwLock<HashMap<WalletKey, (bool, bool)>>>,
    chains: Arc<RwLock<Vec<ChainNetworkRoute>>>,
    http: Client,
}

impl Default for InstrumentCatalog {
    fn default() -> Self {
        Self::new()
    }
}

impl InstrumentCatalog {
    pub fn new() -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(4))
            .build()
            .expect("http client");
        let cat = Self {
            specs: Arc::new(RwLock::new(HashMap::new())),
            wallets: Arc::new(RwLock::new(HashMap::new())),
            chains: Arc::new(RwLock::new(Vec::new())),
            http,
        };
        cat.seed_builtin_catalog();
        cat
    }

    fn seed_builtin_catalog(&self) {
        let pairs: Vec<(&str, Decimal, Decimal, Decimal, Decimal)> = vec![
            // (symbol, price_tick, spot_qty_step, okx_swap_ct_val, min_notional)
            ("BTC/USDT", dec!(0.01), dec!(0.00001), dec!(0.01), dec!(10)),
            ("ETH/USDT", dec!(0.01), dec!(0.0001), dec!(0.1), dec!(10)),
            ("SOL/USDT", dec!(0.01), dec!(0.01), dec!(1.0), dec!(5)),
            ("BNB/USDT", dec!(0.01), dec!(0.001), dec!(0.01), dec!(5)),
            ("XRP/USDT", dec!(0.0001), dec!(0.1), dec!(100.0), dec!(5)),
            ("DOGE/USDT", dec!(0.00001), dec!(1.0), dec!(1000.0), dec!(5)),
            ("ARB/USDT", dec!(0.0001), dec!(0.1), dec!(10.0), dec!(5)),
            ("ETH/BTC", dec!(0.00001), dec!(0.0001), dec!(1.0), dec!(5)),
            ("SOL/BTC", dec!(0.000001), dec!(0.01), dec!(1.0), dec!(5)),
            ("SOL/ETH", dec!(0.00001), dec!(0.01), dec!(1.0), dec!(5)),
            ("USDC/USDT", dec!(0.0001), dec!(1.0), dec!(1.0), dec!(5)),
            ("FDUSD/USDT", dec!(0.0001), dec!(1.0), dec!(1.0), dec!(5)),
        ];

        let mut map = self.specs.write();
        let mut wallet_map = self.wallets.write();
        for (sym, tick, step, okx_ct, min_not) in pairs {
            let (base, quote) = split_symbol(sym).unwrap_or(("BTC", "USDT"));
            for ex in ExchangeId::ALL {
                wallet_map
                    .entry((ex, base.to_string()))
                    .or_insert((true, true));
                wallet_map
                    .entry((ex, quote.to_string()))
                    .or_insert((true, true));

                // Spot spec
                map.insert(
                    (ex, sym.to_string(), InstrumentType::Spot),
                    InstrumentSpec {
                        exchange: ex,
                        symbol: sym.to_string(),
                        instrument: InstrumentType::Spot,
                        base_asset: base.to_string(),
                        quote_asset: quote.to_string(),
                        price_tick: tick,
                        qty_step: step,
                        min_qty: step,
                        min_notional_usd: min_not,
                        contract_multiplier: dec!(1),
                        funding_interval_hours: 8,
                        deposit_enabled: true,
                        withdraw_enabled: true,
                        quote_deposit_enabled: true,
                        quote_withdraw_enabled: true,
                    },
                );

                // Perp spec for USDT linear pairs (except stable-to-stable)
                if quote == "USDT" && base != "USDC" && base != "FDUSD" {
                    let astralx_ct = match base {
                        "BTC" => dec!(0.001),
                        "ETH" | "BNB" => dec!(0.01),
                        "SOL" => dec!(1.0),
                        "ARB" => dec!(10.0),
                        "XRP" => dec!(100.0),
                        "DOGE" => dec!(1000.0),
                        _ => dec!(1.0),
                    };
                    let (p_step, ct_mult, f_hours) = match ex {
                        ExchangeId::Okx => (dec!(1), okx_ct, if base == "ARB" { 4 } else { 8 }),
                        ExchangeId::Binance => (step * dec!(10), dec!(1), 8),
                        ExchangeId::Bybit => (
                            step * dec!(10),
                            dec!(1),
                            if base == "DOGE" || base == "ARB" {
                                4
                            } else {
                                8
                            },
                        ),
                        ExchangeId::Astralx | ExchangeId::Hotcoin => (dec!(1), astralx_ct, 8),
                    };
                    map.insert(
                        (ex, sym.to_string(), InstrumentType::Perp),
                        InstrumentSpec {
                            exchange: ex,
                            symbol: sym.to_string(),
                            instrument: InstrumentType::Perp,
                            base_asset: base.to_string(),
                            quote_asset: quote.to_string(),
                            price_tick: tick,
                            qty_step: p_step,
                            min_qty: p_step,
                            min_notional_usd: min_not,
                            contract_multiplier: ct_mult,
                            funding_interval_hours: f_hours,
                            deposit_enabled: true,
                            withdraw_enabled: true,
                            quote_deposit_enabled: true,
                            quote_withdraw_enabled: true,
                        },
                    );
                }
            }
        }
        drop(wallet_map);
        drop(map);

        // Seed multi-chain transfer routing table
        *self.chains.write() = vec![
            ChainNetworkRoute {
                asset: "USDT".to_string(),
                chain: "Arbitrum One".to_string(),
                binance_open: true,
                okx_open: true,
                bybit_open: true,
                astralx_open: true,
                hotcoin_open: true,
                withdraw_fee_asset: dec!(0.10),
                withdraw_fee_usd: dec!(0.10),
                confirmations: 12,
                eta_secs: 45,
            },
            ChainNetworkRoute {
                asset: "USDT".to_string(),
                chain: "TRC20".to_string(),
                binance_open: true,
                okx_open: true,
                bybit_open: true,
                astralx_open: true,
                hotcoin_open: true,
                withdraw_fee_asset: dec!(1.00),
                withdraw_fee_usd: dec!(1.00),
                confirmations: 20,
                eta_secs: 75,
            },
            ChainNetworkRoute {
                asset: "USDT".to_string(),
                chain: "Solana".to_string(),
                binance_open: true,
                okx_open: true,
                bybit_open: false, // Example realistic chain maintenance on one venue!
                astralx_open: true,
                hotcoin_open: true,
                withdraw_fee_asset: dec!(0.20),
                withdraw_fee_usd: dec!(0.20),
                confirmations: 32,
                eta_secs: 30,
            },
            ChainNetworkRoute {
                asset: "ETH".to_string(),
                chain: "Arbitrum One".to_string(),
                binance_open: true,
                okx_open: true,
                bybit_open: true,
                astralx_open: true,
                hotcoin_open: true,
                withdraw_fee_asset: dec!(0.0001),
                withdraw_fee_usd: dec!(0.26),
                confirmations: 12,
                eta_secs: 50,
            },
            ChainNetworkRoute {
                asset: "BTC".to_string(),
                chain: "Bitcoin Native".to_string(),
                binance_open: true,
                okx_open: true,
                bybit_open: true,
                astralx_open: true,
                hotcoin_open: true,
                withdraw_fee_asset: dec!(0.0001),
                withdraw_fee_usd: dec!(4.80),
                confirmations: 2,
                eta_secs: 1200,
            },
            ChainNetworkRoute {
                asset: "SOL".to_string(),
                chain: "Solana".to_string(),
                binance_open: true,
                okx_open: true,
                bybit_open: true,
                astralx_open: true,
                hotcoin_open: true,
                withdraw_fee_asset: dec!(0.008),
                withdraw_fee_usd: dec!(0.50),
                confirmations: 32,
                eta_secs: 25,
            },
        ];
    }

    pub fn get(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<InstrumentSpec> {
        self.specs
            .read()
            .get(&(exchange, symbol.to_uppercase(), instrument))
            .cloned()
    }

    pub fn upsert_spec(&self, mut spec: InstrumentSpec) {
        spec.symbol = spec.symbol.trim().to_uppercase();
        spec.base_asset = spec.base_asset.trim().to_uppercase();
        spec.quote_asset = spec.quote_asset.trim().to_uppercase();
        let (b_dep, b_wd) = {
            let mut w = self.wallets.write();
            let base_flags = *w
                .entry((spec.exchange, spec.base_asset.clone()))
                .or_insert((true, true));
            let quote_flags = *w
                .entry((spec.exchange, spec.quote_asset.clone()))
                .or_insert((true, true));
            spec.quote_deposit_enabled = quote_flags.0;
            spec.quote_withdraw_enabled = quote_flags.1;
            base_flags
        };
        spec.deposit_enabled = b_dep;
        spec.withdraw_enabled = b_wd;
        self.specs
            .write()
            .insert((spec.exchange, spec.symbol.clone(), spec.instrument), spec);
    }

    /// Updates the single-coin (`asset`, e.g. `BTC` or `USDT`) deposit & withdrawal health on `exchange`,
    /// and synchronizes every trading pair where `asset` serves as `base_asset` OR `quote_asset`.
    /// Passing a trading pair like `"BTC/USDT"` resolves to its `base_asset` (`"BTC"`) for backward compatibility.
    pub fn set_wallet_transfer_status(
        &self,
        exchange: ExchangeId,
        symbol_or_asset: &str,
        deposit_enabled: bool,
        withdraw_enabled: bool,
    ) {
        let raw = symbol_or_asset.trim().to_uppercase();
        let asset = split_symbol(&raw)
            .map(|(base, _)| base.to_string())
            .unwrap_or(raw);
        if asset.is_empty() {
            return;
        }
        self.wallets.write().insert(
            (exchange, asset.clone()),
            (deposit_enabled, withdraw_enabled),
        );
        let mut guard = self.specs.write();
        for ((ex, _, _), spec) in guard.iter_mut() {
            if *ex == exchange {
                if spec.base_asset == asset {
                    spec.deposit_enabled = deposit_enabled;
                    spec.withdraw_enabled = withdraw_enabled;
                }
                if spec.quote_asset == asset {
                    spec.quote_deposit_enabled = deposit_enabled;
                    spec.quote_withdraw_enabled = withdraw_enabled;
                }
            }
        }
    }

    /// Replaces all per-coin wallet deposit/withdrawal overrides (used by `arb-worker` heartbeat sync).
    pub fn apply_wallet_overrides(&self, overrides: &[AssetWalletStatus]) {
        {
            let mut w = self.wallets.write();
            for val in w.values_mut() {
                *val = (true, true);
            }
        }
        {
            let mut guard = self.specs.write();
            for spec in guard.values_mut() {
                spec.deposit_enabled = true;
                spec.withdraw_enabled = true;
                spec.quote_deposit_enabled = true;
                spec.quote_withdraw_enabled = true;
            }
        }
        for ov in overrides {
            self.set_wallet_transfer_status(
                ov.exchange,
                &ov.asset,
                ov.deposit_enabled,
                ov.withdraw_enabled,
            );
        }
    }

    pub fn asset_wallet_flags(&self, exchange: ExchangeId, asset: &str) -> (bool, bool) {
        let key = (exchange, asset.trim().to_uppercase());
        self.wallets
            .read()
            .get(&key)
            .copied()
            .unwrap_or((true, true))
    }

    pub fn is_asset_deposit_enabled(&self, exchange: ExchangeId, asset: &str) -> bool {
        self.asset_wallet_flags(exchange, asset).0
    }

    pub fn is_asset_withdraw_enabled(&self, exchange: ExchangeId, asset: &str) -> bool {
        self.asset_wallet_flags(exchange, asset).1
    }

    pub fn is_asset_wallet_healthy(&self, exchange: ExchangeId, asset: &str) -> bool {
        let (dep, wd) = self.asset_wallet_flags(exchange, asset);
        dep && wd
    }

    pub fn asset_wallet_diagnosis(&self, exchange: ExchangeId, asset: &str) -> Option<String> {
        let asset_up = asset.trim().to_uppercase();
        let (dep, wd) = self.asset_wallet_flags(exchange, &asset_up);
        match (dep, wd) {
            (true, true) => None,
            (false, false) => Some(format!("{} deposit & withdrawal suspended", asset_up)),
            (false, true) => Some(format!("{} deposit suspended", asset_up)),
            (true, false) => Some(format!("{} withdrawal suspended", asset_up)),
        }
    }

    /// Checks BOTH `base_asset` and `quote_asset` wallets for a Spot trading pair (e.g. `BTC` AND `USDT` on `BTC/USDT`).
    pub fn pair_wallet_diagnosis(&self, exchange: ExchangeId, symbol: &str) -> Option<String> {
        let sym_up = symbol.trim().to_uppercase();
        let (base, quote) = if let Some((b, q)) = split_symbol(&sym_up) {
            (b.to_string(), q.to_string())
        } else if let Some(spec) = self.get(exchange, &sym_up, InstrumentType::Spot) {
            (spec.base_asset, spec.quote_asset)
        } else {
            return self.asset_wallet_diagnosis(exchange, &sym_up);
        };

        let mut issues = Vec::new();
        if let Some(b_diag) = self.asset_wallet_diagnosis(exchange, &base) {
            issues.push(b_diag);
        }
        if quote != base {
            if let Some(q_diag) = self.asset_wallet_diagnosis(exchange, &quote) {
                issues.push(q_diag);
            }
        }
        if issues.is_empty() {
            None
        } else {
            Some(issues.join("; "))
        }
    }

    /// Instrument-aware wallet validation:
    /// - `Spot` leg requires BOTH `base_asset` AND `quote_asset` wallets open on `exchange`.
    /// - `Perp` leg is margin-settled in `quote_asset` (e.g. `USDT`) with no base-coin chain transfer,
    ///   so it validates only the `quote_asset` margin wallet on `exchange`.
    pub fn leg_wallet_diagnosis(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<String> {
        match instrument {
            InstrumentType::Spot => self.pair_wallet_diagnosis(exchange, symbol),
            InstrumentType::Perp => {
                let sym_up = symbol.trim().to_uppercase();
                let quote = split_symbol(&sym_up)
                    .map(|(_, q)| q.to_string())
                    .or_else(|| {
                        self.get(exchange, &sym_up, InstrumentType::Perp)
                            .map(|s| s.quote_asset)
                    })
                    .unwrap_or_else(|| "USDT".to_string());
                self.asset_wallet_diagnosis(exchange, &quote)
            }
        }
    }

    pub fn is_wallet_healthy(&self, exchange: ExchangeId, symbol: &str) -> bool {
        self.pair_wallet_diagnosis(exchange, symbol).is_none()
    }

    pub fn list_asset_wallets(&self) -> Vec<AssetWalletStatus> {
        let chains = self.chains.read();
        let mut list: Vec<AssetWalletStatus> = self
            .wallets
            .read()
            .iter()
            .map(|((ex, asset), (dep, wd))| {
                let open_chains = chains
                    .iter()
                    .filter(|c| c.asset.eq_ignore_ascii_case(asset) && c.is_open_on(*ex))
                    .map(|c| c.chain.clone())
                    .collect();
                AssetWalletStatus {
                    exchange: *ex,
                    asset: asset.clone(),
                    deposit_enabled: *dep,
                    withdraw_enabled: *wd,
                    open_chains,
                }
            })
            .collect();
        list.sort_by(|a, b| {
            asset_priority_rank(&a.asset)
                .cmp(&asset_priority_rank(&b.asset))
                .then_with(|| a.asset.cmp(&b.asset))
                .then_with(|| a.exchange.cmp(&b.exchange))
        });
        list
    }

    pub fn list_non_default_wallets(&self) -> Vec<AssetWalletStatus> {
        self.list_asset_wallets()
            .into_iter()
            .filter(|w| !w.deposit_enabled || !w.withdraw_enabled)
            .collect()
    }

    pub fn list_specs(&self) -> Vec<InstrumentSpec> {
        let mut list: Vec<InstrumentSpec> = self.specs.read().values().cloned().collect();
        list.sort_by(|a, b| {
            a.symbol
                .cmp(&b.symbol)
                .then_with(|| a.exchange.cmp(&b.exchange))
                .then_with(|| (a.instrument as u8).cmp(&(b.instrument as u8)))
        });
        list
    }

    pub fn list_chains(&self) -> Vec<ChainNetworkRoute> {
        self.chains.read().clone()
    }

    /// Selects the lowest-fee blockchain currently open for both withdrawal on `from_ex` and deposit on `to_ex`,
    /// enforcing per-coin `withdraw_enabled` on `from_ex` and `deposit_enabled` on `to_ex`.
    pub fn recommend_optimal_chain(
        &self,
        asset: &str,
        from_ex: ExchangeId,
        to_ex: ExchangeId,
    ) -> Option<ChainNetworkRoute> {
        if !self.is_asset_withdraw_enabled(from_ex, asset)
            || !self.is_asset_deposit_enabled(to_ex, asset)
        {
            return None;
        }
        let guard = self.chains.read();
        guard
            .iter()
            .filter(|c| {
                c.asset.eq_ignore_ascii_case(asset) && c.is_open_on(from_ex) && c.is_open_on(to_ex)
            })
            .min_by_key(|c| (c.withdraw_fee_usd, c.eta_secs))
            .cloned()
    }

    /// Syncs live tick_size & lot_size metadata from reachable exchange public REST endpoints (Binance Vision & OKX V5).
    pub async fn sync_live_exchange_specs(&self) -> Result<usize> {
        let mut updated_count = 0usize;

        // 1. Sync OKX Spot instruments
        if let Ok(resp) = self
            .http
            .get("https://www.okx.com/api/v5/public/instruments?instType=SPOT")
            .send()
            .await
        {
            if let Ok(val) = resp.json::<Value>().await {
                if let Some(arr) = val["data"].as_array() {
                    let mut guard = self.specs.write();
                    for item in arr {
                        let base = item["baseCcy"].as_str().unwrap_or("");
                        let quote = item["quoteCcy"].as_str().unwrap_or("");
                        let sym = format!("{}/{}", base, quote);
                        if let Some(slot) =
                            guard.get_mut(&(ExchangeId::Okx, sym, InstrumentType::Spot))
                        {
                            if let Some(tk) = item["tickSz"]
                                .as_str()
                                .and_then(|s| Decimal::from_str(s).ok())
                            {
                                if tk > Decimal::ZERO {
                                    slot.price_tick = tk;
                                }
                            }
                            if let Some(lot) = item["lotSz"]
                                .as_str()
                                .and_then(|s| Decimal::from_str(s).ok())
                            {
                                if lot > Decimal::ZERO {
                                    slot.qty_step = lot;
                                }
                            }
                            if let Some(min_sz) = item["minSz"]
                                .as_str()
                                .and_then(|s| Decimal::from_str(s).ok())
                            {
                                if min_sz > Decimal::ZERO {
                                    slot.min_qty = min_sz;
                                }
                            }
                            updated_count += 1;
                        }
                    }
                }
            }
        }

        // 2. Sync Binance Vision Spot exchangeInfo for tracked pairs
        if let Ok(resp) = self
            .http
            .get("https://data-api.binance.vision/api/v3/exchangeInfo?symbols=%5B%22BTCUSDT%22,%22ETHUSDT%22,%22SOLUSDT%22,%22XRPUSDT%22,%22ARBUSDT%22,%22DOGEUSDT%22%5D")
            .send()
            .await
        {
            if let Ok(val) = resp.json::<Value>().await {
                if let Some(arr) = val["symbols"].as_array() {
                    let mut guard = self.specs.write();
                    for item in arr {
                        let base = item["baseAsset"].as_str().unwrap_or("");
                        let quote = item["quoteAsset"].as_str().unwrap_or("");
                        let sym = format!("{}/{}", base, quote);
                        if let Some(slot) =
                            guard.get_mut(&(ExchangeId::Binance, sym, InstrumentType::Spot))
                        {
                            if let Some(filters) = item["filters"].as_array() {
                                for f in filters {
                                    match f["filterType"].as_str() {
                                        Some("PRICE_FILTER") => {
                                            if let Some(tk) = f["tickSize"]
                                                .as_str()
                                                .and_then(|s| Decimal::from_str(s).ok())
                                            {
                                                if tk > Decimal::ZERO {
                                                    slot.price_tick = tk.normalize();
                                                }
                                            }
                                        }
                                        Some("LOT_SIZE") => {
                                            if let Some(st) = f["stepSize"]
                                                .as_str()
                                                .and_then(|s| Decimal::from_str(s).ok())
                                            {
                                                if st > Decimal::ZERO {
                                                    slot.qty_step = st.normalize();
                                                }
                                            }
                                        }
                                        _ => {}
                                    }
                                }
                            }
                            updated_count += 1;
                        }
                    }
                }
            }
        }

        Ok(updated_count)
    }
}
