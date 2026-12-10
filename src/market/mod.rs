pub mod astralx;
pub mod binance;
pub mod bybit;
pub mod hotcoin;
pub mod okx;
pub mod rtt_prober;
pub mod simulator;
pub mod store;

use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::info;

use crate::config::{FeedMode, SystemConfig};
use crate::execution::live::CredentialVault;
use crate::market::simulator::{run_market_simulator, SimulationController};
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::types::InstrumentType;

fn launch_native_ws_generation(
    config: &SystemConfig,
    store: &MarketStore,
    vault: Option<&CredentialVault>,
    gen_shutdown: &watch::Receiver<bool>,
) -> Vec<JoinHandle<()>> {
    let mut handles = Vec::new();
    if !matches!(config.feed_mode, FeedMode::Live | FeedMode::HybridAuto)
        || config.symbols.is_empty()
    {
        return handles;
    }

    let perp_symbols: Vec<String> = config
        .symbols
        .iter()
        .filter(|s| s.ends_with("/USDT"))
        .cloned()
        .collect();

    info!(
        symbols = config.symbols.len(),
        mode = ?config.feed_mode,
        "Subscribing native exchange WebSocket streams strictly to leased symbol slice"
    );

    if config.exchanges.binance.enabled {
        handles.push(tokio::spawn(binance::run_binance_spot_feed(
            config.exchanges.binance.clone(),
            config.symbols.clone(),
            store.clone(),
            gen_shutdown.clone(),
        )));
        if !perp_symbols.is_empty() {
            handles.push(tokio::spawn(binance::run_binance_perp_feed(
                config.exchanges.binance.clone(),
                perp_symbols.clone(),
                store.clone(),
                gen_shutdown.clone(),
            )));
        }
    }

    if config.exchanges.okx.enabled {
        handles.push(tokio::spawn(okx::run_okx_feed(
            config.exchanges.okx.clone(),
            config.symbols.clone(),
            perp_symbols.clone(),
            store.clone(),
            gen_shutdown.clone(),
        )));
    }

    if config.exchanges.bybit.enabled {
        handles.push(tokio::spawn(bybit::run_bybit_feed(
            config.exchanges.bybit.clone(),
            config.symbols.clone(),
            InstrumentType::Spot,
            store.clone(),
            gen_shutdown.clone(),
        )));
        if !perp_symbols.is_empty() {
            handles.push(tokio::spawn(bybit::run_bybit_feed(
                config.exchanges.bybit.clone(),
                perp_symbols.clone(),
                InstrumentType::Perp,
                store.clone(),
                gen_shutdown.clone(),
            )));
        }
    }

    if config.exchanges.astralx.enabled {
        handles.push(tokio::spawn(astralx::run_astralx_feed(
            config.exchanges.astralx.clone(),
            config.symbols.clone(),
            InstrumentType::Spot,
            store.clone(),
            vault.cloned(),
            gen_shutdown.clone(),
        )));
        if !perp_symbols.is_empty() {
            handles.push(tokio::spawn(astralx::run_astralx_feed(
                config.exchanges.astralx.clone(),
                perp_symbols.clone(),
                InstrumentType::Perp,
                store.clone(),
                vault.cloned(),
                gen_shutdown.clone(),
            )));
        }
    }

    if config.exchanges.hotcoin.enabled {
        handles.push(tokio::spawn(hotcoin::run_hotcoin_feed(
            config.exchanges.hotcoin.clone(),
            config.symbols.clone(),
            InstrumentType::Spot,
            store.clone(),
            gen_shutdown.clone(),
        )));
        if !perp_symbols.is_empty() {
            handles.push(tokio::spawn(hotcoin::run_hotcoin_feed(
                config.exchanges.hotcoin.clone(),
                perp_symbols,
                InstrumentType::Perp,
                store.clone(),
                gen_shutdown.clone(),
            )));
        }
    }

    handles
}

/// Spawns both the dynamic microstructure simulator AND a reactive **Leased-Symbol WebSocket Supervisor**
/// that automatically tears down and re-subscribes native Binance/OKX/Bybit/AstralX streams whenever
/// the Control-Plane migrates strategy leases, toggles `FeedMode`, or hot-syncs AstralX API keys.
pub fn spawn_market_feeds(
    config_mgr: &ConfigManager,
    store: &MarketStore,
    sim_controller: &SimulationController,
    vault: Option<CredentialVault>,
    shutdown: &watch::Receiver<bool>,
) -> Vec<JoinHandle<()>> {
    let mut handles = Vec::new();

    let cfg_mgr_ws = config_mgr.clone();
    let store_ws = store.clone();
    let mut parent_sd = shutdown.clone();

    handles.push(tokio::spawn(async move {
        let initial = cfg_mgr_ws.get();
        let mut active_mode = initial.feed_mode;
        let mut active_symbols = initial.symbols.clone();
        active_symbols.sort();
        let mut active_ast_key = vault.as_ref().and_then(|v| v.get().astralx_key);

        let (mut gen_tx, gen_rx) = watch::channel(false);
        let mut gen_handles =
            launch_native_ws_generation(&initial, &store_ws, vault.as_ref(), &gen_rx);

        let mut watcher = tokio::time::interval(Duration::from_secs(2));
        watcher.tick().await;

        loop {
            tokio::select! {
                _ = parent_sd.changed() => {
                    let _ = gen_tx.send(true);
                    for h in gen_handles.drain(..) {
                        h.abort();
                    }
                    break;
                }
                _ = watcher.tick() => {
                    let latest = cfg_mgr_ws.get();
                    let mut latest_syms = latest.symbols.clone();
                    latest_syms.sort();
                    let latest_ast_key = vault.as_ref().and_then(|v| v.get().astralx_key);
                    if latest.feed_mode != active_mode
                        || latest_syms != active_symbols
                        || latest_ast_key != active_ast_key
                    {
                        let _ = gen_tx.send(true);
                        for h in gen_handles.drain(..) {
                            h.abort();
                        }
                        active_mode = latest.feed_mode;
                        active_symbols = latest_syms;
                        active_ast_key = latest_ast_key;
                        let (next_tx, next_rx) = watch::channel(false);
                        gen_tx = next_tx;
                        gen_handles = launch_native_ws_generation(
                            &latest,
                            &store_ws,
                            vault.as_ref(),
                            &next_rx,
                        );
                    }
                }
            }
        }
    }));

    handles.push(tokio::spawn(run_market_simulator(
        config_mgr.clone(),
        store.clone(),
        sim_controller.clone(),
        shutdown.clone(),
    )));

    handles
}
