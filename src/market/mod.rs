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

use crate::catalog::InstrumentCatalog;
use crate::config::{FeedMode, SystemConfig};
use crate::execution::live::CredentialVault;
use crate::market::simulator::{run_market_simulator, SimulationController};
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::types::{ExchangeId, InstrumentType};

/// 工作节点行情启动上下文（收敛配置、存储、密钥库与交易对上架目录，使入参保持 `<= 5` 个）。
#[derive(Clone)]
pub struct WorkerMarketFeedContext {
    pub config_mgr: ConfigManager,
    pub store: MarketStore,
    pub sim_controller: SimulationController,
    pub vault: Option<CredentialVault>,
    pub catalog: Option<InstrumentCatalog>,
}

/// 按工作节点目录过滤指定交易所已上架的交易对列表。
fn filter_worker_venue_pairs(
    catalog: Option<&InstrumentCatalog>,
    ex: ExchangeId,
    symbols: &[String],
    instrument: InstrumentType,
) -> Vec<String> {
    match catalog {
        Some(cat) => cat.filter_listed_symbols(ex, symbols, instrument),
        None => symbols.to_vec(),
    }
}

fn launch_native_ws_generation(
    config: &SystemConfig,
    ctx: &WorkerMarketFeedContext,
    gen_shutdown: &watch::Receiver<bool>,
) -> Vec<JoinHandle<()>> {
    let mut handles = Vec::new();
    if !matches!(config.feed_mode, FeedMode::Live | FeedMode::HybridAuto)
        || config.symbols.is_empty()
    {
        return handles;
    }

    let perp_candidates: Vec<String> = config
        .symbols
        .iter()
        .filter(|s| s.ends_with("/USDT"))
        .cloned()
        .collect();
    let cat_ref = ctx.catalog.as_ref();

    info!(
        symbols = config.symbols.len(),
        mode = ?config.feed_mode,
        "Subscribing native exchange WebSocket streams strictly to leased & listed symbol slice"
    );

    if config.exchanges.binance.enabled {
        let spot_s = filter_worker_venue_pairs(
            cat_ref,
            ExchangeId::Binance,
            &config.symbols,
            InstrumentType::Spot,
        );
        let perp_s = filter_worker_venue_pairs(
            cat_ref,
            ExchangeId::Binance,
            &perp_candidates,
            InstrumentType::Perp,
        );
        if !spot_s.is_empty() {
            handles.push(tokio::spawn(binance::run_binance_spot_feed(
                config.exchanges.binance.clone(),
                spot_s,
                ctx.store.clone(),
                gen_shutdown.clone(),
            )));
        }
        if !perp_s.is_empty() {
            handles.push(tokio::spawn(binance::run_binance_perp_feed(
                config.exchanges.binance.clone(),
                perp_s,
                ctx.store.clone(),
                gen_shutdown.clone(),
            )));
        }
    }

    if config.exchanges.okx.enabled {
        let spot_s = filter_worker_venue_pairs(
            cat_ref,
            ExchangeId::Okx,
            &config.symbols,
            InstrumentType::Spot,
        );
        let perp_s = filter_worker_venue_pairs(
            cat_ref,
            ExchangeId::Okx,
            &perp_candidates,
            InstrumentType::Perp,
        );
        if !spot_s.is_empty() || !perp_s.is_empty() {
            handles.push(tokio::spawn(okx::run_okx_feed(
                config.exchanges.okx.clone(),
                spot_s,
                perp_s,
                ctx.store.clone(),
                gen_shutdown.clone(),
            )));
        }
    }

    if config.exchanges.bybit.enabled {
        let spot_s = filter_worker_venue_pairs(
            cat_ref,
            ExchangeId::Bybit,
            &config.symbols,
            InstrumentType::Spot,
        );
        let perp_s = filter_worker_venue_pairs(
            cat_ref,
            ExchangeId::Bybit,
            &perp_candidates,
            InstrumentType::Perp,
        );
        if !spot_s.is_empty() {
            handles.push(tokio::spawn(bybit::run_bybit_feed(
                config.exchanges.bybit.clone(),
                spot_s,
                InstrumentType::Spot,
                ctx.store.clone(),
                gen_shutdown.clone(),
            )));
        }
        if !perp_s.is_empty() {
            handles.push(tokio::spawn(bybit::run_bybit_feed(
                config.exchanges.bybit.clone(),
                perp_s,
                InstrumentType::Perp,
                ctx.store.clone(),
                gen_shutdown.clone(),
            )));
        }
    }

    if config.exchanges.astralx.enabled {
        let spot_s = filter_worker_venue_pairs(
            cat_ref,
            ExchangeId::Astralx,
            &config.symbols,
            InstrumentType::Spot,
        );
        let perp_s = filter_worker_venue_pairs(
            cat_ref,
            ExchangeId::Astralx,
            &perp_candidates,
            InstrumentType::Perp,
        );
        if !spot_s.is_empty() {
            handles.push(tokio::spawn(astralx::run_astralx_feed(
                config.exchanges.astralx.clone(),
                spot_s,
                InstrumentType::Spot,
                ctx.store.clone(),
                ctx.vault.clone(),
                gen_shutdown.clone(),
            )));
        }
        if !perp_s.is_empty() {
            handles.push(tokio::spawn(astralx::run_astralx_feed(
                config.exchanges.astralx.clone(),
                perp_s,
                InstrumentType::Perp,
                ctx.store.clone(),
                ctx.vault.clone(),
                gen_shutdown.clone(),
            )));
        }
    }

    if config.exchanges.hotcoin.enabled {
        let spot_s = filter_worker_venue_pairs(
            cat_ref,
            ExchangeId::Hotcoin,
            &config.symbols,
            InstrumentType::Spot,
        );
        let perp_s = filter_worker_venue_pairs(
            cat_ref,
            ExchangeId::Hotcoin,
            &perp_candidates,
            InstrumentType::Perp,
        );
        if !spot_s.is_empty() {
            handles.push(tokio::spawn(hotcoin::run_hotcoin_feed(
                config.exchanges.hotcoin.clone(),
                spot_s,
                InstrumentType::Spot,
                ctx.store.clone(),
                gen_shutdown.clone(),
            )));
        }
        if !perp_s.is_empty() {
            handles.push(tokio::spawn(hotcoin::run_hotcoin_feed(
                config.exchanges.hotcoin.clone(),
                perp_s,
                InstrumentType::Perp,
                ctx.store.clone(),
                gen_shutdown.clone(),
            )));
        }
    }

    handles
}

/// 启动工作节点行情源守护协程：动态监听分片币对租约、密钥变更与交易所上架目录刷新，实时调整 WebSocket 订阅。
pub fn spawn_market_feeds(
    ctx: WorkerMarketFeedContext,
    shutdown: &watch::Receiver<bool>,
) -> Vec<JoinHandle<()>> {
    let mut handles = Vec::new();
    let sup_ctx = ctx.clone();
    let mut parent_sd = shutdown.clone();

    handles.push(tokio::spawn(async move {
        let initial = sup_ctx.config_mgr.get();
        let mut active_mode = initial.feed_mode;
        let mut active_symbols = initial.symbols.clone();
        active_symbols.sort();
        let mut active_ast_key = sup_ctx.vault.as_ref().and_then(|v| v.get().astralx_key);
        let mut active_cat_epoch = sup_ctx.catalog.as_ref().map_or(0, |c| c.epoch());

        let (mut gen_tx, gen_rx) = watch::channel(false);
        let mut gen_handles = launch_native_ws_generation(&initial, &sup_ctx, &gen_rx);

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
                    let latest = sup_ctx.config_mgr.get();
                    let mut latest_syms = latest.symbols.clone();
                    latest_syms.sort();
                    let latest_ast_key = sup_ctx.vault.as_ref().and_then(|v| v.get().astralx_key);
                    let latest_epoch = sup_ctx.catalog.as_ref().map_or(0, |c| c.epoch());
                    if latest.feed_mode != active_mode
                        || latest_syms != active_symbols
                        || latest_ast_key != active_ast_key
                        || (latest_epoch != active_cat_epoch && active_cat_epoch == 1)
                    {
                        let _ = gen_tx.send(true);
                        for h in gen_handles.drain(..) {
                            h.abort();
                        }
                        active_mode = latest.feed_mode;
                        active_symbols = latest_syms;
                        active_ast_key = latest_ast_key;
                        active_cat_epoch = latest_epoch;
                        let (next_tx, next_rx) = watch::channel(false);
                        gen_tx = next_tx;
                        gen_handles = launch_native_ws_generation(&latest, &sup_ctx, &next_rx);
                    } else {
                        active_cat_epoch = latest_epoch;
                    }
                }
            }
        }
    }));

    handles.push(tokio::spawn(run_market_simulator(
        ctx.config_mgr,
        ctx.store,
        ctx.sim_controller,
        shutdown.clone(),
    )));

    handles
}
