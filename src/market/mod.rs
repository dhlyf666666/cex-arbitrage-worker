pub mod astralx;
pub mod binance;
pub mod bybit;
pub mod hotcoin;
pub mod hyperliquid;
pub mod okx;
pub mod rtt_prober;
pub mod simulator;
pub mod store;

use std::time::Duration;

use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Response;
use tokio_tungstenite::{connect_async_with_config, MaybeTlsStream, WebSocketStream};
use tracing::info;

use crate::catalog::InstrumentCatalog;
use crate::config::{FeedMode, SystemConfig};
use crate::execution::live::CredentialVault;
use crate::market::simulator::{run_market_simulator, SimulationController};
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::types::{ExchangeId, InstrumentType};

/// 单条 WebSocket 连接最大承载交易对数量上限，防止百级币对共用单条 TCP 流引发队头阻塞与帧限频。
pub const MAX_SYMBOLS_PER_WS_SHARD: usize = 40;
/// 触发核心主流币独立快车道连接分片的最小总币对阈值。
const FAST_LANE_SPLIT_THRESHOLD: usize = 12;
/// 优先隔离至独立低延迟 WebSocket 连接的核心高流动性币对集合。
const PRIORITY_CORE_SYMBOLS: &[&str] =
    &["BTC/USDT", "ETH/USDT", "SOL/USDT", "BNB/USDT", "XRP/USDT"];

/// 建立显式开启 `TCP_NODELAY`（禁用内核 Nagle 攒包算法）的低延迟 WebSocket TLS 长连接。
pub async fn connect_low_latency_ws<R>(
    request: R,
) -> Result<
    (WebSocketStream<MaybeTlsStream<TcpStream>>, Response),
    tokio_tungstenite::tungstenite::Error,
>
where
    R: IntoClientRequest + Unpin,
{
    connect_async_with_config(request, None, true).await
}

/// 将单个市场的订阅币对列表切分为并行连接分片：币对较多时自动将核心大币隔离至独立快车道，并按上限切分长尾币对。
pub fn partition_ws_symbol_shards(symbols: &[String]) -> Vec<Vec<String>> {
    if symbols.is_empty() {
        return Vec::new();
    }
    if symbols.len() <= FAST_LANE_SPLIT_THRESHOLD {
        return vec![symbols.to_vec()];
    }

    let mut priority_lane = Vec::new();
    let mut regular_pool = Vec::new();
    for sym in symbols {
        if PRIORITY_CORE_SYMBOLS.contains(&sym.as_str()) {
            priority_lane.push(sym.clone());
        } else {
            regular_pool.push(sym.clone());
        }
    }

    let mut shards = Vec::new();
    if !priority_lane.is_empty() && !regular_pool.is_empty() {
        shards.push(priority_lane);
        for chunk in regular_pool.chunks(MAX_SYMBOLS_PER_WS_SHARD) {
            shards.push(chunk.to_vec());
        }
    } else {
        for chunk in symbols.chunks(MAX_SYMBOLS_PER_WS_SHARD) {
            shards.push(chunk.to_vec());
        }
    }
    shards
}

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

    info!(
        symbols = config.symbols.len(),
        mode = ?config.feed_mode,
        "Subscribing native exchange WebSocket streams strictly to leased & listed symbol slice"
    );

    if config.exchanges.binance.enabled {
        spawn_sharded_binance_feeds(config, ctx, &perp_candidates, gen_shutdown, &mut handles);
    }
    if config.exchanges.okx.enabled {
        spawn_sharded_okx_feeds(config, ctx, &perp_candidates, gen_shutdown, &mut handles);
    }
    if config.exchanges.bybit.enabled {
        spawn_sharded_bybit_feeds(config, ctx, &perp_candidates, gen_shutdown, &mut handles);
    }
    if config.exchanges.astralx.enabled {
        spawn_sharded_astralx_feeds(config, ctx, &perp_candidates, gen_shutdown, &mut handles);
    }
    if config.exchanges.hotcoin.enabled {
        spawn_sharded_hotcoin_feeds(config, ctx, &perp_candidates, gen_shutdown, &mut handles);
    }
    if config.exchanges.hyperliquid.enabled {
        spawn_sharded_hyperliquid_feeds(config, ctx, &perp_candidates, gen_shutdown, &mut handles);
    }

    handles
}

/// 按分片连接池启动 Binance 现货与永续合约行情通道（自动补齐 `USDC/USDT` 实时汇率与脱锚监控流）。
fn spawn_sharded_binance_feeds(
    config: &SystemConfig,
    ctx: &WorkerMarketFeedContext,
    perp_candidates: &[String],
    gen_shutdown: &watch::Receiver<bool>,
    handles: &mut Vec<JoinHandle<()>>,
) {
    let cat_ref = ctx.catalog.as_ref();
    let mut spot_s = filter_worker_venue_pairs(
        cat_ref,
        ExchangeId::Binance,
        &config.symbols,
        InstrumentType::Spot,
    );
    for peg_sym in ["USDC/USDT", "FDUSD/USDT"] {
        if !spot_s.iter().any(|s| s == peg_sym) {
            spot_s.push(peg_sym.to_string());
        }
    }
    let perp_s = filter_worker_venue_pairs(
        cat_ref,
        ExchangeId::Binance,
        perp_candidates,
        InstrumentType::Perp,
    );
    for shard in partition_ws_symbol_shards(&spot_s) {
        handles.push(tokio::spawn(binance::run_binance_spot_feed(
            config.exchanges.binance.clone(),
            shard,
            ctx.store.clone(),
            gen_shutdown.clone(),
        )));
    }
    for shard in partition_ws_symbol_shards(&perp_s) {
        handles.push(tokio::spawn(binance::run_binance_perp_feed(
            config.exchanges.binance.clone(),
            shard,
            ctx.store.clone(),
            gen_shutdown.clone(),
        )));
    }
}

/// 按分片连接池启动 OKX 现货与永续合约行情通道。
fn spawn_sharded_okx_feeds(
    config: &SystemConfig,
    ctx: &WorkerMarketFeedContext,
    perp_candidates: &[String],
    gen_shutdown: &watch::Receiver<bool>,
    handles: &mut Vec<JoinHandle<()>>,
) {
    let cat_ref = ctx.catalog.as_ref();
    let spot_s = filter_worker_venue_pairs(
        cat_ref,
        ExchangeId::Okx,
        &config.symbols,
        InstrumentType::Spot,
    );
    let perp_s = filter_worker_venue_pairs(
        cat_ref,
        ExchangeId::Okx,
        perp_candidates,
        InstrumentType::Perp,
    );
    let spot_shards = partition_ws_symbol_shards(&spot_s);
    let perp_shards = partition_ws_symbol_shards(&perp_s);
    let max_len = spot_shards.len().max(perp_shards.len());
    for idx in 0..max_len {
        let s_slice = spot_shards.get(idx).cloned().unwrap_or_default();
        let p_slice = perp_shards.get(idx).cloned().unwrap_or_default();
        if !s_slice.is_empty() || !p_slice.is_empty() {
            handles.push(tokio::spawn(okx::run_okx_feed(
                config.exchanges.okx.clone(),
                s_slice,
                p_slice,
                ctx.store.clone(),
                gen_shutdown.clone(),
            )));
        }
    }
}

/// 按分片连接池启动 Bybit V5 现货与永续合约行情通道。
fn spawn_sharded_bybit_feeds(
    config: &SystemConfig,
    ctx: &WorkerMarketFeedContext,
    perp_candidates: &[String],
    gen_shutdown: &watch::Receiver<bool>,
    handles: &mut Vec<JoinHandle<()>>,
) {
    let cat_ref = ctx.catalog.as_ref();
    let spot_s = filter_worker_venue_pairs(
        cat_ref,
        ExchangeId::Bybit,
        &config.symbols,
        InstrumentType::Spot,
    );
    let perp_s = filter_worker_venue_pairs(
        cat_ref,
        ExchangeId::Bybit,
        perp_candidates,
        InstrumentType::Perp,
    );
    for shard in partition_ws_symbol_shards(&spot_s) {
        handles.push(tokio::spawn(bybit::run_bybit_feed(
            config.exchanges.bybit.clone(),
            shard,
            InstrumentType::Spot,
            ctx.store.clone(),
            gen_shutdown.clone(),
        )));
    }
    for shard in partition_ws_symbol_shards(&perp_s) {
        handles.push(tokio::spawn(bybit::run_bybit_feed(
            config.exchanges.bybit.clone(),
            shard,
            InstrumentType::Perp,
            ctx.store.clone(),
            gen_shutdown.clone(),
        )));
    }
}

/// 启动 AstralX 现货与永续单连接行情通道（单 API Key 仅维持 1 条现货 + 1 条永续连接，避免多连接同 Key 互踢与 429 限流）。
fn spawn_sharded_astralx_feeds(
    config: &SystemConfig,
    ctx: &WorkerMarketFeedContext,
    perp_candidates: &[String],
    gen_shutdown: &watch::Receiver<bool>,
    handles: &mut Vec<JoinHandle<()>>,
) {
    let cat_ref = ctx.catalog.as_ref();
    let spot_s = filter_worker_venue_pairs(
        cat_ref,
        ExchangeId::Astralx,
        &config.symbols,
        InstrumentType::Spot,
    );
    let perp_s = filter_worker_venue_pairs(
        cat_ref,
        ExchangeId::Astralx,
        perp_candidates,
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

/// 按分片连接池启动 Hotcoin 现货与永续合约行情通道。
fn spawn_sharded_hotcoin_feeds(
    config: &SystemConfig,
    ctx: &WorkerMarketFeedContext,
    perp_candidates: &[String],
    gen_shutdown: &watch::Receiver<bool>,
    handles: &mut Vec<JoinHandle<()>>,
) {
    let cat_ref = ctx.catalog.as_ref();
    let spot_s = filter_worker_venue_pairs(
        cat_ref,
        ExchangeId::Hotcoin,
        &config.symbols,
        InstrumentType::Spot,
    );
    let perp_s = filter_worker_venue_pairs(
        cat_ref,
        ExchangeId::Hotcoin,
        perp_candidates,
        InstrumentType::Perp,
    );
    for shard in partition_ws_symbol_shards(&spot_s) {
        handles.push(tokio::spawn(hotcoin::run_hotcoin_feed(
            config.exchanges.hotcoin.clone(),
            shard,
            InstrumentType::Spot,
            ctx.store.clone(),
            gen_shutdown.clone(),
        )));
    }
    for shard in partition_ws_symbol_shards(&perp_s) {
        handles.push(tokio::spawn(hotcoin::run_hotcoin_feed(
            config.exchanges.hotcoin.clone(),
            shard,
            InstrumentType::Perp,
            ctx.store.clone(),
            gen_shutdown.clone(),
        )));
    }
}

/// 按分片连接池启动 Hyperliquid L1 永续盘口与 1h 资金费率/链上透明 OI 通道。
fn spawn_sharded_hyperliquid_feeds(
    config: &SystemConfig,
    ctx: &WorkerMarketFeedContext,
    perp_candidates: &[String],
    gen_shutdown: &watch::Receiver<bool>,
    handles: &mut Vec<JoinHandle<()>>,
) {
    let perp_s = filter_worker_venue_pairs(
        ctx.catalog.as_ref(),
        ExchangeId::Hyperliquid,
        perp_candidates,
        InstrumentType::Perp,
    );
    for shard in partition_ws_symbol_shards(&perp_s) {
        handles.push(tokio::spawn(hyperliquid::run_hyperliquid_feed(
            config.exchanges.hyperliquid.clone(),
            shard,
            ctx.store.clone(),
            gen_shutdown.clone(),
        )));
    }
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
        let mut active_venues = initial.exchanges.enabled_exchanges();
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
                    let latest_venues = latest.exchanges.enabled_exchanges();
                    let latest_ast_key = sup_ctx.vault.as_ref().and_then(|v| v.get().astralx_key);
                    let latest_epoch = sup_ctx.catalog.as_ref().map_or(0, |c| c.epoch());
                    if latest.feed_mode != active_mode
                        || latest_syms != active_symbols
                        || latest_venues != active_venues
                        || latest_ast_key != active_ast_key
                        || (latest_epoch != active_cat_epoch && active_cat_epoch == 1)
                    {
                        let _ = gen_tx.send(true);
                        for h in gen_handles.drain(..) {
                            h.abort();
                        }
                        active_mode = latest.feed_mode;
                        active_symbols = latest_syms;
                        active_venues = latest_venues;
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
