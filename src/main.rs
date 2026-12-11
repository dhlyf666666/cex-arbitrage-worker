use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::info;
use tracing_subscriber::EnvFilter;

use cex_arbitrage_worker::agent::{spawn_worker_control_agent, WorkerAgentConfig};
use cex_arbitrage_worker::config::{ExecutionMode, FeedMode, SystemConfig};
use cex_arbitrage_worker::http_probe::{build_worker_probe_router, WorkerHttpState};
use cex_arbitrage_worker::market::rtt_prober::ExchangeRttProber;
use cex_arbitrage_worker::market::{spawn_market_feeds, WorkerMarketFeedContext};
use cex_arbitrage_worker::node::WorkerExecutionNode;
use cex_arbitrage_worker::persistence::ConfigManager;
use cex_arbitrage_worker::types::{ExchangeId, NodeRole, VenueLatencyProbe};

#[derive(Debug, Parser)]
#[command(
    name = "arb-worker",
    version = "4.0.0",
    about = "ArbitrageOS v4.0 — Standalone Multi-Shard High-Frequency Execution Worker Node (Zero UI / Zero Control-Plane Code)"
)]
pub struct WorkerCli {
    #[arg(long)]
    pub node_id: String,

    #[arg(long, default_value = "ap-northeast-1")]
    pub region: String,

    #[arg(long, default_value = "tokyo-az1")]
    pub zone: String,

    #[arg(long, default_value = "http://127.0.0.1:8080")]
    pub control_url: String,

    #[arg(long, default_value = "127.0.0.1")]
    pub listen_host: String,

    #[arg(long, default_value_t = 9091)]
    pub listen_port: u16,

    #[arg(long, default_value_t = false)]
    pub allow_insecure_http: bool,

    #[arg(long, default_value_t = 4)]
    pub shards: usize,

    #[arg(long, default_value = "spot,perp,uta")]
    pub tags: String,

    #[arg(long, default_value_t = 2)]
    pub binance_rtt_ms: u64,

    #[arg(long, default_value_t = 5)]
    pub okx_rtt_ms: u64,

    #[arg(long, default_value_t = 4)]
    pub bybit_rtt_ms: u64,

    #[arg(long, default_value_t = 6)]
    pub astralx_rtt_ms: u64,

    #[arg(long, default_value_t = 8)]
    pub hotcoin_rtt_ms: u64,

    #[arg(long, default_value_t = 9)]
    pub hyperliquid_rtt_ms: u64,

    #[arg(long, default_value = "paper")]
    pub mode: String,

    #[arg(long, default_value = "live")]
    pub feed: String,

    #[arg(short, long)]
    pub config: Option<PathBuf>,
}

/// 校验跨主机控制面通信地址：非本机回环地址必须使用加密 `https://` 传输，防止实盘密钥在网络层明文暴露。
fn validate_control_plane_transport(control_url: &str, allow_insecure: bool) -> Result<()> {
    let allow_env = env::var("ARB_ALLOW_INSECURE_CLUSTER_HTTP")
        .ok()
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    if allow_insecure || allow_env {
        return Ok(());
    }
    let parsed = url::Url::parse(control_url.trim())?;
    let host = parsed.host_str().unwrap_or_default().to_lowercase();
    let is_loopback = matches!(host.as_str(), "127.0.0.1" | "localhost" | "::1" | "[::1]");
    if !is_loopback && parsed.scheme() != "https" {
        anyhow::bail!(
            "Security Policy: non-loopback control_url '{}' must use https:// (pass --allow-insecure-http only inside isolated private VPCs)",
            control_url
        );
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();
    let args = WorkerCli::parse();
    validate_control_plane_transport(&args.control_url, args.allow_insecure_http)?;

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                EnvFilter::new("info,arb_worker=info,cex_arbitrage_worker=info")
            }),
        )
        .with_target(false)
        .compact()
        .init();

    let base_cfg = SystemConfig::load(args.config.as_deref())?;
    let cfg_mgr = ConfigManager::new_in_memory(base_cfg);
    cfg_mgr.update_with(false, |cfg| {
        cfg.cluster.node_role = NodeRole::StrategyShard;
        cfg.cluster.worker_shards = args.shards.clamp(1, 32);
        cfg.execution_mode = if args.mode.eq_ignore_ascii_case("live") {
            ExecutionMode::Live
        } else {
            ExecutionMode::Paper
        };
        cfg.feed_mode = match args.feed.to_lowercase().as_str() {
            "simulated" | "sim" => FeedMode::Simulated,
            "live" => FeedMode::Live,
            _ => FeedMode::HybridAuto,
        };
        Ok(())
    })?;

    let node = WorkerExecutionNode::new(cfg_mgr.clone());
    node.observability.install_global_panic_hook();
    let cluster_secret = match env::var("ARB_CLUSTER_SECRET")
        .ok()
        .filter(|s| !s.trim().is_empty())
    {
        Some(secret) => secret,
        None => {
            tracing::warn!(
                "ARB_CLUSTER_SECRET is not set — falling back to local development cluster secret. Configure ARB_CLUSTER_SECRET in production!"
            );
            "arb-cluster-hmac-v3-default".to_string()
        }
    };

    let hostname = env::var("HOSTNAME").unwrap_or_else(|_| args.node_id.clone());
    let listen_addr = format!("{}:{}", args.listen_host, args.listen_port);
    let tags: Vec<String> = args
        .tags
        .split(',')
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty())
        .collect();

    let rtt_prober = ExchangeRttProber::new(vec![
        VenueLatencyProbe {
            exchange: ExchangeId::Binance,
            rtt_ms: args.binance_rtt_ms,
        },
        VenueLatencyProbe {
            exchange: ExchangeId::Okx,
            rtt_ms: args.okx_rtt_ms,
        },
        VenueLatencyProbe {
            exchange: ExchangeId::Bybit,
            rtt_ms: args.bybit_rtt_ms,
        },
        VenueLatencyProbe {
            exchange: ExchangeId::Astralx,
            rtt_ms: args.astralx_rtt_ms,
        },
        VenueLatencyProbe {
            exchange: ExchangeId::Hotcoin,
            rtt_ms: args.hotcoin_rtt_ms,
        },
        VenueLatencyProbe {
            exchange: ExchangeId::Hyperliquid,
            rtt_ms: args.hyperliquid_rtt_ms,
        },
    ]);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    info!(
        node_id = %args.node_id,
        region = %args.region,
        zone = %args.zone,
        shards = args.shards,
        control_url = %args.control_url,
        "Booting Standalone High-Frequency WorkerExecutionNode (26-module self-contained execution engine)"
    );

    if let Ok(n) = node.catalog.sync_live_exchange_specs().await {
        node.sync_catalog_funding_intervals_to_store();
        info!(
            synced_specs = n,
            "工作节点启动期预同步各交易所活跃币对目录与动态费率周期完成"
        );
    }

    let rtt_handle = rtt_prober.spawn_background_probe(shutdown_rx.clone());
    let feed_handles = spawn_market_feeds(
        WorkerMarketFeedContext {
            config_mgr: cfg_mgr.clone(),
            store: node.store.clone(),
            sim_controller: node.sim_controller.clone(),
            vault: Some(node.credential_vault.clone()),
            catalog: Some(node.catalog.clone()),
        },
        &shutdown_rx,
    );
    let cat_node = node.clone();
    let mut cat_sd = shutdown_rx.clone();
    let cat_handle = tokio::spawn(async move {
        let mut hourly = tokio::time::interval(Duration::from_secs(3600));
        hourly.tick().await;
        loop {
            tokio::select! {
                _ = cat_sd.changed() => break,
                _ = hourly.tick() => {
                    if cat_node.catalog.sync_live_exchange_specs().await.is_ok() {
                        cat_node.sync_catalog_funding_intervals_to_store();
                    }
                }
            }
        }
    });
    let runtime_handle = node.spawn_runtime_loop(shutdown_rx.clone());
    let exec_daemon_handles = node.spawn_execution_daemons(shutdown_rx.clone());
    let agent_handle = spawn_worker_control_agent(
        WorkerAgentConfig {
            node_id: args.node_id.clone(),
            hostname,
            region: args.region.clone(),
            zone: args.zone,
            listen_addr,
            control_url: args.control_url,
            cluster_secret,
            worker_shards: args.shards.clamp(1, 32),
            tags,
        },
        node.clone(),
        rtt_prober,
        shutdown_rx,
    );

    let app = build_worker_probe_router(WorkerHttpState {
        node_id: args.node_id.clone(),
        region: args.region,
        node,
    });

    let bind_addr: SocketAddr = format!("{}:{}", args.listen_host, args.listen_port).parse()?;
    let listener = TcpListener::bind(bind_addr).await?;
    info!(
        node_id = %args.node_id,
        "Headless worker health & Prometheus metrics exporter listening on http://{}",
        bind_addr
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = shutdown_tx.send(true);
        })
        .await?;

    let _ = rtt_handle.await;
    let _ = agent_handle.await;
    let _ = runtime_handle.await;
    let _ = cat_handle.await;
    for h in exec_daemon_handles {
        let _ = h.await;
    }
    for h in feed_handles {
        let _ = h.await;
    }
    Ok(())
}
