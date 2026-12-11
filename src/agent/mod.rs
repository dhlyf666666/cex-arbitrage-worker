pub mod lease_fencer;
pub mod outbox;
pub mod sys_metrics;

use std::collections::HashSet;
use std::time::Duration;

use chrono::Utc;
use rust_decimal_macros::dec;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::agent::sys_metrics::sample_os_process_metrics;
use crate::market::rtt_prober::ExchangeRttProber;
use crate::market::simulator::InjectedScenario;
use crate::node::WorkerExecutionNode;
use crate::types::{
    ExchangeId, FundingRateTick, OrderBookSnapshot, WorkerCommandSyncResponse,
    WorkerHeartbeatRequest, WorkerRegisterRequest, WorkerTelemetryAckResponse,
    WorkerTelemetryPushRequest,
};

pub const CLUSTER_TOKEN_HEADER: &str = "x-cluster-node-token";
pub const CLUSTER_TIMESTAMP_HEADER: &str = "x-cluster-timestamp";
pub const CLUSTER_SIGNATURE_HEADER: &str = "x-cluster-signature";
const ASTRALX_BOOK_MIRROR_DEPTH: usize = 5;

/// 为发往控制面的内部 RPC 请求附加常量时间节点令牌与 `±30s` 时间窗防重放 `HMAC-SHA-256` 签名头。
fn attach_cluster_hmac_headers(
    req: reqwest::RequestBuilder,
    secret: &str,
    method: &str,
    path: &str,
) -> reqwest::RequestBuilder {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    let ts_ms = Utc::now().timestamp_millis();
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(secret.as_bytes())
        .expect("HMAC accepts arbitrary secret length");
    mac.update(format!("{}:{}:{}", ts_ms, method.to_uppercase(), path).as_bytes());
    let sig = hex::encode(mac.finalize().into_bytes());
    req.header(CLUSTER_TOKEN_HEADER, secret)
        .header(CLUSTER_TIMESTAMP_HEADER, ts_ms.to_string())
        .header(CLUSTER_SIGNATURE_HEADER, sig)
}

/// 工作节点遥测推送载荷：在标准机会与成交流水之外，携带工作节点独占连接的精简盘口、资金费率镜像、信号衰减样本与列式特征库状态。
#[derive(Debug, serde::Serialize)]
struct WorkerTelemetryOutbound {
    #[serde(flatten)]
    base: WorkerTelemetryPushRequest,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    venue_books: Vec<OrderBookSnapshot>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    venue_funding: Vec<FundingRateTick>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    decay_samples: Vec<outbox::AlphaDecaySample>,
    #[serde(skip_serializing_if = "Option::is_none")]
    feature_store_status: Option<crate::quant::FeatureStoreStatusSnapshot>,
}

/// 抽取工作节点当前缓存的 AstralX 实时前 5 档盘口与资金费率，供控制面在不重复占用 API Key 的前提下同步展示。
fn collect_mirrored_astralx_feeds(
    node: &WorkerExecutionNode,
) -> (Vec<OrderBookSnapshot>, Vec<FundingRateTick>) {
    let books: Vec<OrderBookSnapshot> = node
        .store
        .all_books()
        .into_iter()
        .filter(|b| b.exchange == ExchangeId::Astralx)
        .map(|mut b| {
            b.bids.truncate(ASTRALX_BOOK_MIRROR_DEPTH);
            b.asks.truncate(ASTRALX_BOOK_MIRROR_DEPTH);
            b
        })
        .collect();
    let funding: Vec<FundingRateTick> = node
        .store
        .all_funding()
        .into_iter()
        .filter(|f| f.exchange == ExchangeId::Astralx)
        .collect();
    (books, funding)
}

#[derive(Debug, Clone)]
pub struct WorkerAgentConfig {
    pub node_id: String,
    pub hostname: String,
    pub region: String,
    pub zone: String,
    pub listen_addr: String,
    pub control_url: String,
    pub cluster_secret: String,
    pub worker_shards: usize,
    pub tags: Vec<String>,
}

/// Autonomous Control-Plane lease synchronization, live RTT heartbeat, & resilient outbox telemetry agent.
pub fn spawn_worker_control_agent(
    cfg: WorkerAgentConfig,
    node: WorkerExecutionNode,
    rtt_prober: ExchangeRttProber,
    mut shutdown: watch::Receiver<bool>,
) -> JoinHandle<()> {
    node.set_paused(true);
    node.set_leased_instances(Vec::new());

    tokio::spawn(async move {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(2_500))
            .build()
            .unwrap_or_default();

        let base = cfg.control_url.trim_end_matches('/').to_string();
        let reg_url = format!("{}/api/v1/cluster/internal/register", base);
        let hb_url = format!("{}/api/v1/cluster/internal/heartbeat", base);
        let tel_url = format!("{}/api/v1/cluster/internal/telemetry", base);

        let mut registered = false;
        let mut tick_seq = 0u64;
        let mut ticker = tokio::time::interval(Duration::from_millis(1_500));

        loop {
            tokio::select! {
                _ = shutdown.changed() => break,
                _ = ticker.tick() => {
                    tick_seq = tick_seq.wrapping_add(1);
                    let now_ms = Utc::now().timestamp_millis();
                    let live_latencies = rtt_prober.snapshot();

                    if !registered {
                        let reg_payload = WorkerRegisterRequest {
                            node_id: cfg.node_id.clone(),
                            hostname: cfg.hostname.clone(),
                            region: cfg.region.clone(),
                            zone: cfg.zone.clone(),
                            listen_addr: cfg.listen_addr.clone(),
                            worker_shards: cfg.worker_shards,
                            venue_latencies: live_latencies,
                            tags: cfg.tags.clone(),
                            binary_version: env!("CARGO_PKG_VERSION").to_string(),
                        };
                        match attach_cluster_hmac_headers(
                            client.post(&reg_url),
                            &cfg.cluster_secret,
                            "POST",
                            "/api/v1/cluster/internal/register",
                        )
                            .json(&reg_payload)
                            .send()
                            .await
                        {
                            Ok(resp) if resp.status().is_success() => {
                                if let Ok(sync) = resp.json::<WorkerCommandSyncResponse>().await {
                                    registered = true;
                                    node.fencer.acquire_or_renew(sync.node_lease_epoch, sync.lease_expires_at_ms);
                                    apply_control_plane_sync(&node, &sync);
                                    info!(
                                        node_id = %cfg.node_id,
                                        epoch = sync.node_lease_epoch,
                                        leased_strategies = sync.assigned_leases.len(),
                                        "Registered with arb-admin-api and acquired monotonic fencing lease"
                                    );
                                }
                            }
                            Ok(resp) => {
                                warn!(node_id = %cfg.node_id, status = %resp.status(), "Control-Plane registration rejected");
                            }
                            Err(err) => {
                                warn!(node_id = %cfg.node_id, error = %err, "Waiting for arb-admin-api at {}", base);
                            }
                        }
                    } else {
                        // 1. Flush buffered Outbox fills/opportunities or periodic AstralX top-5 orderbook mirror
                        let has_outbox = !node.outbox.is_empty();
                        let (venue_books, venue_funding, feature_store_status) =
                            if tick_seq.is_multiple_of(2) {
                                let (b, f) = collect_mirrored_astralx_feeds(&node);
                                (b, f, Some(node.feature_store_status()))
                            } else {
                                (Vec::new(), Vec::new(), None)
                            };
                        if has_outbox
                            || !venue_books.is_empty()
                            || !venue_funding.is_empty()
                            || feature_store_status.is_some()
                        {
                            let (batch_opps, batch_execs) = if has_outbox {
                                node.outbox.pending_batch()
                            } else {
                                (Vec::new(), Vec::new())
                            };
                            let decay_samples = if has_outbox {
                                node.outbox.pending_decay_samples()
                            } else {
                                Vec::new()
                            };
                            let sent_opps = batch_opps.len();
                            let sent_execs = batch_execs.len();
                            let sent_decays = decay_samples.len();
                            let tel_req = WorkerTelemetryOutbound {
                                base: WorkerTelemetryPushRequest {
                                    node_id: cfg.node_id.clone(),
                                    node_lease_epoch: node.fencer.current_epoch(),
                                    opportunities: batch_opps,
                                    executions: batch_execs,
                                    realized_pnl_usd: node.cumulative_pnl_usd(),
                                    current_exposure_usd: node
                                        .portfolio
                                        .total_perp_exposure_usd(&node.store)
                                        .round_dp(2),
                                    processed_ticks_total: node.processed_ticks_total(),
                                    active_ws_streams: node.active_ws_streams_count(),
                                },
                                venue_books,
                                venue_funding,
                                decay_samples,
                                feature_store_status,
                            };

                            if let Ok(resp) = attach_cluster_hmac_headers(
                                client.post(&tel_url),
                                &cfg.cluster_secret,
                                "POST",
                                "/api/v1/cluster/internal/telemetry",
                            )
                                .json(&tel_req)
                                .send()
                                .await
                            {
                                if let Ok(ack) = resp.json::<WorkerTelemetryAckResponse>().await {
                                    if ack.ok {
                                        if has_outbox {
                                            node.outbox.clear_flushed_counts(
                                                sent_opps,
                                                sent_execs,
                                                sent_decays,
                                            );
                                        }
                                    } else if ack.stale_lease_fenced {
                                        warn!(
                                            node_id = %cfg.node_id,
                                            stale_epoch = node.fencer.current_epoch(),
                                            expected = ack.expected_lease_epoch,
                                            "SPLIT-BRAIN FENCE: Stale lease epoch rejected (HTTP 409)! Entering Safe-Hold and re-registering."
                                        );
                                        node.fencer.fence_immediately();
                                        node.set_paused(true);
                                        node.set_leased_instances(Vec::new());
                                        node.outbox.clear_flushed();
                                        registered = false;
                                    }
                                }
                            }
                        }

                        // 2. Heartbeat & Lease Renewal (includes live multi-core shard & sandbox telemetry)
                        let (cpu_usage_pct, memory_mb) = sample_os_process_metrics();
                        let hb_req = WorkerHeartbeatRequest {
                            node_id: cfg.node_id.clone(),
                            cpu_usage_pct,
                            memory_mb,
                            worker_shards: node.cluster.shard_count(),
                            active_ws_streams: node.active_ws_streams_count(),
                            venue_latencies: live_latencies,
                            processed_ticks_total: node.processed_ticks_total(),
                            opportunities_total: node.opportunities_total(),
                            fills_total: node.fills_total(),
                            realized_pnl_usd: node.cumulative_pnl_usd(),
                            current_exposure_usd: node.portfolio.total_perp_exposure_usd(&node.store).round_dp(2),
                            outbox_buffered: node.outbox.len(),
                            in_flight_legs: 0,
                            shard_runtime: Some(node.cluster.snapshot()),
                        };

                        match attach_cluster_hmac_headers(
                            client.post(&hb_url),
                            &cfg.cluster_secret,
                            "POST",
                            "/api/v1/cluster/internal/heartbeat",
                        )
                            .json(&hb_req)
                            .send()
                            .await
                        {
                            Ok(resp) if resp.status().is_success() => {
                                if let Ok(sync) = resp.json::<WorkerCommandSyncResponse>().await {
                                    node.fencer.acquire_or_renew(sync.node_lease_epoch, sync.lease_expires_at_ms);
                                    apply_control_plane_sync(&node, &sync);
                                }
                            }
                            Ok(_) => {
                                registered = false;
                            }
                            Err(_) => {
                                if !node.fencer.is_lease_valid(now_ms) {
                                    if !node.is_paused() {
                                        warn!(
                                            node_id = %cfg.node_id,
                                            "Lease TTL expired while Control-Plane unreachable -> Autonomous Safe-Hold engaged!"
                                        );
                                    }
                                    node.set_paused(true);
                                    node.set_leased_instances(Vec::new());
                                }
                            }
                        }
                    }
                }
            }
        }
    })
}

pub fn apply_control_plane_sync(node: &WorkerExecutionNode, sync: &WorkerCommandSyncResponse) {
    node.set_leased_instances(sync.assigned_leases.clone());
    let mut leased_symbols: HashSet<String> = HashSet::new();
    let mut has_spatial = false;
    let mut has_funding = false;
    let mut has_tri = false;
    let mut has_stable_bridge = false;
    let mut has_dislocation = false;
    let mut strategy_bindings: Vec<(String, Vec<String>)> = Vec::new();
    let mut leased_spatial_spread_override: Option<rust_decimal::Decimal> = None;
    let mut leased_spatial_notional_override: Option<rust_decimal::Decimal> = None;
    let mut leased_tri_spread_override: Option<rust_decimal::Decimal> = None;

    for lease in &sync.assigned_leases {
        if !lease.enabled || sync.drain_requested {
            continue;
        }
        strategy_bindings.push((lease.instance_id.clone(), lease.symbols.clone()));
        for sym in &lease.symbols {
            leased_symbols.insert(sym.clone());
        }
        match lease.archetype_key.as_str() {
            "spatial_taker_taker"
            | "spatial_maker_taker"
            | "perp_spatial_taker"
            | "perp_basis_mean_reversion"
            | "vip_volume_rebalance_assist" => {
                has_spatial = true;
                if lease.min_net_spread_bps > rust_decimal::Decimal::ZERO {
                    leased_spatial_spread_override = Some(
                        leased_spatial_spread_override
                            .map(|prev| prev.min(lease.min_net_spread_bps))
                            .unwrap_or(lease.min_net_spread_bps),
                    );
                }
                if lease.order_notional_usd > rust_decimal::Decimal::ZERO {
                    leased_spatial_notional_override = Some(lease.order_notional_usd);
                }
            }
            "derivatives_funding_lifecycle" | "cross_perp_funding_arb" => {
                has_funding = true;
            }
            "auto_graph_triangular" => {
                has_tri = true;
                if lease.min_net_spread_bps > rust_decimal::Decimal::ZERO {
                    leased_tri_spread_override = Some(
                        leased_tri_spread_override
                            .map(|prev| prev.min(lease.min_net_spread_bps))
                            .unwrap_or(lease.min_net_spread_bps),
                    );
                }
            }
            "stablecoin_bridge_fx" => {
                has_tri = true;
                has_stable_bridge = true;
                if lease.min_net_spread_bps > rust_decimal::Decimal::ZERO {
                    leased_tri_spread_override = Some(
                        leased_tri_spread_override
                            .map(|prev| prev.min(lease.min_net_spread_bps))
                            .unwrap_or(lease.min_net_spread_bps),
                    );
                }
            }
            "dislocation_wick_sniper" | "quant_hl_cascade" => {
                has_dislocation = true;
            }
            _ => {
                has_spatial = true;
            }
        }
    }

    let quota = sync.risk_quota.clone();
    let rt_opt = sync.runtime_config.clone();
    if has_tri {
        leased_symbols.insert("ETH/BTC".to_string());
    }
    if has_stable_bridge {
        leased_symbols.insert("USDC/USDT".to_string());
        leased_symbols.insert("FDUSD/USDT".to_string());
    }
    let mut active_syms_vec: Vec<String> = leased_symbols.into_iter().collect();
    active_syms_vec.sort();
    let discovered_cycles = crate::strategy::triangular::discover_cycles_from_symbols(
        &active_syms_vec,
        &["USDT", "USDC", "FDUSD"],
    );

    let _ = node.config_mgr.update_with(false, |cfg| {
        if !active_syms_vec.is_empty() {
            cfg.symbols = active_syms_vec.clone();
            cfg.strategies.spatial.symbols = active_syms_vec
                .iter()
                .filter(|s| s.ends_with("/USDT"))
                .cloned()
                .collect();
            cfg.strategies.funding.symbols = cfg.strategies.spatial.symbols.clone();
            cfg.strategies.dislocation.symbols = cfg.strategies.spatial.symbols.clone();
        }
        if !discovered_cycles.is_empty() {
            cfg.strategies.triangular.cycles = discovered_cycles.clone();
        }
        cfg.strategies.spatial.enabled = has_spatial;
        cfg.strategies.funding.enabled = has_funding;
        cfg.strategies.triangular.enabled = has_tri;
        cfg.strategies.dislocation.enabled = has_dislocation;

        if let Some(ref rt) = rt_opt {
            cfg.execution_mode = if rt.execution_mode.eq_ignore_ascii_case("live") {
                crate::config::ExecutionMode::Live
            } else {
                crate::config::ExecutionMode::Paper
            };
            cfg.feed_mode = match rt.feed_mode.to_lowercase().as_str() {
                "simulated" | "sim" => crate::config::FeedMode::Simulated,
                "live" => crate::config::FeedMode::Live,
                _ => crate::config::FeedMode::HybridAuto,
            };
            cfg.strategies.spatial.min_net_spread_bps = rt.spatial_min_net_spread_bps;
            cfg.strategies.spatial.target_notional_usd = rt.spatial_target_notional_usd;
            cfg.strategies.spatial.slippage_buffer_bps = rt.spatial_slippage_buffer_bps;
            cfg.strategies.funding.min_funding_rate_bps = rt.funding_min_rate_bps;
            cfg.strategies.funding.min_annualized_yield_pct = rt.funding_min_apr_pct;
            cfg.strategies.funding.target_notional_usd = rt.funding_target_notional_usd;
            cfg.strategies.triangular.min_net_profit_bps = rt.triangular_min_net_profit_bps;
            cfg.strategies.triangular.target_notional_usd = rt.triangular_target_notional_usd;
            cfg.strategies.dislocation.min_dislocation_bps = rt.dislocation_min_bps;
            cfg.strategies.dislocation.target_notional_usd = rt.dislocation_target_notional_usd;
            cfg.exchanges.binance.taker_fee_bps = rt.binance_spot_taker_bps;
            cfg.exchanges.okx.taker_fee_bps = rt.okx_spot_taker_bps;
            cfg.exchanges.bybit.taker_fee_bps = rt.bybit_spot_taker_bps;
            if rt.astralx_spot_taker_bps > rust_decimal::Decimal::ZERO {
                cfg.exchanges.astralx.taker_fee_bps = rt.astralx_spot_taker_bps;
            }
            if rt.hotcoin_spot_taker_bps > rust_decimal::Decimal::ZERO {
                cfg.exchanges.hotcoin.taker_fee_bps = rt.hotcoin_spot_taker_bps;
            }
            if rt.hyperliquid_spot_taker_bps > rust_decimal::Decimal::ZERO {
                cfg.exchanges.hyperliquid.taker_fee_bps = rt.hyperliquid_spot_taker_bps;
            }
        } else {
            if let Some(sp) = leased_spatial_spread_override {
                cfg.strategies.spatial.min_net_spread_bps = sp;
            }
            if let Some(nt) = leased_spatial_notional_override {
                cfg.strategies.spatial.target_notional_usd = nt;
            }
            if let Some(tsp) = leased_tri_spread_override {
                cfg.strategies.triangular.min_net_profit_bps = tsp;
            }
        }

        cfg.risk.max_order_notional_usd = quota.max_order_notional_usd;
        cfg.risk.max_total_exposure_usd = quota.allocated_exposure_quota_usd;
        cfg.risk.max_daily_drawdown_usd = quota.allocated_drawdown_budget_usd;
        Ok(())
    });

    if let Some(rt) = rt_opt {
        node.catalog.apply_wallet_overrides(&rt.wallet_overrides);
        for ex in ExchangeId::ALL {
            node.risk_engine
                .set_venue_isolated(ex, rt.isolated_venues.contains(&ex));
        }
        sync_worker_credentials(&node.credential_vault, &rt);
    }

    node.rebuild_shard_index(&active_syms_vec, &strategy_bindings);

    if quota.global_kill_switch {
        if !node.risk_engine.is_circuit_breaker_active() {
            node.risk_engine.trip_circuit_breaker(
                quota
                    .global_kill_reason
                    .unwrap_or_else(|| "Cluster-wide global kill switch".to_string()),
            );
        }
    } else if node.risk_engine.is_circuit_breaker_active() {
        node.risk_engine.reset_circuit_breaker();
    }

    let should_pause = sync.drain_requested
        || quota.global_trading_paused
        || quota.global_kill_switch
        || sync.assigned_leases.is_empty();
    node.set_paused(should_pause);

    if sync
        .pending_sim_scenarios
        .iter()
        .any(|s| s == "retrain_quant_ml")
    {
        node.spawn_manual_quant_retrain();
    }

    if !should_pause && !sync.pending_sim_scenarios.is_empty() {
        node.risk_engine.clear_cooldown();
        for sc in &sync.pending_sim_scenarios {
            match sc.as_str() {
                "spatial" => node.sim_controller.inject(
                    InjectedScenario::SpatialDislocation {
                        symbol: "ETH/USDT".to_string(),
                        cheap_exchange: ExchangeId::Binance,
                        rich_exchange: ExchangeId::Bybit,
                        spread_bps: dec!(38),
                    },
                    1_600,
                ),
                "funding" => node.sim_controller.inject(
                    InjectedScenario::FundingSpike {
                        symbol: "SOL/USDT".to_string(),
                        exchange: ExchangeId::Okx,
                        funding_rate_bps: dec!(6.8),
                    },
                    2_000,
                ),
                "triangular" => node.sim_controller.inject(
                    InjectedScenario::TriangularDislocation {
                        exchange: ExchangeId::Binance,
                        cross_symbol: "ETH/BTC".to_string(),
                        discount_bps: dec!(45),
                    },
                    1_600,
                ),
                "rollback" => node.arm_rollback_drill(),
                "frozen_wallet_trap" => node.sim_controller.inject(
                    InjectedScenario::SpatialDislocation {
                        symbol: "ETH/USDT".to_string(),
                        cheap_exchange: ExchangeId::Binance,
                        rich_exchange: ExchangeId::Okx,
                        spread_bps: dec!(220),
                    },
                    2_000,
                ),
                "wick_sniper" => node.sim_controller.inject(
                    InjectedScenario::WickDislocation {
                        symbol: "SOL/USDT".to_string(),
                        target_exchange: ExchangeId::Astralx,
                        wick_drop_bps: dec!(320),
                    },
                    2_200,
                ),
                _ => {}
            }
        }
    }
}

/// 将管理控制面下发的各交易所密钥状态同步至工作节点内存 `CredentialVault`，支持新增、替换与清空实时生效。
fn sync_worker_credentials(
    vault: &crate::execution::live::CredentialVault,
    rt: &crate::types::WorkerRuntimeConfigSync,
) {
    use crate::execution::live::UpdateCredentialsPayload;

    let clear_if_absent = |ex: ExchangeId, has_remote: bool, env_var: &str| {
        if !has_remote && std::env::var(env_var).map_or(true, |v| v.trim().is_empty()) {
            vault.update(UpdateCredentialsPayload {
                clear_exchange: Some(ex),
                ..Default::default()
            });
        }
    };

    clear_if_absent(
        ExchangeId::Binance,
        rt.binance_key.is_some(),
        "BINANCE_API_KEY",
    );
    clear_if_absent(ExchangeId::Okx, rt.okx_key.is_some(), "OKX_API_KEY");
    clear_if_absent(ExchangeId::Bybit, rt.bybit_key.is_some(), "BYBIT_API_KEY");
    clear_if_absent(
        ExchangeId::Astralx,
        rt.astralx_key.is_some(),
        "ASTRALX_API_KEY",
    );
    clear_if_absent(
        ExchangeId::Hotcoin,
        rt.hotcoin_key.is_some(),
        "HOTCOIN_API_KEY",
    );
    clear_if_absent(
        ExchangeId::Hyperliquid,
        rt.hyperliquid_secret.is_some(),
        "HYPERLIQUID_PRIVATE_KEY",
    );

    vault.update(UpdateCredentialsPayload {
        binance_key: rt.binance_key.clone(),
        binance_secret: rt.binance_secret.clone(),
        okx_key: rt.okx_key.clone(),
        okx_secret: rt.okx_secret.clone(),
        okx_passphrase: rt.okx_passphrase.clone(),
        bybit_key: rt.bybit_key.clone(),
        bybit_secret: rt.bybit_secret.clone(),
        astralx_key: rt.astralx_key.clone(),
        astralx_secret: rt.astralx_secret.clone(),
        hotcoin_key: rt.hotcoin_key.clone(),
        hotcoin_secret: rt.hotcoin_secret.clone(),
        hyperliquid_key: rt.hyperliquid_key.clone(),
        hyperliquid_secret: rt.hyperliquid_secret.clone(),
        clear_exchange: None,
    });
}
