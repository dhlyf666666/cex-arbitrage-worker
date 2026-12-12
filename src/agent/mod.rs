pub mod lease_fencer;
pub mod outbox;
pub mod sys_metrics;

use std::collections::{HashMap, HashSet};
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
const CONTROL_RPC_TIMEOUT_MS: u64 = 2_500;
const CONTROL_HEARTBEAT_INTERVAL_MS: u64 = 1_500;

/// 心跳携带的策略风控预算、暂停新单状态、子账户凭据、实盘持仓和已核验合约范围。
#[derive(Debug, Default, Clone)]
pub struct SyncedControlMetadata {
    pub loss_budgets: HashMap<String, rust_decimal::Decimal>,
    pub capital_limits: HashMap<String, rust_decimal::Decimal>,
    pub paused_new_orders: std::collections::HashSet<String>,
    pub claimed_accounts: HashMap<String, HashMap<String, String>>,
    pub account_credentials: HashMap<String, crate::execution::live::SubAccountCredential>,
    pub live_perp_positions: Option<Vec<(ExchangeId, String, rust_decimal::Decimal)>>,
    pub verified_perps: Vec<(String, ExchangeId, String)>,
}

fn parse_optional_json_decimal(val: Option<&serde_json::Value>) -> Option<rust_decimal::Decimal> {
    let v = val?;
    if v.is_null() {
        return None;
    }
    v.as_str()
        .and_then(|s| s.parse::<rust_decimal::Decimal>().ok())
        .or_else(|| v.as_f64().and_then(rust_decimal::Decimal::from_f64_retain))
}

/// 提取策略租约列表中的剩余亏损保护预算、单边分配资金上限、暂停新单状态与抢占账户映射。
fn populate_assigned_lease_metadata(
    leases: &[serde_json::Value],
    meta: &mut SyncedControlMetadata,
) {
    for item in leases {
        let Some(inst_id) = item.get("instance_id").and_then(|v| v.as_str()) else {
            continue;
        };
        if let Some(rem) = parse_optional_json_decimal(item.get("remaining_loss_budget_usd")) {
            meta.loss_budgets.insert(inst_id.to_string(), rem);
        }
        if let Some(cap) = parse_optional_json_decimal(item.get("allocated_capital_usd")) {
            if cap > rust_decimal::Decimal::ZERO {
                meta.capital_limits.insert(inst_id.to_string(), cap);
            }
        }
        if item
            .get("pause_new_orders")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
        {
            meta.paused_new_orders.insert(inst_id.to_string());
        }
        let Some(ca_obj) = item.get("claimed_accounts").and_then(|v| v.as_object()) else {
            continue;
        };
        let cmap: HashMap<String, String> = ca_obj
            .iter()
            .filter_map(|(k, v)| v.as_str().map(|acc| (k.clone(), acc.to_string())))
            .collect();
        if !cmap.is_empty() {
            meta.claimed_accounts.insert(inst_id.to_string(), cmap);
        }
    }
}

/// 提取运行时配置中的抢占子账户凭据、已核验合约授权与交易所真实持仓快照；实盘空仓缺省按空列表覆盖清空。
fn populate_runtime_config_metadata(
    rt: &serde_json::Value,
    meta: &mut SyncedControlMetadata,
) -> Result<(), serde_json::Error> {
    if let Some(creds_val) = rt.get("account_credentials") {
        if let Ok(parsed_creds) = serde_json::from_value::<
            HashMap<String, crate::execution::live::SubAccountCredential>,
        >(creds_val.clone())
        {
            meta.account_credentials = parsed_creds;
        }
    }
    let is_live = rt
        .get("execution_mode")
        .and_then(|v| v.as_str())
        .is_some_and(|m| m.eq_ignore_ascii_case("live"));
    if !is_live {
        return Ok(());
    }
    if let Some(verified) = rt.get("verified_perps") {
        meta.verified_perps = serde_json::from_value(verified.clone())?;
    }
    let mut list = Vec::new();
    if let Some(arr) = rt.get("live_perp_positions").and_then(|v| v.as_array()) {
        for row in arr {
            if let Ok(tup) = serde_json::from_value::<(
                ExchangeId,
                String,
                rust_decimal::Decimal,
            )>(row.clone())
            {
                list.push(tup);
            }
        }
    }
    meta.live_perp_positions = Some(list);
    Ok(())
}

/// 提取策略预算、持仓和合约杠杆授权。旧版心跳缺少授权时保留空集合，实盘空仓时显式返回空持仓列表清空本地残留。
pub fn parse_sync_response_metadata(
    raw_val: serde_json::Value,
) -> Result<(WorkerCommandSyncResponse, SyncedControlMetadata), serde_json::Error> {
    let mut meta = SyncedControlMetadata::default();
    if let Some(leases) = raw_val.get("assigned_leases").and_then(|v| v.as_array()) {
        populate_assigned_lease_metadata(leases, &mut meta);
    }
    if let Some(rt) = raw_val.get("runtime_config") {
        populate_runtime_config_metadata(rt, &mut meta)?;
    }
    let sync = serde_json::from_value::<WorkerCommandSyncResponse>(raw_val)?;
    Ok((sync, meta))
}

/// 从控制面同步响应 JSON 中提取各策略租约的剩余亏损保护预算（兼容 `arb-types` 协议升级前后格式）。
pub fn parse_sync_response_and_loss_budgets(
    raw_val: serde_json::Value,
) -> Result<(WorkerCommandSyncResponse, HashMap<String, rust_decimal::Decimal>), serde_json::Error> {
    let (sync, meta) = parse_sync_response_metadata(raw_val)?;
    Ok((sync, meta.loss_budgets))
}

/// 应用最新预算、暂停新单状态、子账户凭据与真实持仓，最后发布本轮合约开仓授权。
fn apply_synced_control_metadata(node: &WorkerExecutionNode, meta: SyncedControlMetadata) {
    node.sync_lease_loss_budgets(meta.loss_budgets, node.outbox.is_empty());
    node.sync_lease_capital_limits(meta.capital_limits);
    node.sync_paused_new_order_instances(meta.paused_new_orders);
    node.sync_lease_claimed_accounts(meta.claimed_accounts);
    node.credential_vault
        .sync_sub_accounts(meta.account_credentials);
    if let Some(pos_list) = meta.live_perp_positions {
        node.portfolio.sync_live_perp_positions(&pos_list);
        node.position_mgr
            .reconcile_from_live_perp_positions(&pos_list, &node.store);
    }
    node.sync_verified_perps(meta.verified_perps);
}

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
    execution_owners: HashMap<uuid::Uuid, String>,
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

/// 启动控制面租约同步、实时交易所 RTT 心跳与可靠发件箱遥测推送守护协程。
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
            .timeout(Duration::from_millis(CONTROL_RPC_TIMEOUT_MS))
            .build()
            .unwrap_or_default();
        let base = cfg.control_url.trim_end_matches('/').to_string();
        let mut registered = false;
        let mut tick_seq = 0u64;
        let mut ticker = tokio::time::interval(Duration::from_millis(CONTROL_HEARTBEAT_INTERVAL_MS));

        loop {
            tokio::select! {
                _ = shutdown.changed() => break,
                _ = ticker.tick() => {
                    tick_seq = tick_seq.wrapping_add(1);
                    let now_ms = Utc::now().timestamp_millis();
                    let live_latencies = rtt_prober.snapshot();
                    if !registered {
                        registered = try_register_with_control_plane(
                            &client,
                            &base,
                            &cfg,
                            &node,
                            live_latencies,
                        )
                        .await;
                        continue;
                    }
                    if flush_worker_telemetry_step(&client, &base, &cfg, &node, tick_seq).await {
                        registered = false;
                        continue;
                    }
                    registered = send_worker_heartbeat_step(
                        &client,
                        &base,
                        &cfg,
                        &node,
                        live_latencies,
                        now_ms,
                    )
                    .await;
                }
            }
        }
    })
}

/// 向控制面发起首次或重连注册，获取防脑裂单调租约代次并同步策略租约及单策略亏损预算。
async fn try_register_with_control_plane(
    client: &reqwest::Client,
    base: &str,
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    live_latencies: Vec<crate::types::VenueLatencyProbe>,
) -> bool {
    let reg_url = format!("{}/api/v1/cluster/internal/register", base);
    let reg_payload = WorkerRegisterRequest {
        node_id: cfg.node_id.clone(),
        hostname: cfg.hostname.clone(),
        region: cfg.region.clone(),
        zone: cfg.zone.clone(),
        listen_addr: cfg.listen_addr.clone(),
        worker_shards: cfg.worker_shards,
        venue_latencies: live_latencies,
        // 声明逐腿核验能力，确保混合版本集群不会把未核验合约交给旧节点执行。
        tags: cfg.tags.iter().cloned().chain(std::iter::once("perp-leverage-v1".into())).collect(),
        binary_version: env!("CARGO_PKG_VERSION").to_string(),
    };
    let resp_res = attach_cluster_hmac_headers(
        client.post(&reg_url),
        &cfg.cluster_secret,
        "POST",
        "/api/v1/cluster/internal/register",
    )
    .json(&reg_payload)
    .send()
    .await;
    match resp_res {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(raw_val) = resp.json::<serde_json::Value>().await {
                if let Ok((sync, meta)) = parse_sync_response_metadata(raw_val) {
                    node.fencer
                        .acquire_or_renew(sync.node_lease_epoch, sync.lease_expires_at_ms);
                    apply_control_plane_sync(node, &sync);
                    apply_synced_control_metadata(node, meta);
                    info!(
                        node_id = %cfg.node_id,
                        epoch = sync.node_lease_epoch,
                        leased_strategies = sync.assigned_leases.len(),
                        "Registered with arb-admin-api and acquired monotonic fencing lease"
                    );
                    return true;
                }
            }
            false
        }
        Ok(resp) => {
            warn!(node_id = %cfg.node_id, status = %resp.status(), "Control-Plane registration rejected");
            false
        }
        Err(err) => {
            warn!(node_id = %cfg.node_id, error = %err, "Waiting for arb-admin-api at {}", base);
            false
        }
    }
}

/// 推送发件箱缓存的机会/成交回报及周期性盘口特征镜像；若触发防脑裂隔离则返回 `true` 通知重新注册。
async fn flush_worker_telemetry_step(
    client: &reqwest::Client,
    base: &str,
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    tick_seq: u64,
) -> bool {
    let has_outbox = !node.outbox.is_empty();
    let (venue_books, venue_funding, feature_store_status) = if tick_seq.is_multiple_of(2) {
        let (b, f) = collect_mirrored_astralx_feeds(node);
        (b, f, Some(node.feature_store_status()))
    } else {
        (Vec::new(), Vec::new(), None)
    };
    if !has_outbox
        && venue_books.is_empty()
        && venue_funding.is_empty()
        && feature_store_status.is_none()
    {
        return false;
    }
    let batch = if has_outbox {
        node.outbox.pending_batch()
    } else {
        outbox::PendingBatch::default()
    };
    let decay_samples = if has_outbox {
        node.outbox.pending_decay_samples()
    } else {
        Vec::new()
    };
    let (sent_opps, sent_execs, sent_decays) =
        (batch.opportunities.len(), batch.executions.len(), decay_samples.len());
    let tel_req = WorkerTelemetryOutbound {
        execution_owners: batch.execution_owners,
        base: WorkerTelemetryPushRequest {
            node_id: cfg.node_id.clone(),
            node_lease_epoch: node.fencer.current_epoch(),
            opportunities: batch.opportunities,
            executions: batch.executions,
            realized_pnl_usd: node.cumulative_pnl_usd(),
            current_exposure_usd: node.portfolio.total_perp_exposure_usd(&node.store).round_dp(2),
            processed_ticks_total: node.processed_ticks_total(),
            active_ws_streams: node.active_ws_streams_count(),
        },
        venue_books,
        venue_funding,
        decay_samples,
        feature_store_status,
    };
    let tel_url = format!("{}/api/v1/cluster/internal/telemetry", base);
    let Ok(resp) = attach_cluster_hmac_headers(
        client.post(&tel_url),
        &cfg.cluster_secret,
        "POST",
        "/api/v1/cluster/internal/telemetry",
    )
    .json(&tel_req)
    .send()
    .await
    else {
        return false;
    };
    let Ok(ack) = resp.json::<WorkerTelemetryAckResponse>().await else {
        return false;
    };
    if ack.ok {
        if has_outbox {
            node.outbox
                .clear_flushed_counts(sent_opps, sent_execs, sent_decays);
        }
        return false;
    }
    if ack.stale_lease_fenced {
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
        return true;
    }
    false
}

/// 发送节点心跳续租请求并刷新策略租约与单策略剩余亏损预算；控制面失联且租约过期时自动进入安全暂停。
async fn send_worker_heartbeat_step(
    client: &reqwest::Client,
    base: &str,
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    live_latencies: Vec<crate::types::VenueLatencyProbe>,
    now_ms: i64,
) -> bool {
    let hb_url = format!("{}/api/v1/cluster/internal/heartbeat", base);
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
    let resp_res = attach_cluster_hmac_headers(
        client.post(&hb_url),
        &cfg.cluster_secret,
        "POST",
        "/api/v1/cluster/internal/heartbeat",
    )
    .json(&hb_req)
    .send()
    .await;
    match resp_res {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(raw_val) = resp.json::<serde_json::Value>().await {
                if let Ok((sync, meta)) = parse_sync_response_metadata(raw_val) {
                    node.fencer
                        .acquire_or_renew(sync.node_lease_epoch, sync.lease_expires_at_ms);
                    apply_control_plane_sync(node, &sync);
                    apply_synced_control_metadata(node, meta);
                }
            }
            true
        }
        Ok(_) => false,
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
            true
        }
    }
}

pub fn apply_control_plane_sync(node: &WorkerExecutionNode, sync: &WorkerCommandSyncResponse) {
    node.set_leased_instances(sync.assigned_leases.clone());
    let mut leased_symbols: HashSet<String> = HashSet::new();
    let mut leased_exchanges: HashSet<ExchangeId> = HashSet::new();
    let mut any_unscoped_lease = false;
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
        if lease.allowed_exchanges.is_empty() {
            any_unscoped_lease = true;
        } else {
            for &ex in &lease.allowed_exchanges {
                leased_exchanges.insert(ex);
            }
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
            "dislocation_wick_sniper"
            | "quant_hl_cascade"
            | "quant_onchain_liquidation_cascade"
            | "quant_obi_reversal"
            | "quant_micro_obi_reversal"
            | "quant_vol_breakout"
            | "quant_volatility_breakout" => {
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

    if let Some(ref rt) = rt_opt {
        node.catalog.apply_wallet_overrides(&rt.wallet_overrides);
        for ex in ExchangeId::ALL {
            node.risk_engine
                .set_venue_isolated(ex, rt.isolated_venues.contains(&ex));
        }
        sync_worker_credentials(&node.credential_vault, rt);
    }

    // 同步完凭证后，按当前节点实际承接的策略租约收敛行情订阅交易所，并在无密钥时静默休眠 AstralX 防 401 刷屏与高 CPU
    if !sync.assigned_leases.is_empty() && !any_unscoped_lease && !leased_exchanges.is_empty() {
        let mut active_exs = leased_exchanges;
        if active_exs.contains(&ExchangeId::Hyperliquid) {
            active_exs.insert(ExchangeId::Binance);
        }
        let has_ast_key = node.credential_vault.get().astralx_key.is_some();
        let _ = node.config_mgr.update_with(false, |cfg| {
            let is_live_feed = cfg.feed_mode == crate::config::FeedMode::Live;
            cfg.exchanges.binance.enabled = active_exs.contains(&ExchangeId::Binance);
            cfg.exchanges.okx.enabled = active_exs.contains(&ExchangeId::Okx);
            cfg.exchanges.bybit.enabled = active_exs.contains(&ExchangeId::Bybit);
            cfg.exchanges.hotcoin.enabled = active_exs.contains(&ExchangeId::Hotcoin);
            cfg.exchanges.hyperliquid.enabled = active_exs.contains(&ExchangeId::Hyperliquid);
            cfg.exchanges.astralx.enabled =
                active_exs.contains(&ExchangeId::Astralx) && (!is_live_feed || has_ast_key);
            Ok(())
        });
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

#[cfg(test)]
mod leverage_tests {
    use super::*;
    use crate::types::{NodeRiskQuota, WorkerNodeStatus, WorkerRuntimeConfigSync};
    use serde_json::json;

    /// 校验新旧控制面心跳的兼容性，只有实盘响应可授予合约开仓权限。
    #[test]
    fn only_live_heartbeats_supply_verified_contracts() {
        let sync = WorkerCommandSyncResponse {
            ok: true,
            node_id: "test-worker".into(),
            status: WorkerNodeStatus::Online,
            config_version: 1,
            node_lease_epoch: 1,
            lease_expires_at_ms: i64::MAX,
            drain_requested: false,
            risk_quota: NodeRiskQuota::default(),
            assigned_leases: vec![],
            pending_sim_scenarios: vec![],
            runtime_config: Some(WorkerRuntimeConfigSync { execution_mode: "live".into(), ..Default::default() }),
        };
        let mut raw = serde_json::to_value(sync).unwrap();
        assert!(parse_sync_response_metadata(raw.clone()).unwrap().1.verified_perps.is_empty());
        raw["runtime_config"]["verified_perps"] = json!([["funding","binance","ATOM/USDT"]]);
        let (_, live) = parse_sync_response_metadata(raw.clone()).unwrap();
        assert_eq!(live.verified_perps, vec![("funding".into(), ExchangeId::Binance, "ATOM/USDT".into())]);
        // 实盘空仓（无论字段为空数组或被旧版控制面省略）都必须显式返回 Some(vec![]) 以清空工作节点幽灵额度占用
        assert_eq!(live.live_perp_positions, Some(vec![]));
        raw["runtime_config"]["execution_mode"] = json!("paper");
        let (_, paper) = parse_sync_response_metadata(raw).unwrap();
        assert!(paper.verified_perps.is_empty());
        assert_eq!(paper.live_perp_positions, None);
    }
}
