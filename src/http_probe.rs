use axum::extract::State;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use serde_json::json;

use crate::node::WorkerExecutionNode;

#[derive(Clone)]
pub struct WorkerHttpState {
    pub node_id: String,
    pub region: String,
    pub node: WorkerExecutionNode,
}

async fn probe_security_headers_middleware(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let mut res = next.run(req).await;
    let headers = res.headers_mut();
    headers.insert(
        "x-content-type-options",
        axum::http::HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        "x-frame-options",
        axum::http::HeaderValue::from_static("DENY"),
    );
    res
}

/// Pure headless probe router — ZERO UI, ZERO Admin routes, strictly `/worker/health` and `/metrics`.
pub fn build_worker_probe_router(state: WorkerHttpState) -> Router {
    Router::new()
        .route("/worker/health", get(worker_health))
        .route("/metrics", get(worker_metrics))
        .layer(axum::middleware::from_fn(probe_security_headers_middleware))
        .with_state(state)
}

async fn worker_health(State(st): State<WorkerHttpState>) -> impl IntoResponse {
    let c_snap = st.node.cluster.snapshot();
    let max_eval_us = c_snap
        .sandboxes
        .iter()
        .map(|s| s.max_eval_us)
        .max()
        .unwrap_or(0);
    let sla_breaches: u64 = c_snap.sandboxes.iter().map(|s| s.sla_breaches_total).sum();
    let sandbox_panics: u64 = c_snap.sandboxes.iter().map(|s| s.panics_caught_total).sum();
    Json(json!({
        "status": "ok",
        "service": "arb-worker",
        "repository": "cex-arbitrage-worker",
        "version": env!("CARGO_PKG_VERSION"),
        "node_id": st.node_id,
        "region": st.region,
        "lease_epoch": st.node.fencer.current_epoch(),
        "fenced_or_paused": st.node.is_paused(),
        "shards": st.node.cluster.shard_count(),
        "active_ws_streams": st.node.active_ws_streams_count(),
        "ticks_processed": st.node.processed_ticks_total(),
        "opportunities_detected": st.node.opportunities_total(),
        "trades_filled": st.node.fills_total(),
        "rollbacks_total": st.node.rollbacks_total(),
        "realized_pnl_usd": st.node.cumulative_pnl_usd(),
        "outbox_buffered": st.node.outbox.len(),
        "feature_store": st.node.feature_store_status(),
        "host_performance": st.node.observability.sample_host_perf(),
        "pipeline_performance": {
            "max_strategy_eval_us": max_eval_us,
            "sla_breaches_total": sla_breaches,
            "broadcast_lagged_total": st.node.observability.broadcast_lagged_total(),
        },
        "error_summary": {
            "runtime_panics_total": st.node.observability.runtime_panics_total(),
            "sandbox_panics_total": sandbox_panics,
            "last_panic": st.node.observability.last_panic(),
        },
    }))
}

async fn worker_metrics(State(st): State<WorkerHttpState>) -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        st.node.export_prometheus_metrics(&st.node_id, &st.region),
    )
}
