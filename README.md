# ArbitrageOS Autonomous Execution Worker (`cex-arbitrage-worker`)

**English** | **[简体中文](./README.zh-CN.md)**

Standalone **Pure-Headless Multi-Region High-Frequency CEX Arbitrage Execution Worker Node** (`arb-worker :9091+`) written in Rust for the **ArbitrageOS 5-Repository Commercial Suite**.

Deployed directly adjacent to exchange matching engines (`ap-northeast-1` Tokyo for Binance, `ap-east-1` Hong Kong for OKX, `ap-southeast-1` Singapore for Bybit), each `arb-worker` node auto-registers heartbeats, real OS RSS/CPU metrics, and measured exchange RTT latencies with [`arb-admin-api (:8080)`](https://github.com/dhlyf666666/cex-arbitrage-system) while executing dual-leg arbitrage in-memory in **`~0.1 µs` (`100 ns`)**.

---

## ArbitrageOS 5-Repository Commercial Suite

| Repository | Role | Default Port | Security Zone |
|------------|------|--------------|---------------|
| **[`cex-arbitrage-system`](https://github.com/dhlyf666666/cex-arbitrage-system)** | Core Rust Quant Engine & **`arb-admin-api`** Control-Plane | `:8080` | Private Control Network |
| **[`cex-arbitrage-worker`](https://github.com/dhlyf666666/cex-arbitrage-worker)** *(This Repo)* | Autonomous Headless Execution Node (**`arb-worker`**) | `:9091+` | Regional Exchange Colocation |
| **[`cex-arbitrage-desk-api`](https://github.com/dhlyf666666/cex-arbitrage-desk-api)** | Physically Isolated Read-Only **`arb-desk-api`** | `:8081` | Observer / Audit DMZ |
| **[`cex-arbitrage-admin-web`](https://github.com/dhlyf666666/cex-arbitrage-admin-web)** | Standalone **Admin Console Web** | `:3000` | Private Control Network |
| **[`cex-arbitrage-desk-web`](https://github.com/dhlyf666666/cex-arbitrage-desk-web)** | Standalone Read-Only **Observation Desk Web** | `:3001` | Observer / Audit DMZ |

---

## Core Execution Guarantees

- **Zero UI / Zero Admin Surface**: Binds only `/worker/health` and Prometheus `/metrics`.
- **Monotonic Split-Brain Fencing Leases (`lease_epoch`)**: Automatically freezes new entries locally if heartbeat lease TTL (`10s`) expires during a network partition, eliminating duplicate order execution.
- **Intra-Node 4-Plane Kernel (`0.1 µs`)**: Connects directly to exchange WebSockets (pruning subscriptions strictly to its leased symbols), running $O(1)$ `InvertedSymbolIndex` (>99% scan pruning), `ConflatingShardMailbox`, and `std::panic::catch_unwind` `StrategySandboxSupervisor`.

---

## Quickstart (Regional Execution Host)

```bash
git clone https://github.com/dhlyf666666/cex-arbitrage-worker.git
cd cex-arbitrage-worker

# Run clippy & headless probe isolation tests
cargo clippy --all-targets -- -D warnings
cargo test

# Launch Tokyo execution worker connecting to Control-Plane Admin-API (:8080)
ARB_CLUSTER_SECRET="arb-cluster-v4-local-hmac-token" \
cargo run --release -- \
  --node-id worker-tokyo-01 \
  --region ap-northeast-1 \
  --zone apne1-az4 \
  --control-url http://127.0.0.1:8080 \
  --listen-port 9091 \
  --shards 8 \
  --binance-rtt-ms 2 --okx-rtt-ms 19 --bybit-rtt-ms 24
```

---

## Sponsor & License

- **TRON (TRC20) Sponsor**: `TAyjKbXhFkoiX3LfXjXXyiYJvs6tsq9uzu`
- Released under the [MIT License](./LICENSE).
