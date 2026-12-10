# ArbitrageOS High-Frequency Execution Worker (`cex-arbitrage-worker`)

**English** | **[简体中文](./README.zh-CN.md)**

Standalone **Multi-Shard High-Frequency CEX Arbitrage Execution Plane** (`arb-worker :9091+`) written in Rust for the **ArbitrageOS 5-Repository Quantitative Suite**.

Deployed directly adjacent to exchange matching engines (`ap-northeast-1` Tokyo for Binance, `ap-east-1` Hong Kong for OKX, `ap-southeast-1` Singapore for Bybit), each `arb-worker` binary owns its complete **26-module execution kernel** in-process — with **zero Cargo dependency on `cex-arbitrage-system`**, **zero SQLite disk I/O**, and **zero Admin UI/RBAC code** — executing dual-leg arbitrage from L2 tick ingestion to order dispatch in **`~0.1 µs` (`100 ns`)**.

---

## ArbitrageOS 5-Repository Commercial Suite

| Repository | Role | Default Port | Security Zone |
|------------|------|--------------|---------------|
| **[`cex-arbitrage-system`](https://github.com/dhlyf666666/cex-arbitrage-system)** | Control-Plane **`arb-admin-api`**, Fleet Scheduler & Encrypted Vault | `:8080` | Private Control Network |
| **[`cex-arbitrage-worker`](https://github.com/dhlyf666666/cex-arbitrage-worker)** *(This Repo)* | Autonomous Multi-Shard Execution Node (**`arb-worker`**) | `:9091+` | Regional Exchange Colocation |
| **[`cex-arbitrage-desk-api`](https://github.com/dhlyf666666/cex-arbitrage-desk-api)** | Physically Isolated Read-Only **`arb-desk-api`** | `:8081` | Observer / Audit DMZ |
| **[`cex-arbitrage-admin-web`](https://github.com/dhlyf666666/cex-arbitrage-admin-web)** | Standalone **Admin Console Web** | `:3000` | Private Control Network |
| **[`cex-arbitrage-desk-web`](https://github.com/dhlyf666666/cex-arbitrage-desk-web)** | Standalone Read-Only **Observation Desk Web** | `:3001` | Observer / Audit DMZ |

---

## Complete Standalone Codebase Architecture

```text
cex-arbitrage-worker/
├── config/
│   └── worker.default.toml        # Embedded fallback strategy, risk & shard runtime config
├── src/
│   ├── main.rs                    # Headless CLI entrypoint (--node-id, --region, --shards, --control-url)
│   ├── lib.rs                     # Standalone execution-plane library exports
│   ├── node.rs                    # WorkerExecutionNode: wires WS feeds -> shards -> sandboxes -> OMS
│   ├── http_probe.rs              # Headless /worker/health & Prometheus /metrics exporter ONLY
│   ├── config.rs                  # Runtime execution & strategy parameters
│   ├── persistence.rs             # Lock-light in-memory RCU ConfigManager (zero SQLite disk stalls)
│   ├── types.rs                   # Shared wire DTOs re-exported from pure contract crate `arb-types`
│   ├── runtime/                   # 0.1 µs Multi-Shard Execution Kernel
│   │   ├── index.rs               # FNV-1a Base-Asset Consistent Hashing & O(1) InvertedSymbolIndex (>99% scan pruning)
│   │   ├── mailbox.rs             # Lock-light O(1) latest-tick ConflatingShardMailbox per shard
│   │   ├── sandbox.rs             # std::panic::catch_unwind StrategySandboxSupervisor & latency circuit breaker
│   │   ├── wal_pipeline.rs        # Lock-free AtomicUsize::try_update bounded backpressure queue
│   │   └── mod.rs                 # ClusterRuntime shard topology coordinator
│   ├── market/                    # Direct Exchange Market-Data Plane
│   │   ├── binance.rs             # Direct Binance Spot/Futures L2 Depth & Mark/Funding WebSocket feed
│   │   ├── okx.rs                 # Direct OKX v5 Books5 & Funding Rate WebSocket feed
│   │   ├── bybit.rs               # Direct Bybit v5 Unified Orderbook & Tickers WebSocket feed
│   │   ├── astralx.rs             # Direct AstralX V10 Spot/Future depth_full & feeRate WebSocket feed
│   │   ├── store.rs               # Lock-free DashMap L2 OrderBook store & multi-level VWAP sweeper
│   │   ├── rtt_prober.rs          # Live TCP gateway RTT latency prober (20s background measurement)
│   │   ├── simulator.rs           # Deterministic L2 geometric Brownian simulator & chaos drill injector
│   │   └── mod.rs                 # Dynamic leased-symbol WebSocket subscription orchestrator
│   ├── strategy/                  # 6 Production Quantitative Arbitrage Engines
│   │   ├── spatial.rs             # Spot Cross-Exchange Taker-Taker, Maker-Taker & Perp Cross-Basis
│   │   ├── funding.rs             # Delta-Neutral Cash-and-Carry Perpetual Funding Harvesting
│   │   ├── triangular.rs          # Intra-Exchange 3-Leg Atomic Triangular Arbitrage
│   │   ├── dislocation.rs         # Cross-Venue Liquidity Dislocation & Outage Mean-Reversion Sniper
│   │   └── mod.rs                 # Sharded dirty-symbol batch evaluator
│   ├── execution/                 # Dual-Leg Order Execution & Auto-Rollback Plane
│   │   ├── live.rs                # Native HMAC-SHA256 IOC REST order signers (Binance / OKX / Bybit / AstralX V10)
│   │   ├── paper.rs               # Realistic L2 VWAP depth-sweeping paper fill simulator
│   │   ├── coordinator.rs         # Concurrent tokio::join! dual-leg dispatcher & single-leg emergency unwind
│   │   ├── portfolio.rs           # Real-time venue balance, margin & inventory skew ledger
│   │   └── mod.rs                 # Dynamic Paper / Live mode switcher
│   ├── risk/
│   │   └── mod.rs                 # Sliced NodeRiskQuota enforcement, stale-book guard, fake-spread shield & depeg breaker
│   ├── oms/
│   │   └── mod.rs                 # Leg-level State Machine OMS & Net PnL attribution
│   ├── positions/
│   │   └── mod.rs                 # Pure in-memory hedged position tracker
│   ├── subscription/
│   │   └── mod.rs                 # Exchange L2 tier & connection pool planner
│   ├── catalog/
│   │   └── mod.rs                 # Tick-size, lot-size & minimum notional normalizer
│   └── agent/                     # Control-Plane Fleet Agent & Split-Brain Protection
│       ├── lease_fencer.rs        # Monotonic `lease_epoch` fencer & autonomous 10s TTL Safe-Hold tripwire
│       ├── outbox.rs              # 512-entry ResilientOutbox ring buffer surviving Control-Plane restarts
│       ├── sys_metrics.rs         # Real Linux /proc/self/statm RSS & CPU utilization sampler
│       └── mod.rs                 # 1.5s heartbeat, lease reconciliation & telemetry batch flusher
└── tests/
    └── worker_execution_tests.rs  # Consistent hashing, conflation, panic quarantine, TTL fencing & rollback tests
```

---

## Core Execution & Reliability Guarantees

- **2-Tier Strategy Sharding (Inter-Node Affinity + Intra-Node Consistent Hashing)**:
  1. **Inter-Node**: Pulls `StrategyAssignmentLease` and sliced `NodeRiskQuota` from `arb-admin-api (:8080)` every `1.5s`, pruning outbound exchange WebSocket subscriptions strictly to leased symbols.
  2. **Intra-Node**: Routes base assets via FNV-1a consistent hashing (`ETH/USDT` and `ETH/BTC` co-locate on the same shard) through `O(1)` `InvertedSymbolIndex` and `ConflatingShardMailbox`.
- **Autonomous Split-Brain Lease Fencing (`LeaseFencer`)**: Monotonically tracks `node_lease_epoch`; if `arb-admin-api` becomes unreachable past `lease_expires_at_ms` (`10s` TTL), the worker autonomously trips Safe-Hold and halts new order entries before the Control-Plane reassigns its lease elsewhere.
- **Hot-Synced Runtime Config, Isolated Venues & Credentials (`WorkerRuntimeConfigSync`)**: Automatically applies `Paper <-> Live` mode switches, 6-strategy spread/notional parameters, per-venue isolation shields, and active exchange API keys pushed over the `X-Cluster-Node-Token` channel within `1.5s`, while its reactive WebSocket supervisor tears down and re-subscribes native Binance/OKX/Bybit streams whenever leased symbols change.
- **Zero Data Loss Across Control-Plane Restarts (`ResilientOutbox`)**: Buffers fills and top arbitrage opportunities in a local bounded ring buffer until `arb-admin-api` acknowledges receipt.

---

## Quickstart (Regional Execution Host)

```bash
git clone https://github.com/dhlyf666666/cex-arbitrage-worker.git
cd cex-arbitrage-worker

# Run strict clippy & 6 standalone execution/fencing/hot-sync integration tests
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
