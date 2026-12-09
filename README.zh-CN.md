# ArbitrageOS 跨机房纯血无头交易执行节点 (`cex-arbitrage-worker`)

**[English](./README.md)** | **简体中文**

**ArbitrageOS 五仓库商业级量化套利套件**中的 **独立高频交易执行节点仓库**（二进制 `arb-worker`，默认探针端口 `:9091+`）。

专为跨机房就近撮合部署设计（如东京 `ap-northeast-1` 跑币安主力策略、香港 `ap-east-1` 跑 OKX 统一账户策略、新加坡 `ap-southeast-1` 跑 Bybit 策略）。节点启动后通过 `X-Cluster-Node-Token` 自动向 [`arb-admin-api (:8080)`](https://github.com/dhlyf666666/cex-arbitrage-system) 注册上报真实 OS 内存/CPU 与各交易所 RTT 延迟，而**节点内部继续保持 `0.1 µs` 单进程多核无锁共享内存执行**！

---

## ArbitrageOS 五大物理独立 Git 仓库全景

| 独立仓库 | 服务职责 | 默认端口 | 部署安全分区 |
|----------|---------|---------|-------------|
| **[`cex-arbitrage-system`](https://github.com/dhlyf666666/cex-arbitrage-system)** | Rust 核心量化引擎与 **`arb-admin-api`** 管控调度后端 | `:8080` | 内网核心管控区 |
| **[`cex-arbitrage-worker`](https://github.com/dhlyf666666/cex-arbitrage-worker)** *(本仓库)* | **跨机房纯血无头高频执行节点 (`arb-worker`)** | `:9091+` | 交易所就近机房 (东京/香港/新加坡) |
| **[`cex-arbitrage-desk-api`](https://github.com/dhlyf666666/cex-arbitrage-desk-api)** | 物理只读脱敏观测后端 (`arb-desk-api`) | `:8081` | 办公 / 审计隔离区 (DMZ) |
| **[`cex-arbitrage-admin-web`](https://github.com/dhlyf666666/cex-arbitrage-admin-web)** | 独立系统管理后台前端 | `:3000` | 内网核心管控区 |
| **[`cex-arbitrage-desk-web`](https://github.com/dhlyf666666/cex-arbitrage-desk-web)** | 独立只读实时观测台前端 | `:3001` | 办公 / 审计隔离区 (DMZ) |

---

## 核心执行与容灾保障

- **零 UI / 零管理接口暴露**：仅暴露 `/worker/health` 健康检查与 `/metrics` Prometheus 指标。
- **防脑裂单调递增租约锁 (`lease_epoch`)**：一旦机房网络分区导致租约 TTL（默认 10 秒）到期未续租，节点自动触发本地安全冻结停止开新仓，从物理与协议双层消灭多机重复发单。
- **单机 500+ 币对 × 100+ 策略无锁多核分片**：节点直连交易所 WebSocket（仅按需订阅本节点租约名下币对），内置 $O(1)$ 倒排索引路由、最新行情覆盖合并与 `catch_unwind` 单策略崩溃隔离沙箱。

---

## 快速编译与单节点部署

```bash
git clone https://github.com/dhlyf666666/cex-arbitrage-worker.git
cd cex-arbitrage-worker

# 代码规范检查与无头探针隔离单元测试
cargo clippy --all-targets -- -D warnings
cargo test

# 在东京交易服务器启动无头执行节点，自动向远程管控中心注册心跳
ARB_CLUSTER_SECRET="arb-cluster-v4-local-hmac-token" \
cargo run --release -- \
  --node-id worker-tokyo-01 \
  --region ap-northeast-1 \
  --zone apne1-az4 \
  --control-url http://<ADMIN_API_IP>:8080 \
  --listen-port 9091 \
  --shards 8 \
  --binance-rtt-ms 2 --okx-rtt-ms 19 --bybit-rtt-ms 24
```

---

## 赞助与开源协议

- **TRON (TRC20) 赞助地址**：`TAyjKbXhFkoiX3LfXjXXyiYJvs6tsq9uzu`
- 基于 [MIT License](./LICENSE) 开源发布。
