# ArbitrageOS 高频分布式策略执行节点 (`cex-arbitrage-worker`)

**[English](./README.md)** | **简体中文**

**ArbitrageOS 五仓物理隔离商业量化套件**中的纯无头（Headless）跨地域高频执行面仓库（`arb-worker :9091+`，纯 Rust 实现）。

每个 `arb-worker` 节点贴近各大交易所撮合机房独立部署（如东京 `ap-northeast-1` 贴近币安、香港 `ap-east-1` 贴近 OKX、新加坡 `ap-southeast-1` 贴近 Bybit）。本仓库拥有**完整自包含的 26 模块高频执行内核**——**对 `cex-arbitrage-system` 零 Cargo 代码依赖、零 SQLite 磁盘 I/O 阻塞、零后台管理页面或 RBAC 代码**——从直连交易所 WebSocket L2 行情摄入到多协程并发双腿下单全链路内存耗时仅 **`~0.1 µs`（`100 纳秒`）**。

---

## ArbitrageOS 五仓物理分离架构全景

| 仓库 | 服务职责 | 默认端口 | 安全隔离域 |
|------|----------|----------|------------|
| **[`cex-arbitrage-system`](https://github.com/dhlyf666666/cex-arbitrage-system)** | 控制面 **`arb-admin-api`**、集群租约调度器与 `AES-256-GCM` 密钥金库 | `:8080` | 核心内网控制区 |
| **[`cex-arbitrage-worker`](https://github.com/dhlyf666666/cex-arbitrage-worker)** *(本仓库)* | 自包含多分片高频执行节点 (**`arb-worker`**) | `:9091+` | 交易所同城机房执行区 |
| **[`cex-arbitrage-desk-api`](https://github.com/dhlyf666666/cex-arbitrage-desk-api)** | 物理隔离只读观测后端 (**`arb-desk-api`**) | `:8081` | 交易大厅 / 审计 DMZ 区 |
| **[`cex-arbitrage-admin-web`](https://github.com/dhlyf666666/cex-arbitrage-admin-web)** | 独立企业级**管理控制台前端** | `:3000` | 核心内网控制区 |
| **[`cex-arbitrage-desk-web`](https://github.com/dhlyf666666/cex-arbitrage-desk-web)** | 独立只读**实时监控台前端** | `:3001` | 交易大厅 / 审计 DMZ 区 |

---

## 完整模块化代码结构（共 26 个核心业务模块）

```text
cex-arbitrage-worker/
├── config/
│   └── worker.default.toml        # 内嵌默认策略参数、风控阈值与分片运行时配置
├── src/
│   ├── main.rs                    # 无头节点 CLI 启动入口 (--node-id, --region, --shards, --control-url)
│   ├── lib.rs                     # 独立高频执行引擎库模块导出
│   ├── node.rs                    # WorkerExecutionNode：串联行情流 -> 一致性哈希分片 -> 策略沙箱 -> 双腿 OMS
│   ├── http_probe.rs              # 仅暴露 /worker/health 存活探针与 Prometheus /metrics 指标接口
│   ├── config.rs                  # 执行模式、交易所费率与 6 大策略参数模型
│   ├── persistence.rs             # 纯内存无阻塞 RCU ConfigManager（彻底剥离 SQLite 磁盘写入停顿）
│   ├── types.rs                   # 复用纯通信契约包 `arb-types` 的行情与集群协议 DTO
│   ├── runtime/                   # 0.1 µs 多分片内存执行内核
│   │   ├── index.rs               # FNV-1a 基础资产一致性哈希 + O(1) InvertedSymbolIndex 倒排索引（剔除 >99% 无关扫描）
│   │   ├── mailbox.rs             # O(1) 最新快照折叠邮箱 ConflatingShardMailbox（爆发流量零堆积）
│   │   ├── sandbox.rs             # std::panic::catch_unwind 策略异常沙箱隔离与超时熔断器
│   │   ├── wal_pipeline.rs        # 基于 AtomicUsize::try_update 的无锁有界背压队列
│   │   └── mod.rs                 # 节点内多线程 Shard 拓扑协调器
│   ├── market/                    # 交易所直连行情面（按租约动态裁剪订阅）
│   │   ├── binance.rs             # Binance 现货/合约 L2 深度与资金费率 WebSocket 直连器
│   │   ├── okx.rs                 # OKX v5 Books5 深度与资金费率 WebSocket 直连器
│   │   ├── bybit.rs               # Bybit v5 统一账户盘口与 Tickers WebSocket 直连器
│   │   ├── astralx.rs             # AstralX V10 现货/永续 depth_full 与 feeRate WebSocket 直连器
│   │   ├── store.rs               # DashMap 无锁 L2 订单簿内存库与多档位 VWAP 滑点扫盘计算器
│   │   ├── rtt_prober.rs          # 交易所网关实时 TCP 握手 RTT 延迟探测器（每 20 秒实测上报）
│   │   ├── simulator.rs           # 确定性 L2 行情仿真器与单腿故障/脱锚混沌演练注入器
│   │   └── mod.rs                 # 行情通道生命周期编排
│   ├── strategy/                  # 6 大生产级量化套利策略引擎
│   │   ├── spatial.rs             # 跨所现货吃单套利 (Taker-Taker)、挂单吃单套利 (Maker-Taker) 与永续跨所基差套利
│   │   ├── funding.rs             # Delta 中性期现资金费率收割策略 (Cash & Carry)
│   │   ├── triangular.rs          # 单所三腿原子三角套利引擎
│   │   ├── dislocation.rs         # 小所插针 / 流动性枯竭跨所价格脱锚狙击引擎
│   │   └── mod.rs                 # 基于脏币对批次的分片沙箱扫描调度器
│   ├── execution/                 # 并发双腿执行与单腿应急回滚面
│   │   ├── live.rs                # Binance / OKX / Bybit / AstralX V10 原生 HMAC-SHA256 IOC 实盘签名下单执行器
│   │   ├── paper.rs               # 基于真实 L2 盘口深度的 VWAP 仿真成交引擎
│   │   ├── coordinator.rs         # tokio::join! 双腿并发发单协调器与单腿拒单毫秒级反向平仓回滚器
│   │   ├── portfolio.rs           # 多所账户余额、保证金占用与库存偏移账本
│   │   └── mod.rs                 # Paper / Live 动态执行切换器
│   ├── risk/
│   │   └── mod.rs                 # 节点级风控配额切片 (NodeRiskQuota)、陈旧盘口拦截、假价差陷阱护盾与稳定币脱锚熔断
│   ├── oms/
│   │   └── mod.rs                 # 腿级订单状态机 OMS 与净收益归因核算
│   ├── positions/
│   │   └── mod.rs                 # 纯内存对冲头寸敞口追踪器
│   ├── subscription/
│   │   └── mod.rs                 # 交易所 L2 档位与连接池容量规划器
│   ├── catalog/
│   │   └── mod.rs                 # 最小步长 (Tick/Lot Size) 与最小名义金额规整器
│   └── agent/                     # 控制面集群通信代理与防脑裂保护
│       ├── lease_fencer.rs        # 单调递增 `lease_epoch` 租约围栏与 10s TTL 超时本地自动驻车熔断器
│       ├── outbox.rs              # 512 容量本地回传缓冲环 ResilientOutbox（控制面短暂重启零丢单）
│       ├── sys_metrics.rs         # Linux /proc/self/statm 真实进程 RSS 内存与 CPU 采样器
│       └── mod.rs                 # 1.5 秒心跳上报、租约对齐与成交遥测批量回传代理
└── tests/
    └── worker_execution_tests.rs  # 一致性哈希、行情折叠、Panic 沙箱隔离、脑裂围栏与单腿回滚集成测试
```

---

## 核心架构保障

1. **两级策略分片机制（跨节点延迟亲和调度 + 节点内一致性哈希分片）**：
   - **第一级（跨节点）**：每 `1.5s` 从 `arb-admin-api (:8080)` 同步分配给本节点的 `StrategyAssignmentLease` 策略租约与切片后的 `NodeRiskQuota` 风控额度，仅订阅本节点所分配币对的 WebSocket 深度流。
   - **第二级（节点内）**：按基础资产名做 FNV-1a 一致性哈希（确保 `ETH/USDT` 与 `ETH/BTC` 落在同一分片协程无锁读取），配合 `O(1)` 倒排索引与最新行情折叠邮箱消除慢消费者积压。
2. **防脑裂单调租约围栏（`LeaseFencer`）**：一旦网络分区导致 `10s` 租约 TTL 到期未续租，Worker 在本地立即自动触发 Safe-Hold 冻结新开仓，在控制面将策略漂移给其他节点前彻底杜绝双节点重复下单。
3. **动态参数、交易所隔离与密钥热下发（`WorkerRuntimeConfigSync`）+ 自适应行情重订阅**：管理后台修改 `Paper / Live` 模式、6 大策略阈值、单所紧急熔断隔离或交易所子账户 API Key 后，`1.5s` 内自动同步至远程 Worker 节点生效；租约币对发生漂移时，行情监督协程自动退订旧流并精准重连新租约币对的原生 WebSocket 通道。
4. **控制面重启零丢单缓冲（`ResilientOutbox`）**：成交回报与套利信号在本地环形缓冲区暂存，直至收到 `arb-admin-api` 确认 ACK 后才出队。

---

## 快速启动

```bash
git clone https://github.com/dhlyf666666/cex-arbitrage-worker.git
cd cex-arbitrage-worker

# 运行严格静态检查与 6 项核心执行/围栏/热同步集成测试
cargo clippy --all-targets -- -D warnings
cargo test

# 启动东京机房高频执行节点并自动注册至控制面 (:8080)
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

## 赞助与开源协议

- **TRON (TRC20) 赞助地址**: `TAyjKbXhFkoiX3LfXjXXyiYJvs6tsq9uzu`
- 本项目基于 [MIT License](./LICENSE) 开源。
