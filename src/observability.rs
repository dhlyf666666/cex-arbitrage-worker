use std::fs;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

static WORKER_PANIC_SINK: OnceLock<WorkerObservability> = OnceLock::new();

/// 执行节点主机与进程资源性能快照（读取 Linux `/proc` 并在本地开发环境安全回退）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkerHostPerfSnapshot {
    pub cpu_cores: usize,
    pub cpu_load_1m: f64,
    pub cpu_load_per_core_pct: f64,
    pub host_mem_used_pct: f64,
    pub host_mem_available_mb: u64,
    pub host_swap_used_mb: u64,
    pub process_rss_mb: u64,
    pub open_fds_count: usize,
}

/// 负责采集 `arb-worker` 执行节点的资源占用、广播队列滞后计数与未捕获 Panic 异常。
#[derive(Clone, Default)]
pub struct WorkerObservability {
    runtime_panics: Arc<AtomicU64>,
    broadcast_lagged_events: Arc<AtomicU64>,
    last_panic: Arc<RwLock<Option<String>>>,
}

impl WorkerObservability {
    /// 创建执行节点监控追踪器。
    pub fn new() -> Self {
        Self::default()
    }

    /// 安装执行节点全局 Panic 钩子，捕获任何分片线程或行情协程的意外崩溃。
    pub fn install_global_panic_hook(&self) {
        let _ = WORKER_PANIC_SINK.set(self.clone());
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let loc = info
                .location()
                .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()))
                .unwrap_or_else(|| "unknown_location".to_string());
            let payload = if let Some(s) = info.payload().downcast_ref::<&str>() {
                (*s).to_string()
            } else if let Some(s) = info.payload().downcast_ref::<String>() {
                s.clone()
            } else {
                "non-string panic payload".to_string()
            };
            tracing::error!(
                location = %loc,
                panic = %payload,
                "arb-worker 捕获到运行时任务 Panic 崩溃"
            );
            if let Some(sink) = WORKER_PANIC_SINK.get() {
                sink.record_panic(format!("{} @ {}", payload, loc));
            }
            prev(info);
        }));
    }

    /// 记录一次未在策略沙箱内拦截的运行时崩溃。
    pub fn record_panic(&self, detail: String) {
        self.runtime_panics.fetch_add(1, Ordering::Relaxed);
        *self.last_panic.write() = Some(detail);
    }

    /// 记录行情广播通道在突发流量下的跳跃事件数。
    pub fn record_broadcast_lag(&self, skipped: u64) {
        self.broadcast_lagged_events
            .fetch_add(skipped, Ordering::Relaxed);
    }

    pub fn runtime_panics_total(&self) -> u64 {
        self.runtime_panics.load(Ordering::Relaxed)
    }

    pub fn broadcast_lagged_total(&self) -> u64 {
        self.broadcast_lagged_events.load(Ordering::Relaxed)
    }

    pub fn last_panic(&self) -> Option<String> {
        self.last_panic.read().clone()
    }

    /// 采集当前执行节点所在主机的 CPU、物理内存、Swap、进程 RSS 与文件描述符数量。
    pub fn sample_host_perf(&self) -> WorkerHostPerfSnapshot {
        let cpu_cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1);
        let l1 = fs::read_to_string("/proc/loadavg")
            .ok()
            .and_then(|s| s.split_whitespace().next()?.parse::<f64>().ok())
            .unwrap_or(0.0);
        let cpu_pct = ((l1 / cpu_cores as f64) * 1000.0).round() / 10.0;
        let (mem_total, mem_avail, swap_total, swap_free) = read_meminfo();
        let mem_used = mem_total.saturating_sub(mem_avail);
        let mem_pct = if mem_total > 0 {
            ((mem_used as f64 / mem_total as f64) * 1000.0).round() / 10.0
        } else {
            0.0
        };
        let rss_kb = fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|raw| {
                raw.lines().find_map(|l| {
                    l.strip_prefix("VmRSS:")?
                        .split_whitespace()
                        .next()?
                        .parse::<u64>()
                        .ok()
                })
            })
            .unwrap_or(0);
        let open_fds = fs::read_dir("/proc/self/fd")
            .or_else(|_| fs::read_dir("/dev/fd"))
            .map(|e| e.count())
            .unwrap_or(0);

        WorkerHostPerfSnapshot {
            cpu_cores,
            cpu_load_1m: l1,
            cpu_load_per_core_pct: cpu_pct,
            host_mem_used_pct: mem_pct,
            host_mem_available_mb: mem_avail / 1024,
            host_swap_used_mb: swap_total.saturating_sub(swap_free) / 1024,
            process_rss_mb: rss_kb / 1024,
            open_fds_count: open_fds,
        }
    }
}

fn read_meminfo() -> (u64, u64, u64, u64) {
    let Ok(raw) = fs::read_to_string("/proc/meminfo") else {
        return (0, 0, 0, 0);
    };
    let (mut mt, mut ma, mut mf, mut st, mut sf) = (0u64, 0u64, 0u64, 0u64, 0u64);
    for line in raw.lines() {
        let mut it = line.split_whitespace();
        let Some(k) = it.next() else { continue };
        let Some(v) = it.next().and_then(|s| s.parse::<u64>().ok()) else {
            continue;
        };
        match k {
            "MemTotal:" => mt = v,
            "MemAvailable:" => ma = v,
            "MemFree:" => mf = v,
            "SwapTotal:" => st = v,
            "SwapFree:" => sf = v,
            _ => {}
        }
    }
    (mt, if ma > 0 { ma } else { mf }, st, sf)
}
