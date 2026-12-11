use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Instant;

use arb_types::{SandboxStatus, StrategySandboxSnapshot};
use dashmap::DashMap;
use parking_lot::RwLock;

const LATENCY_RING_SIZE: usize = 64;
const STATUS_HEALTHY: u8 = 0;
const STATUS_THROTTLED_SLA: u8 = 1;
const STATUS_QUARANTINED_SLA: u8 = 2;
const STATUS_QUARANTINED_PANIC: u8 = 3;

fn encode_status(status: SandboxStatus) -> u8 {
    match status {
        SandboxStatus::Healthy => STATUS_HEALTHY,
        SandboxStatus::ThrottledSla => STATUS_THROTTLED_SLA,
        SandboxStatus::QuarantinedLatencySla => STATUS_QUARANTINED_SLA,
        SandboxStatus::QuarantinedPanic => STATUS_QUARANTINED_PANIC,
    }
}

fn decode_status(code: u8) -> SandboxStatus {
    match code {
        STATUS_THROTTLED_SLA => SandboxStatus::ThrottledSla,
        STATUS_QUARANTINED_SLA => SandboxStatus::QuarantinedLatencySla,
        STATUS_QUARANTINED_PANIC => SandboxStatus::QuarantinedPanic,
        _ => SandboxStatus::Healthy,
    }
}

struct SandboxMeta {
    label: String,
    last_error: Option<String>,
}

struct SandboxEntry {
    strategy_id: String,
    status_code: AtomicU8,
    sla_budget_us: AtomicU64,
    evaluations_total: AtomicU64,
    panics_caught_total: AtomicU64,
    sla_breaches_total: AtomicU64,
    consecutive_sla_breaches: AtomicU32,
    last_eval_us: AtomicU64,
    max_eval_us: AtomicU64,
    ring_cursor: AtomicU64,
    latencies_ring: [AtomicU64; LATENCY_RING_SIZE],
    arm_panic_drill: AtomicBool,
    meta: RwLock<SandboxMeta>,
}

/// 无锁热路径策略隔离沙箱监督器：通过 `catch_unwind` 隔离崩溃，并使用原子环形缓冲统计微秒级耗时，彻底消除多分片并发评估时的互斥锁争用。
#[derive(Clone)]
pub struct StrategySandboxSupervisor {
    entries: Arc<DashMap<String, Arc<SandboxEntry>>>,
    default_sla_budget_us: u64,
}

impl Default for StrategySandboxSupervisor {
    fn default() -> Self {
        Self::new(8_000)
    }
}

impl StrategySandboxSupervisor {
    pub fn new(default_sla_budget_us: u64) -> Self {
        Self {
            entries: Arc::new(DashMap::new()),
            default_sla_budget_us: default_sla_budget_us.max(500),
        }
    }

    pub fn ensure_registered(&self, strategy_id: &str, label: &str) {
        if self.entries.contains_key(strategy_id) {
            return;
        }
        let ring = std::array::from_fn(|_| AtomicU64::new(0));
        let entry = Arc::new(SandboxEntry {
            strategy_id: strategy_id.to_string(),
            status_code: AtomicU8::new(STATUS_HEALTHY),
            sla_budget_us: AtomicU64::new(self.default_sla_budget_us),
            evaluations_total: AtomicU64::new(0),
            panics_caught_total: AtomicU64::new(0),
            sla_breaches_total: AtomicU64::new(0),
            consecutive_sla_breaches: AtomicU32::new(0),
            last_eval_us: AtomicU64::new(0),
            max_eval_us: AtomicU64::new(0),
            ring_cursor: AtomicU64::new(0),
            latencies_ring: ring,
            arm_panic_drill: AtomicBool::new(false),
            meta: RwLock::new(SandboxMeta {
                label: label.to_string(),
                last_error: None,
            }),
        });
        self.entries.entry(strategy_id.to_string()).or_insert(entry);
    }

    pub fn is_runnable(&self, strategy_id: &str) -> bool {
        let Some(entry) = self.entries.get(strategy_id) else {
            return true;
        };
        let code = entry.status_code.load(Ordering::Relaxed);
        code != STATUS_QUARANTINED_PANIC && code != STATUS_QUARANTINED_SLA
    }

    /// 注入单次故障演练崩溃标记，用于在线验证 `catch_unwind` 沙箱隔离能力。
    pub fn arm_fault_drill(&self, strategy_id: &str, label: &str) {
        self.ensure_registered(strategy_id, label);
        if let Some(entry) = self.entries.get(strategy_id) {
            entry.arm_panic_drill.store(true, Ordering::SeqCst);
        }
    }

    pub fn reset_sandbox(&self, strategy_id: &str) -> bool {
        let Some(entry) = self.entries.get(strategy_id) else {
            return false;
        };
        entry.arm_panic_drill.store(false, Ordering::SeqCst);
        entry.status_code.store(STATUS_HEALTHY, Ordering::Relaxed);
        entry.consecutive_sla_breaches.store(0, Ordering::Relaxed);
        entry.meta.write().last_error = None;
        true
    }

    /// 在零互斥锁争用的崩溃隔离与微秒级 SLA 计时沙箱内执行策略闭包。
    pub fn execute_isolated<F, R>(
        &self,
        strategy_id: &str,
        label: &str,
        f: F,
    ) -> Result<Option<R>, String>
    where
        F: FnOnce() -> R,
    {
        let entry = match self.entries.get(strategy_id) {
            Some(existing) => Arc::clone(existing.value()),
            None => {
                self.ensure_registered(strategy_id, label);
                Arc::clone(self.entries.get(strategy_id).expect("registered").value())
            }
        };

        let cur_status = entry.status_code.load(Ordering::Relaxed);
        if cur_status == STATUS_QUARANTINED_PANIC || cur_status == STATUS_QUARANTINED_SLA {
            return Ok(None);
        }

        let started = Instant::now();
        let drill_triggered = entry.arm_panic_drill.swap(false, Ordering::SeqCst);

        let outcome = catch_unwind(AssertUnwindSafe(|| {
            if drill_triggered {
                panic!(
                    "Fault-Drill Injected Panic in strategy '{}' (isolated via catch_unwind)",
                    entry.strategy_id
                );
            }
            f()
        }));

        let elapsed_us = started.elapsed().as_micros() as u64;
        entry.evaluations_total.fetch_add(1, Ordering::Relaxed);
        entry.last_eval_us.store(elapsed_us, Ordering::Relaxed);

        match outcome {
            Ok(val) => {
                Self::record_normal_completion(&entry, elapsed_us);
                Ok(Some(val))
            }
            Err(payload) => Err(Self::record_panic_quarantine(&entry, payload)),
        }
    }

    #[inline]
    fn record_normal_completion(entry: &SandboxEntry, elapsed_us: u64) {
        let slot = (entry.ring_cursor.fetch_add(1, Ordering::Relaxed) as usize) % LATENCY_RING_SIZE;
        entry.latencies_ring[slot].store(elapsed_us.max(1), Ordering::Relaxed);
        entry.max_eval_us.fetch_max(elapsed_us, Ordering::Relaxed);

        let budget = entry.sla_budget_us.load(Ordering::Relaxed);
        if elapsed_us > budget {
            entry.sla_breaches_total.fetch_add(1, Ordering::Relaxed);
            let consec = entry
                .consecutive_sla_breaches
                .fetch_add(1, Ordering::Relaxed)
                + 1;
            if consec >= 8 {
                entry.status_code.store(
                    encode_status(SandboxStatus::QuarantinedLatencySla),
                    Ordering::Relaxed,
                );
                entry.meta.write().last_error = Some(format!(
                    "Auto-quarantined: 8 consecutive evals exceeded {} µs SLA budget (last={} µs)",
                    budget, elapsed_us
                ));
            } else if consec >= 3 {
                let _ = entry.status_code.compare_exchange(
                    STATUS_HEALTHY,
                    STATUS_THROTTLED_SLA,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
            }
        } else {
            entry.consecutive_sla_breaches.store(0, Ordering::Relaxed);
            let _ = entry.status_code.compare_exchange(
                STATUS_THROTTLED_SLA,
                STATUS_HEALTHY,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
        }
    }

    fn record_panic_quarantine(
        entry: &SandboxEntry,
        payload: Box<dyn std::any::Any + Send>,
    ) -> String {
        entry.panics_caught_total.fetch_add(1, Ordering::Relaxed);
        let msg = if let Some(s) = payload.downcast_ref::<&str>() {
            (*s).to_string()
        } else if let Some(s) = payload.downcast_ref::<String>() {
            s.clone()
        } else {
            "Unknown strategy thread panic".to_string()
        };
        entry
            .status_code
            .store(STATUS_QUARANTINED_PANIC, Ordering::Relaxed);
        entry.meta.write().last_error = Some(msg.clone());
        msg
    }

    pub fn snapshots(&self) -> Vec<StrategySandboxSnapshot> {
        let mut out: Vec<StrategySandboxSnapshot> = self
            .entries
            .iter()
            .map(|item| {
                let e = item.value();
                let filled =
                    (e.ring_cursor.load(Ordering::Relaxed) as usize).min(LATENCY_RING_SIZE);
                let p99 = if filled == 0 {
                    0
                } else {
                    let mut samples: Vec<u64> = e.latencies_ring[..filled]
                        .iter()
                        .map(|a| a.load(Ordering::Relaxed))
                        .collect();
                    samples.sort_unstable();
                    let idx = ((samples.len() * 99) / 100).min(samples.len() - 1);
                    samples[idx]
                };
                let meta = e.meta.read();
                StrategySandboxSnapshot {
                    strategy_id: e.strategy_id.clone(),
                    label: meta.label.clone(),
                    status: decode_status(e.status_code.load(Ordering::Relaxed)),
                    evaluations_total: e.evaluations_total.load(Ordering::Relaxed),
                    panics_caught_total: e.panics_caught_total.load(Ordering::Relaxed),
                    sla_breaches_total: e.sla_breaches_total.load(Ordering::Relaxed),
                    sla_budget_us: e.sla_budget_us.load(Ordering::Relaxed),
                    last_eval_us: e.last_eval_us.load(Ordering::Relaxed),
                    p99_eval_us: p99,
                    max_eval_us: e.max_eval_us.load(Ordering::Relaxed),
                    last_error: meta.last_error.clone(),
                }
            })
            .collect();
        out.sort_by(|a, b| a.strategy_id.cmp(&b.strategy_id));
        out
    }
}
