use std::collections::VecDeque;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use arb_types::{SandboxStatus, StrategySandboxSnapshot};
use dashmap::DashMap;
use parking_lot::Mutex;

struct SandboxTelemetry {
    label: String,
    status: SandboxStatus,
    consecutive_sla_breaches: u32,
    latencies_us: VecDeque<u64>,
    max_eval_us: u64,
    last_error: Option<String>,
}

struct SandboxEntry {
    strategy_id: String,
    sla_budget_us: AtomicU64,
    evaluations_total: AtomicU64,
    panics_caught_total: AtomicU64,
    sla_breaches_total: AtomicU64,
    last_eval_us: AtomicU64,
    arm_panic_drill: AtomicBool,
    inner: Mutex<SandboxTelemetry>,
}

/// Supervises all running strategy instances with `catch_unwind` panic containment and
/// microsecond latency SLA circuit breakers so one runaway or crashing strategy NEVER impacts other strategies.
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
        if let Some(existing) = self.entries.get(strategy_id) {
            let mut g = existing.inner.lock();
            if g.label != label && !label.is_empty() {
                g.label = label.to_string();
            }
            return;
        }
        let entry = Arc::new(SandboxEntry {
            strategy_id: strategy_id.to_string(),
            sla_budget_us: AtomicU64::new(self.default_sla_budget_us),
            evaluations_total: AtomicU64::new(0),
            panics_caught_total: AtomicU64::new(0),
            sla_breaches_total: AtomicU64::new(0),
            last_eval_us: AtomicU64::new(0),
            arm_panic_drill: AtomicBool::new(false),
            inner: Mutex::new(SandboxTelemetry {
                label: label.to_string(),
                status: SandboxStatus::Healthy,
                consecutive_sla_breaches: 0,
                latencies_us: VecDeque::with_capacity(64),
                max_eval_us: 0,
                last_error: None,
            }),
        });
        self.entries.insert(strategy_id.to_string(), entry);
    }

    pub fn is_runnable(&self, strategy_id: &str) -> bool {
        let Some(entry) = self.entries.get(strategy_id) else {
            return true;
        };
        let status = entry.inner.lock().status;
        !matches!(
            status,
            SandboxStatus::QuarantinedPanic | SandboxStatus::QuarantinedLatencySla
        )
    }

    /// Arms a one-shot simulated panic inside `strategy_id` to demonstrate live `catch_unwind` isolation.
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
        let mut g = entry.inner.lock();
        g.status = SandboxStatus::Healthy;
        g.consecutive_sla_breaches = 0;
        g.last_error = None;
        true
    }

    /// Runs `f` inside a panic-contained, SLA-timed sandbox.
    /// Returns `Err(panic_reason)` if quarantined or caught a panic; `Ok(R)` on normal completion.
    pub fn execute_isolated<F, R>(
        &self,
        strategy_id: &str,
        label: &str,
        f: F,
    ) -> Result<Option<R>, String>
    where
        F: FnOnce() -> R,
    {
        self.ensure_registered(strategy_id, label);
        let entry = Arc::clone(self.entries.get(strategy_id).expect("registered").value());

        {
            let status = entry.inner.lock().status;
            if matches!(
                status,
                SandboxStatus::QuarantinedPanic | SandboxStatus::QuarantinedLatencySla
            ) {
                return Ok(None);
            }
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
                let budget = entry.sla_budget_us.load(Ordering::Relaxed);
                let mut g = entry.inner.lock();
                if g.latencies_us.len() >= 64 {
                    g.latencies_us.pop_front();
                }
                g.latencies_us.push_back(elapsed_us);
                if elapsed_us > g.max_eval_us {
                    g.max_eval_us = elapsed_us;
                }
                if elapsed_us > budget {
                    entry.sla_breaches_total.fetch_add(1, Ordering::Relaxed);
                    g.consecutive_sla_breaches += 1;
                    if g.consecutive_sla_breaches >= 8 {
                        g.status = SandboxStatus::QuarantinedLatencySla;
                        g.last_error = Some(format!(
                            "Auto-quarantined: 8 consecutive evals exceeded {} µs SLA budget (last={} µs)",
                            budget, elapsed_us
                        ));
                    } else if g.consecutive_sla_breaches >= 3 {
                        g.status = SandboxStatus::ThrottledSla;
                    }
                } else {
                    g.consecutive_sla_breaches = 0;
                    if g.status == SandboxStatus::ThrottledSla {
                        g.status = SandboxStatus::Healthy;
                    }
                }
                Ok(Some(val))
            }
            Err(payload) => {
                entry.panics_caught_total.fetch_add(1, Ordering::Relaxed);
                let msg = if let Some(s) = payload.downcast_ref::<&str>() {
                    (*s).to_string()
                } else if let Some(s) = payload.downcast_ref::<String>() {
                    s.clone()
                } else {
                    "Unknown strategy thread panic".to_string()
                };
                let mut g = entry.inner.lock();
                g.status = SandboxStatus::QuarantinedPanic;
                g.last_error = Some(msg.clone());
                Err(msg)
            }
        }
    }

    pub fn snapshots(&self) -> Vec<StrategySandboxSnapshot> {
        let mut out: Vec<StrategySandboxSnapshot> = self
            .entries
            .iter()
            .map(|item| {
                let e = item.value();
                let g = e.inner.lock();
                let p99 = if g.latencies_us.is_empty() {
                    0
                } else {
                    let mut sorted: Vec<u64> = g.latencies_us.iter().copied().collect();
                    sorted.sort_unstable();
                    let idx = ((sorted.len() * 99) / 100).min(sorted.len() - 1);
                    sorted[idx]
                };
                StrategySandboxSnapshot {
                    strategy_id: e.strategy_id.clone(),
                    label: g.label.clone(),
                    status: g.status,
                    evaluations_total: e.evaluations_total.load(Ordering::Relaxed),
                    panics_caught_total: e.panics_caught_total.load(Ordering::Relaxed),
                    sla_breaches_total: e.sla_breaches_total.load(Ordering::Relaxed),
                    sla_budget_us: e.sla_budget_us.load(Ordering::Relaxed),
                    last_eval_us: e.last_eval_us.load(Ordering::Relaxed),
                    p99_eval_us: p99,
                    max_eval_us: g.max_eval_us,
                    last_error: g.last_error.clone(),
                }
            })
            .collect();
        out.sort_by(|a, b| a.strategy_id.cmp(&b.strategy_id));
        out
    }
}
