use std::collections::{HashSet, VecDeque};

use parking_lot::Mutex;
use std::sync::Arc;
use uuid::Uuid;

use crate::types::{ArbitrageOpportunity, ExecutionReport};

struct OutboxInner {
    opps: VecDeque<ArbitrageOpportunity>,
    execs: VecDeque<ExecutionReport>,
    seen_opps: HashSet<Uuid>,
    seen_execs: HashSet<Uuid>,
    max_capacity: usize,
}

/// Bounded local Outbox ring buffer allowing `arb-worker` to continue executing leased strategies
/// uninterrupted during brief `arb-admin-api` restarts and flush fills once Control-Plane recovers.
#[derive(Clone)]
pub struct ResilientOutbox {
    inner: Arc<Mutex<OutboxInner>>,
}

impl ResilientOutbox {
    pub fn new(max_capacity: usize) -> Self {
        let cap = max_capacity.max(32);
        Self {
            inner: Arc::new(Mutex::new(OutboxInner {
                opps: VecDeque::with_capacity(cap),
                execs: VecDeque::with_capacity(cap),
                seen_opps: HashSet::with_capacity(cap * 2),
                seen_execs: HashSet::with_capacity(cap * 2),
                max_capacity: cap,
            })),
        }
    }

    pub fn enqueue_opportunity(&self, opp: ArbitrageOpportunity) {
        let mut g = self.inner.lock();
        if g.seen_opps.insert(opp.id) {
            if g.opps.len() >= g.max_capacity {
                g.opps.pop_front();
            }
            g.opps.push_back(opp);
        }
    }

    pub fn enqueue_execution(&self, exec: ExecutionReport) {
        let mut g = self.inner.lock();
        if g.seen_execs.insert(exec.execution_id) {
            if g.execs.len() >= g.max_capacity {
                g.execs.pop_front();
            }
            g.execs.push_back(exec);
        }
    }

    pub fn pending_batch(&self) -> (Vec<ArbitrageOpportunity>, Vec<ExecutionReport>) {
        let g = self.inner.lock();
        (
            g.opps.iter().cloned().collect(),
            g.execs.iter().cloned().collect(),
        )
    }

    pub fn len(&self) -> usize {
        let g = self.inner.lock();
        g.opps.len() + g.execs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn clear_flushed(&self) {
        let mut g = self.inner.lock();
        g.opps.clear();
        g.execs.clear();
    }
}
