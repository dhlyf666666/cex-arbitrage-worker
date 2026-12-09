use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;

/// Monotonic Split-Brain Fencing Lease Guard (`lease_epoch` + TTL Safe-Hold).
/// Ensures that if a worker node suffers a network partition from `arb-admin-api`, it autonomously
/// halts new arbitrage entries before a surviving peer worker takes over the migrated strategies.
#[derive(Clone)]
pub struct LeaseFencer {
    active_epoch: Arc<AtomicU64>,
    expires_at_ms: Arc<AtomicI64>,
    fenced_safe_hold: Arc<AtomicBool>,
}

impl Default for LeaseFencer {
    fn default() -> Self {
        Self::new()
    }
}

impl LeaseFencer {
    pub fn new() -> Self {
        Self {
            active_epoch: Arc::new(AtomicU64::new(0)),
            expires_at_ms: Arc::new(AtomicI64::new(0)),
            // Start safely fenced until first Control-Plane lease acquisition!
            fenced_safe_hold: Arc::new(AtomicBool::new(true)),
        }
    }

    pub fn acquire_or_renew(&self, epoch: u64, expires_at_ms: i64) {
        self.active_epoch.store(epoch, Ordering::SeqCst);
        self.expires_at_ms.store(expires_at_ms, Ordering::SeqCst);
        self.fenced_safe_hold.store(false, Ordering::SeqCst);
    }

    pub fn fence_immediately(&self) {
        self.fenced_safe_hold.store(true, Ordering::SeqCst);
    }

    pub fn current_epoch(&self) -> u64 {
        self.active_epoch.load(Ordering::SeqCst)
    }

    pub fn expires_at_ms(&self) -> i64 {
        self.expires_at_ms.load(Ordering::SeqCst)
    }

    /// Evaluates whether this node holds an unexpired, unfenced execution lease at `now_ms`.
    pub fn is_lease_valid(&self, now_ms: i64) -> bool {
        if self.fenced_safe_hold.load(Ordering::SeqCst) {
            return false;
        }
        let exp = self.expires_at_ms.load(Ordering::SeqCst);
        if exp <= 0 || now_ms > exp {
            self.fenced_safe_hold.store(true, Ordering::SeqCst);
            return false;
        }
        true
    }
}
