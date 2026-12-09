use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::Result;
use parking_lot::RwLock;

use crate::config::SystemConfig;

/// Lock-light in-memory runtime configuration holder for stateless high-frequency `arb-worker` nodes.
/// Dynamically updated by the Control-Plane lease sync agent every 1.5s without disk I/O stalls.
#[derive(Clone)]
pub struct ConfigManager {
    current: Arc<RwLock<Arc<SystemConfig>>>,
    version: Arc<AtomicU64>,
}

impl ConfigManager {
    pub fn new(initial: SystemConfig, _persist_path: Option<std::path::PathBuf>) -> Self {
        Self::new_in_memory(initial)
    }

    pub fn new_in_memory(initial: SystemConfig) -> Self {
        Self {
            current: Arc::new(RwLock::new(Arc::new(initial))),
            version: Arc::new(AtomicU64::new(1)),
        }
    }

    pub fn from_default_in_memory() -> Self {
        Self::new_in_memory(SystemConfig::default())
    }

    pub fn get(&self) -> SystemConfig {
        (**self.current.read()).clone()
    }

    pub fn get_arc(&self) -> Arc<SystemConfig> {
        Arc::clone(&self.current.read())
    }

    pub fn version(&self) -> u64 {
        self.version.load(Ordering::Relaxed)
    }

    pub fn update_with<F>(&self, bump_version: bool, mutator: F) -> Result<u64>
    where
        F: FnOnce(&mut SystemConfig) -> Result<()>,
    {
        let mut guard = self.current.write();
        let mut cloned = (**guard).clone();
        mutator(&mut cloned)?;
        *guard = Arc::new(cloned);
        if bump_version {
            Ok(self.version.fetch_add(1, Ordering::Relaxed) + 1)
        } else {
            Ok(self.version.load(Ordering::Relaxed))
        }
    }
}
