use std::time::{Duration, Instant};

use parking_lot::RwLock;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::types::{ExchangeId, VenueLatencyProbe};

/// Real-time TCP socket RTT prober measuring actual network latency from this regional `arb-worker`
/// host to Binance, OKX, and Bybit matching gateways (with deterministic baseline fallback in isolated networks).
#[derive(Clone)]
pub struct ExchangeRttProber {
    latest: Arc<RwLock<Vec<VenueLatencyProbe>>>,
}

impl ExchangeRttProber {
    pub fn new(initial_baselines: Vec<VenueLatencyProbe>) -> Self {
        Self {
            latest: Arc::new(RwLock::new(initial_baselines)),
        }
    }

    pub fn snapshot(&self) -> Vec<VenueLatencyProbe> {
        self.latest.read().clone()
    }

    pub fn spawn_background_probe(&self, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        let state = self.clone();
        tokio::spawn(async move {
            let targets = [
                (ExchangeId::Binance, "stream.binance.com:9443"),
                (ExchangeId::Okx, "ws.okx.com:8443"),
                (ExchangeId::Bybit, "stream.bybit.com:443"),
                (ExchangeId::Astralx, "ws.astralx.com:443"),
            ];
            let mut ticker = tokio::time::interval(Duration::from_secs(20));
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = ticker.tick() => {
                        let mut updated = state.snapshot();
                        for (ex, host_port) in targets {
                            let started = Instant::now();
                            if let Ok(Ok(_stream)) = tokio::time::timeout(
                                Duration::from_millis(800),
                                TcpStream::connect(host_port),
                            ).await {
                                let measured_ms = (started.elapsed().as_millis() as u64).max(1);
                                if let Some(slot) = updated.iter_mut().find(|p| p.exchange == ex) {
                                    slot.rtt_ms = measured_ms;
                                }
                            }
                        }
                        *state.latest.write() = updated;
                    }
                }
            }
        })
    }
}
