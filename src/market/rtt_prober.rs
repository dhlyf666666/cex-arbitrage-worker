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
                (ExchangeId::Binance, "data-stream.binance.vision:443"),
                (ExchangeId::Okx, "ws.okx.com:8443"),
                (ExchangeId::Bybit, "stream.bybit.com:443"),
                (ExchangeId::Astralx, "ws.astralx.com:443"),
                (ExchangeId::Hotcoin, "wss.hotcoinfin.com:443"),
            ];
            let mut ticker = tokio::time::interval(Duration::from_secs(20));
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = ticker.tick() => {
                        let mut measured_list = Vec::with_capacity(targets.len());
                        for (ex, host_port) in targets {
                            let started = Instant::now();
                            match tokio::time::timeout(
                                Duration::from_millis(900),
                                TcpStream::connect(host_port),
                            ).await {
                                Ok(Ok(_stream)) => {
                                    let measured_ms = (started.elapsed().as_millis() as u64).max(1);
                                    measured_list.push(VenueLatencyProbe {
                                        exchange: ex,
                                        rtt_ms: measured_ms,
                                    });
                                }
                                _ => {
                                    tracing::warn!(
                                        exchange = %ex,
                                        endpoint = host_port,
                                        "执行节点到交易所网关 TCP 探测超时或失败"
                                    );
                                }
                            }
                        }
                        if !measured_list.is_empty() {
                            *state.latest.write() = measured_list;
                        }
                    }
                }
            }
        })
    }
}
