use std::collections::{HashMap, VecDeque};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Result};
use chrono::{TimeZone, Utc};
use parking_lot::Mutex;
use tracing::warn;

use crate::quant::ml_trainer::{MlAutoTrainStatusSnapshot, QuantAutoTrainer, QuantGbdtModel};
use crate::quant::parquet_writer::{
    append_rows_to_daily_parquet, scan_and_prune_parquet_dir, ActiveParquetDayCursor,
    LabeledFeatureRow, ParquetFileEntry, FEATURE_COLUMNS,
};
use crate::quant::{
    FeatureStoreStatusSnapshot, QuantPaperStrategyStat, SymbolFeatureSnapshot,
    FEATURE_SAMPLE_INTERVAL_MS, LABEL_HORIZON_15M_MS,
};

const DEFAULT_STORAGE_DIR: &str = "./data/feature_store";
const DEFAULT_RETENTION_DAYS: u64 = 30;
const DEFAULT_FLUSH_BATCH_ROWS: usize = 128;
const MAX_FLUSH_IDLE_MS: i64 = 300_000;
const MAX_PENDING_OBSERVATIONS: usize = 8_192;
const EXPIRED_GRACE_MS: i64 = 180_000;

struct PendingObservation {
    snap: SymbolFeatureSnapshot,
    fwd_ret_1m: Option<f32>,
    fwd_ret_5m: Option<f32>,
}

struct CollectorInner {
    pending: VecDeque<PendingObservation>,
    ready_rows: Vec<LabeledFeatureRow>,
    day_cursor: ActiveParquetDayCursor,
    files: Vec<ParquetFileEntry>,
    total_disk_bytes: u64,
    flushed_rows_total: u64,
    last_flush_at_ms: Option<i64>,
    last_flush_attempt_ms: i64,
}

/// 采样多币种实时微观特征并在内存中对齐远期真实扣费净收益标签后，按日批量刷写本地 Snappy 压缩列式 Parquet 样本库。
#[derive(Clone)]
pub struct QuantFeatureCollector {
    enabled: bool,
    storage_dir: PathBuf,
    retention_days: u64,
    flush_batch_rows: usize,
    horizon_1m_ms: i64,
    horizon_5m_ms: i64,
    horizon_15m_ms: i64,
    session_tag: u64,
    auto_trainer: QuantAutoTrainer,
    inner: Arc<Mutex<CollectorInner>>,
}

impl Default for QuantFeatureCollector {
    fn default() -> Self {
        Self::from_env()
    }
}

impl QuantFeatureCollector {
    /// 从环境变量（`ARB_FEATURE_STORE_DIR` / `ARB_FEATURE_RETENTION_DAYS`）初始化列式特征样本收集器。
    pub fn from_env() -> Self {
        let dir = env::var("ARB_FEATURE_STORE_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_STORAGE_DIR.to_string());
        let retention = env::var("ARB_FEATURE_RETENTION_DAYS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_RETENTION_DAYS);
        let enabled = env::var("ARB_FEATURE_STORE_ENABLED")
            .ok()
            .map(|v| !matches!(v.trim().to_lowercase().as_str(), "0" | "false" | "off"))
            .unwrap_or(true);
        Self::new_with_options(
            PathBuf::from(dir),
            enabled,
            retention,
            DEFAULT_FLUSH_BATCH_ROWS,
            LABEL_HORIZON_15M_MS,
        )
    }

    /// 使用指定目录、批量刷盘阈值与远期标签窗口初始化收集器（支持单测注入短时间尺度确定性验证）。
    pub fn new_with_options(
        storage_dir: PathBuf,
        enabled: bool,
        retention_days: u64,
        flush_batch_rows: usize,
        horizon_15m_ms: i64,
    ) -> Self {
        let now_ms = Utc::now().timestamp_millis();
        let resolved_dir = if enabled {
            let _ = fs::create_dir_all(&storage_dir);
            fs::canonicalize(&storage_dir).unwrap_or(storage_dir)
        } else {
            storage_dir
        };
        let (files, total_disk_bytes, existing_rows) = if enabled {
            scan_and_prune_parquet_dir(&resolved_dir, retention_days, now_ms)
        } else {
            (Vec::new(), 0, 0)
        };
        let h15 = horizon_15m_ms.max(300);
        let h5 = (h15 / 3).max(100);
        let h1 = (h15 / 15).max(50);
        let auto_trainer = QuantAutoTrainer::from_env(resolved_dir.clone());

        Self {
            enabled,
            storage_dir: resolved_dir,
            retention_days: retention_days.max(3),
            flush_batch_rows: flush_batch_rows.max(1),
            horizon_1m_ms: h1,
            horizon_5m_ms: h5,
            horizon_15m_ms: h15,
            session_tag: (now_ms.max(0) as u64) / 1000,
            auto_trainer,
            inner: Arc::new(Mutex::new(CollectorInner {
                pending: VecDeque::with_capacity(2048),
                ready_rows: Vec::with_capacity(flush_batch_rows.max(32)),
                day_cursor: ActiveParquetDayCursor::default(),
                files,
                total_disk_bytes,
                flushed_rows_total: existing_rows,
                last_flush_at_ms: None,
                last_flush_attempt_ms: now_ms,
            })),
        }
    }

    /// 替换为自定义门禁阈值的自动训练器（用于集成测试注入短窗口参数）。
    pub fn with_auto_trainer(mut self, trainer: QuantAutoTrainer) -> Self {
        self.auto_trainer = trainer;
        self
    }

    /// 返回关联的自动机器学习训练器句柄。
    pub fn auto_trainer(&self) -> &QuantAutoTrainer {
        &self.auto_trainer
    }

    /// 获取当前已通过样本外门禁并热加载生效的 GBDT 模型。
    pub fn active_ml_model(&self) -> Option<Arc<QuantGbdtModel>> {
        self.auto_trainer.active_model()
    }

    /// 强制刷写待落盘样本并立即执行一轮同步 GBDT 训练与样本外门禁校验。
    pub fn trigger_manual_retrain(&self, now_ms: i64) -> Result<MlAutoTrainStatusSnapshot> {
        let _ = self.force_flush(now_ms);
        self.auto_trainer.run_training_sync(now_ms)
    }

    /// 接收新一轮全币池特征快照：结算已到期的 `1m / 5m / 15m` 远期标签，将新快照入队并在满批时刷写 Parquet。
    pub fn ingest_snapshots(&self, snapshots: &[SymbolFeatureSnapshot], now_ms: i64) {
        if !self.enabled || snapshots.is_empty() {
            return;
        }
        let latest_map: HashMap<&str, &SymbolFeatureSnapshot> =
            snapshots.iter().map(|s| (s.symbol.as_str(), s)).collect();

        let batch_to_write = {
            let mut g = self.inner.lock();
            self.settle_pending_labels(&mut g, &latest_map, now_ms);
            for snap in snapshots {
                if g.pending.len() >= MAX_PENDING_OBSERVATIONS {
                    g.pending.pop_front();
                }
                g.pending.push_back(PendingObservation {
                    snap: snap.clone(),
                    fwd_ret_1m: None,
                    fwd_ret_5m: None,
                });
            }
            let idle_due = !g.ready_rows.is_empty()
                && now_ms.saturating_sub(g.last_flush_attempt_ms) >= MAX_FLUSH_IDLE_MS;
            if g.ready_rows.len() >= self.flush_batch_rows || idle_due {
                g.last_flush_attempt_ms = now_ms;
                Some(std::mem::take(&mut g.ready_rows))
            } else {
                None
            }
        };

        if let Some(rows) = batch_to_write {
            match self.write_parquet_batch(&rows, now_ms) {
                Ok(flushed_total) => {
                    self.auto_trainer
                        .maybe_schedule_background_train(flushed_total, now_ms);
                }
                Err(err) => {
                    warn!(error = %err, rows = rows.len(), "刷写列式 Parquet 量化特征样本失败");
                }
            }
        }
    }

    /// 立即将内存中所有已完成远期收益对齐的样本强制刷入当日 `.parquet` 文件。
    pub fn force_flush(&self, now_ms: i64) -> Result<usize> {
        let rows = {
            let mut g = self.inner.lock();
            if g.ready_rows.is_empty() {
                return Ok(0);
            }
            g.last_flush_attempt_ms = now_ms;
            std::mem::take(&mut g.ready_rows)
        };
        let count = rows.len();
        let flushed_total = self.write_parquet_batch(&rows, now_ms)?;
        self.auto_trainer
            .maybe_schedule_background_train(flushed_total, now_ms);
        Ok(count)
    }

    /// 生成供管理后台与观测终端展示的列式特征库统计与量化策略验真快照。
    pub fn status_snapshot(
        &self,
        active_symbols_tracked: usize,
        quant_paper_stats: Vec<QuantPaperStrategyStat>,
    ) -> FeatureStoreStatusSnapshot {
        let g = self.inner.lock();
        let latest_file_name = g.files.first().map(|f| f.file_name.clone());
        let ml_auto_train = self.auto_trainer.status_snapshot(g.flushed_rows_total);
        FeatureStoreStatusSnapshot {
            enabled: self.enabled,
            storage_dir: self.storage_dir.to_string_lossy().to_string(),
            sample_interval_secs: (FEATURE_SAMPLE_INTERVAL_MS / 1000) as u64,
            label_horizon_secs: (self.horizon_15m_ms / 1000).max(1) as u64,
            feature_columns_count: FEATURE_COLUMNS.len(),
            active_symbols_tracked,
            pending_alignment_rows: g.pending.len() + g.ready_rows.len(),
            matured_rows_flushed_total: g.flushed_rows_total,
            parquet_files_count: g.files.len(),
            total_disk_bytes: g.total_disk_bytes,
            latest_file_name,
            last_flush_at_ms: g.last_flush_at_ms,
            files: g.files.clone(),
            quant_paper_stats,
            ml_auto_train,
        }
    }

    /// 安全读取指定 `features_*.parquet` 文件字节（严格拦截路径穿越字符），供后台一键下载离线训练。
    pub fn read_parquet_file_bytes(&self, file_name: &str) -> Result<Vec<u8>> {
        if !is_safe_parquet_filename(file_name) {
            bail!("非法 Parquet 文件名");
        }
        let full_path = self.storage_dir.join(file_name);
        if !full_path.is_file() {
            bail!("指定的 Parquet 特征文件不存在");
        }
        Ok(fs::read(full_path)?)
    }

    /// 返回特征存储根目录路径。
    pub fn storage_dir(&self) -> &Path {
        &self.storage_dir
    }

    fn settle_pending_labels(
        &self,
        g: &mut CollectorInner,
        latest_map: &HashMap<&str, &SymbolFeatureSnapshot>,
        now_ms: i64,
    ) {
        let mut remaining = VecDeque::with_capacity(g.pending.len());
        while let Some(mut obs) = g.pending.pop_front() {
            let elapsed = now_ms.saturating_sub(obs.snap.timestamp_ms);
            if let Some(cur) = latest_map.get(obs.snap.symbol.as_str()) {
                let t0_mid = obs.snap.mid_price_usd.max(1e-9);
                let cur_ret = ((cur.mid_price_usd - t0_mid) / t0_mid) * 10_000.0;
                if obs.fwd_ret_1m.is_none() && elapsed >= self.horizon_1m_ms {
                    obs.fwd_ret_1m = Some(cur_ret);
                }
                if obs.fwd_ret_5m.is_none() && elapsed >= self.horizon_5m_ms {
                    obs.fwd_ret_5m = Some(cur_ret);
                }
                if elapsed >= self.horizon_15m_ms {
                    g.ready_rows.push(build_labeled_row(&obs, cur, cur_ret));
                    continue;
                }
            } else if elapsed > self.horizon_15m_ms + EXPIRED_GRACE_MS {
                continue;
            }
            remaining.push_back(obs);
        }
        g.pending = remaining;
    }

    fn write_parquet_batch(&self, rows: &[LabeledFeatureRow], now_ms: i64) -> Result<u64> {
        let day_key = Utc
            .timestamp_millis_opt(now_ms)
            .single()
            .unwrap_or_else(Utc::now)
            .format("%Y-%m-%d")
            .to_string();
        let mut g = self.inner.lock();
        let _ = append_rows_to_daily_parquet(
            &self.storage_dir,
            &day_key,
            self.session_tag,
            &mut g.day_cursor,
            rows,
        )?;
        let (files, total_bytes, total_rows) =
            scan_and_prune_parquet_dir(&self.storage_dir, self.retention_days, now_ms);
        g.files = files;
        g.total_disk_bytes = total_bytes;
        g.flushed_rows_total = total_rows;
        g.last_flush_at_ms = Some(now_ms);
        Ok(total_rows)
    }
}

/// 校验请求下载的 Parquet 文件名是否为单段合法 `features_*.parquet` 名称。
pub fn is_safe_parquet_filename(name: &str) -> bool {
    let trimmed = name.trim();
    trimmed.starts_with("features_")
        && trimmed.ends_with(".parquet")
        && !trimmed.contains('/')
        && !trimmed.contains('\\')
        && !trimmed.contains("..")
        && trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

fn build_labeled_row(
    obs: &PendingObservation,
    cur: &SymbolFeatureSnapshot,
    fwd_ret_15m_bps: f32,
) -> LabeledFeatureRow {
    let s = &obs.snap;
    let round_trip_fee_bps = 2.0 * s.perp_taker_fee_bps;
    let raw_long_bps = if s.best_ask > 0.0 {
        (((cur.best_bid - s.best_ask) / s.best_ask) * 10_000.0) as f32
    } else {
        fwd_ret_15m_bps
    };
    let raw_short_bps = if s.best_bid > 0.0 {
        (((s.best_bid - cur.best_ask) / s.best_bid) * 10_000.0) as f32
    } else {
        -fwd_ret_15m_bps
    };

    LabeledFeatureRow {
        timestamp_ms: s.timestamp_ms,
        symbol: s.symbol.clone(),
        primary_exchange: s.primary_exchange.as_str().to_string(),
        mid_price_usd: s.mid_price_usd,
        spread_bps: s.spread_bps,
        obi_top1: s.obi_top1,
        obi_top5: s.obi_top5,
        obi_top10: s.obi_top10,
        book_pressure_bps: s.book_pressure_bps,
        depth_top5_usd_log: s.depth_top5_usd_log,
        ret_15s_bps: s.ret_15s_bps,
        ret_1m_bps: s.ret_1m_bps,
        ret_5m_bps: s.ret_5m_bps,
        ret_15m_bps: s.ret_15m_bps,
        realized_vol_5m_bps: s.realized_vol_5m_bps,
        zscore_5m: s.zscore_5m,
        xs_momentum_rank: s.xs_momentum_rank,
        lead_lag_div_bps: s.lead_lag_div_bps,
        spot_perp_basis_bps: s.spot_perp_basis_bps,
        funding_rate_bps: s.funding_rate_bps,
        cross_funding_spread_bps: s.cross_funding_spread_bps,
        fwd_ret_1m_bps: obs.fwd_ret_1m.unwrap_or(fwd_ret_15m_bps * 0.2),
        fwd_ret_5m_bps: obs.fwd_ret_5m.unwrap_or(fwd_ret_15m_bps * 0.5),
        fwd_ret_15m_bps,
        net_long_15m_bps: raw_long_bps - round_trip_fee_bps,
        net_short_15m_bps: raw_short_bps - round_trip_fee_bps,
    }
}
