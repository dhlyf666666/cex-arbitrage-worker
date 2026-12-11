use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{bail, Context, Result};
use chrono::Utc;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::quant::parquet_writer::{
    read_parquet_compact_samples, scan_and_prune_parquet_dir, CompactTrainingSample,
    ML_FEATURE_COUNT,
};
use crate::quant::{SymbolFeatureSnapshot, LABEL_HORIZON_15M_MS};

const ACTIVE_MODEL_FILENAME: &str = "active_gbdt_model.json";
const STATUS_STATE_FILENAME: &str = "ml_auto_train_status.json";

const DEFAULT_MIN_TRAIN_ROWS: usize = 1_200;
const DEFAULT_RETRAIN_INTERVAL_MS: i64 = 21_600_000;
const BOOTSTRAP_RETRY_INTERVAL_MS: i64 = 900_000;
const MAX_SLIDING_WINDOW_ROWS: usize = 60_000;
const DEFAULT_RETENTION_DAYS: u64 = 30;

const NUM_TREES: usize = 28;
const TREE_MAX_DEPTH: usize = 3;
const LEARNING_RATE: f32 = 0.08;
const L2_REG_LAMBDA: f64 = 12.0;
const MIN_CHILD_SAMPLES: usize = 16;
const QUANTILE_BINS: usize = 16;
const GRADIENT_CLIP_BPS: f32 = 80.0;
const MIN_SPLIT_GAIN: f64 = 1e-3;

const TRAIN_SPLIT_NUMERATOR: usize = 70;
const MIN_TRAIN_PARTITION_ROWS: usize = 120;
const MIN_OOS_ROWS: usize = 80;
const MIN_OOS_SIGNALS: usize = 6;
const MIN_OOS_AVG_NET_BPS: f32 = 0.50;
const MIN_OOS_WIN_RATE_PCT: f32 = 50.5;
const MIN_OOS_IC: f32 = 0.015;
const INCUMBENT_REPLACE_TOLERANCE_BPS: f32 = 0.50;
const CANDIDATE_THRESHOLDS_BPS: [f32; 5] = [4.0, 6.0, 8.0, 10.0, 12.0];

pub const ML_FEATURE_NAMES: [&str; ML_FEATURE_COUNT] = [
    "spread_bps",
    "obi_top1",
    "obi_top5",
    "obi_top10",
    "book_pressure_bps",
    "depth_top5_usd_log",
    "ret_15s_bps",
    "ret_1m_bps",
    "ret_5m_bps",
    "ret_15m_bps",
    "realized_vol_5m_bps",
    "zscore_5m",
    "xs_momentum_rank",
    "lead_lag_div_bps",
    "spot_perp_basis_bps",
    "funding_rate_bps",
    "cross_funding_spread_bps",
];

/// 单维特征在 GBDT 树分裂中的归一化增益贡献度。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MlFeatureImportance {
    pub feature_name: String,
    pub importance_pct: f32,
}

/// 服务端自动机器学习训练器与样本外门禁的实时可观测快照。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MlAutoTrainStatusSnapshot {
    pub auto_train_enabled: bool,
    pub training_in_progress: bool,
    pub stage: String,
    pub min_train_rows_required: usize,
    pub retrain_interval_secs: u64,
    pub active_generation: u64,
    pub active_entry_threshold_bps: f32,
    pub last_train_at_ms: Option<i64>,
    pub last_train_duration_ms: u64,
    pub last_train_rows: usize,
    pub last_oos_rows: usize,
    pub last_oos_signals: usize,
    pub last_oos_win_rate_pct: f32,
    pub last_oos_avg_net_bps: f32,
    pub last_oos_ic: f32,
    pub gate_passed: bool,
    pub gate_summary: String,
    pub top_features: Vec<MlFeatureImportance>,
}

impl Default for MlAutoTrainStatusSnapshot {
    fn default() -> Self {
        Self {
            auto_train_enabled: true,
            training_in_progress: false,
            stage: "collecting".to_string(),
            min_train_rows_required: DEFAULT_MIN_TRAIN_ROWS,
            retrain_interval_secs: (DEFAULT_RETRAIN_INTERVAL_MS / 1000) as u64,
            active_generation: 0,
            active_entry_threshold_bps: 6.0,
            last_train_at_ms: None,
            last_train_duration_ms: 0,
            last_train_rows: 0,
            last_oos_rows: 0,
            last_oos_signals: 0,
            last_oos_win_rate_pct: 0.0,
            last_oos_avg_net_bps: 0.0,
            last_oos_ic: 0.0,
            gate_passed: false,
            gate_summary: "等待列式样本积累达标后自动启动首轮训练".to_string(),
            top_features: Vec::new(),
        }
    }
}

/// 扁平化 GBDT 二叉回归树节点（`feature_idx < 0` 表示叶节点）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GbdtNode {
    pub feature_idx: i16,
    pub threshold: f32,
    pub left_child: u16,
    pub right_child: u16,
    pub leaf_value: f32,
}

/// 单棵定深直方图回归树。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlatGbdtTree {
    pub nodes: Vec<GbdtNode>,
}

impl FlatGbdtTree {
    /// 对 17 维特征向量执行零堆分配单树遍历预测。
    pub fn predict(&self, features: &[f32; ML_FEATURE_COUNT]) -> f32 {
        let mut idx = 0usize;
        while let Some(node) = self.nodes.get(idx) {
            if node.feature_idx < 0 {
                return node.leaf_value;
            }
            let f_val = features.get(node.feature_idx as usize).copied().unwrap_or(0.0);
            idx = if f_val <= node.threshold {
                node.left_child as usize
            } else {
                node.right_child as usize
            };
        }
        0.0
    }
}

/// 完成样本外赚钱门禁校验并可热加载至实时行情推理引擎的多空双森林 GBDT 模型。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuantGbdtModel {
    pub generation: u64,
    pub trained_at_ms: i64,
    pub learning_rate: f32,
    pub entry_threshold_bps: f32,
    pub base_long_bps: f32,
    pub base_short_bps: f32,
    pub long_trees: Vec<FlatGbdtTree>,
    pub short_trees: Vec<FlatGbdtTree>,
    pub oos_win_rate_pct: f32,
    pub oos_avg_net_bps: f32,
    pub oos_ic: f32,
    pub top_features: Vec<MlFeatureImportance>,
}

impl QuantGbdtModel {
    /// 预测未来 15 分钟做多方向扣除双边吃单手续费与点差后的预期净收益（bps）。
    pub fn predict_long_bps(&self, features: &[f32; ML_FEATURE_COUNT]) -> f32 {
        let mut sum = self.base_long_bps;
        for tree in &self.long_trees {
            sum += self.learning_rate * tree.predict(features);
        }
        sum
    }

    /// 预测未来 15 分钟做空方向扣除双边吃单手续费与点差后的预期净收益（bps）。
    pub fn predict_short_bps(&self, features: &[f32; ML_FEATURE_COUNT]) -> f32 {
        let mut sum = self.base_short_bps;
        for tree in &self.short_trees {
            sum += self.learning_rate * tree.predict(features);
        }
        sum
    }
}

#[derive(Clone, Copy)]
struct OosEvalMetrics {
    oos_rows: usize,
    signals: usize,
    win_rate_pct: f32,
    avg_net_bps: f32,
    ic: f32,
}

/// 从实时币种特征快照按列式存储一致顺序抽取 17 维无量纲输入向量。
pub fn extract_ml_features_from_snapshot(s: &SymbolFeatureSnapshot) -> [f32; ML_FEATURE_COUNT] {
    [
        s.spread_bps,
        s.obi_top1,
        s.obi_top5,
        s.obi_top10,
        s.book_pressure_bps,
        s.depth_top5_usd_log,
        s.ret_15s_bps,
        s.ret_1m_bps,
        s.ret_5m_bps,
        s.ret_15m_bps,
        s.realized_vol_5m_bps,
        s.zscore_5m,
        s.xs_momentum_rank,
        s.lead_lag_div_bps,
        s.spot_perp_basis_bps,
        s.funding_rate_bps,
        s.cross_funding_spread_bps,
    ]
}

/// 负责监控本地列式样本库规模、后台低内存流式训练 GBDT、执行样本外隔离门禁并热更新线上推理模型。
#[derive(Clone)]
pub struct QuantAutoTrainer {
    enabled: bool,
    storage_dir: PathBuf,
    min_train_rows: usize,
    retrain_interval_ms: i64,
    embargo_horizon_ms: i64,
    training_flag: Arc<AtomicBool>,
    active_model: Arc<RwLock<Option<Arc<QuantGbdtModel>>>>,
    status: Arc<RwLock<MlAutoTrainStatusSnapshot>>,
}

impl QuantAutoTrainer {
    /// 从环境变量与指定特征目录初始化自动训练器，并自动恢复磁盘上已通过门禁的历史有效模型。
    pub fn from_env(storage_dir: PathBuf) -> Self {
        let enabled = env::var("ARB_ML_AUTO_TRAIN_ENABLED")
            .ok()
            .map(|v| !matches!(v.trim().to_lowercase().as_str(), "0" | "false" | "off"))
            .unwrap_or(true);
        let min_rows = env::var("ARB_ML_MIN_TRAIN_ROWS")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(DEFAULT_MIN_TRAIN_ROWS);
        let interval_ms = env::var("ARB_ML_RETRAIN_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<i64>().ok())
            .map(|s| (s.max(60)) * 1_000)
            .unwrap_or(DEFAULT_RETRAIN_INTERVAL_MS);
        Self::new_with_options(
            storage_dir,
            enabled,
            min_rows,
            interval_ms,
            LABEL_HORIZON_15M_MS,
        )
    }

    /// 使用显式样本门槛、重训间隔与隔离带窗口创建自动训练器（支持集成测试注入小样本快速闭环验证）。
    pub fn new_with_options(
        storage_dir: PathBuf,
        enabled: bool,
        min_train_rows: usize,
        retrain_interval_ms: i64,
        embargo_horizon_ms: i64,
    ) -> Self {
        let loaded_model = load_persisted_model(&storage_dir).map(Arc::new);
        let mut init_status = load_persisted_status(&storage_dir).unwrap_or_default();
        init_status.auto_train_enabled = enabled;
        init_status.training_in_progress = false;
        init_status.min_train_rows_required = min_train_rows.max(40);
        init_status.retrain_interval_secs = (retrain_interval_ms.max(1_000) / 1000) as u64;
        if let Some(ref m) = loaded_model {
            init_status.stage = "active".to_string();
            init_status.active_generation = m.generation;
            init_status.active_entry_threshold_bps = m.entry_threshold_bps;
            init_status.top_features = m.top_features.clone();
        }
        Self {
            enabled,
            storage_dir,
            min_train_rows: min_train_rows.max(40),
            retrain_interval_ms: retrain_interval_ms.max(1_000),
            embargo_horizon_ms: embargo_horizon_ms.max(0),
            training_flag: Arc::new(AtomicBool::new(false)),
            active_model: Arc::new(RwLock::new(loaded_model)),
            status: Arc::new(RwLock::new(init_status)),
        }
    }

    /// 获取当前已上线生效的 GBDT 模型只读引用（无有效模型时返回 `None`）。
    pub fn active_model(&self) -> Option<Arc<QuantGbdtModel>> {
        self.active_model.read().clone()
    }

    /// 返回当前自动训练状态与样本外门禁指标快照。
    pub fn status_snapshot(&self, total_flushed_rows: u64) -> MlAutoTrainStatusSnapshot {
        let mut snap = self.status.read().clone();
        snap.training_in_progress = self.training_flag.load(Ordering::Relaxed);
        if snap.active_generation == 0 && snap.last_train_at_ms.is_none() {
            snap.stage = "collecting".to_string();
            snap.gate_summary = format!(
                "已积累 {} / {} 条对齐样本，达标后自动启动首轮训练",
                total_flushed_rows, self.min_train_rows
            );
        }
        snap
    }

    /// 在每次新一批列式样本刷盘后检查是否满足自动首训或周期滚动重训条件，满足则后台异步启动。
    pub fn maybe_schedule_background_train(&self, flushed_rows_total: u64, now_ms: i64) {
        if !self.enabled || (flushed_rows_total as usize) < self.min_train_rows {
            return;
        }
        {
            let st = self.status.read();
            let cooldown = if st.active_generation > 0 {
                self.retrain_interval_ms
            } else {
                BOOTSTRAP_RETRY_INTERVAL_MS.min(self.retrain_interval_ms)
            };
            if let Some(prev_ms) = st.last_train_at_ms {
                if now_ms.saturating_sub(prev_ms) < cooldown {
                    return;
                }
            }
        }
        if self.training_flag.swap(true, Ordering::AcqRel) {
            return;
        }
        let trainer = self.clone();
        let _ = std::thread::Builder::new()
            .name("quant-gbdt-trainer".to_string())
            .spawn(move || {
                if let Err(err) = trainer.execute_training_locked(now_ms) {
                    warn!(error = %err, "后台自动 GBDT 模型训练异常终止");
                }
                trainer.training_flag.store(false, Ordering::Release);
            });
    }

    /// 同步执行一次完整流式训练、15m 隔离带样本外盲测与门禁热替换（供手动触发或确定性单测调用）。
    pub fn run_training_sync(&self, now_ms: i64) -> Result<MlAutoTrainStatusSnapshot> {
        if self.training_flag.swap(true, Ordering::AcqRel) {
            bail!("后台已有正在执行的训练任务，请稍候");
        }
        let res = self.execute_training_locked(now_ms);
        self.training_flag.store(false, Ordering::Release);
        res
    }

    fn execute_training_locked(&self, now_ms: i64) -> Result<MlAutoTrainStatusSnapshot> {
        let started = Instant::now();
        let samples = load_sliding_window_samples(&self.storage_dir, now_ms)?;
        if samples.len() < self.min_train_rows {
            let mut st = self.status.write();
            st.last_train_at_ms = Some(now_ms);
            st.last_train_rows = samples.len();
            st.gate_passed = false;
            st.gate_summary = format!(
                "当前可读样本 {} 条，未达到最低训练门槛 {} 条",
                samples.len(),
                self.min_train_rows
            );
            let _ = persist_json_atomic(&self.storage_dir.join(STATUS_STATE_FILENAME), &*st);
            return Ok(st.clone());
        }

        let (train_slice, oos_slice) =
            split_purged_walk_forward(&samples, self.embargo_horizon_ms)?;
        let next_gen = self.status.read().active_generation + 1;
        let candidate = fit_dual_gbdt_model(train_slice, next_gen, now_ms);
        let oos_metrics = evaluate_model_on_oos(&candidate, oos_slice);
        let elapsed_ms = started.elapsed().as_millis() as u64;

        let incumbent = self.active_model.read().clone();
        let (passed, reason) = check_oos_promotion_gate(&oos_metrics, incumbent.as_deref(), oos_slice);

        let mut st = self.status.write();
        st.last_train_at_ms = Some(now_ms);
        st.last_train_duration_ms = elapsed_ms;
        st.last_train_rows = train_slice.len();
        st.last_oos_rows = oos_metrics.oos_rows;
        st.last_oos_signals = oos_metrics.signals;
        st.last_oos_win_rate_pct = oos_metrics.win_rate_pct;
        st.last_oos_avg_net_bps = oos_metrics.avg_net_bps;
        st.last_oos_ic = oos_metrics.ic;
        st.gate_passed = passed;
        st.gate_summary = reason.clone();

        if passed {
            let mut promoted = candidate;
            promoted.oos_win_rate_pct = oos_metrics.win_rate_pct;
            promoted.oos_avg_net_bps = oos_metrics.avg_net_bps;
            promoted.oos_ic = oos_metrics.ic;
            persist_json_atomic(&self.storage_dir.join(ACTIVE_MODEL_FILENAME), &promoted)?;
            st.stage = "active".to_string();
            st.active_generation = promoted.generation;
            st.active_entry_threshold_bps = promoted.entry_threshold_bps;
            st.top_features = promoted.top_features.clone();
            *self.active_model.write() = Some(Arc::new(promoted));
            info!(
                generation = st.active_generation,
                train_rows = st.last_train_rows,
                oos_rows = st.last_oos_rows,
                oos_win_rate = st.last_oos_win_rate_pct,
                oos_avg_bps = st.last_oos_avg_net_bps,
                duration_ms = elapsed_ms,
                "新 GBDT 机器学习量化模型通过样本外门禁并已完成热加载上线"
            );
        } else if st.active_generation == 0 {
            st.stage = "rejected_oos".to_string();
            st.top_features = candidate.top_features;
        }
        let _ = persist_json_atomic(&self.storage_dir.join(STATUS_STATE_FILENAME), &*st);
        Ok(st.clone())
    }
}

fn load_sliding_window_samples(base_dir: &Path, now_ms: i64) -> Result<Vec<CompactTrainingSample>> {
    let (mut files, _, _) = scan_and_prune_parquet_dir(base_dir, DEFAULT_RETENTION_DAYS, now_ms);
    files.sort_by_key(|a| std::cmp::Reverse(a.modified_at_ms));

    let mut collected = Vec::new();
    for entry in files {
        let path = base_dir.join(&entry.file_name);
        if let Ok(mut batch) = read_parquet_compact_samples(&path) {
            collected.append(&mut batch);
        }
        if collected.len() >= MAX_SLIDING_WINDOW_ROWS {
            break;
        }
    }
    collected.sort_by_key(|r| r.timestamp_ms);
    if collected.len() > MAX_SLIDING_WINDOW_ROWS {
        let drop_cnt = collected.len() - MAX_SLIDING_WINDOW_ROWS;
        collected.drain(0..drop_cnt);
    }
    Ok(collected)
}

fn split_purged_walk_forward(
    samples: &[CompactTrainingSample],
    embargo_ms: i64,
) -> Result<(&[CompactTrainingSample], &[CompactTrainingSample])> {
    let n = samples.len();
    let split_idx = (n * TRAIN_SPLIT_NUMERATOR) / 100;
    if split_idx < MIN_TRAIN_PARTITION_ROWS || n.saturating_sub(split_idx) < MIN_OOS_ROWS {
        bail!("样本切分后训练集或样本外盲测集数量不足");
    }
    let oos_start_ts = samples[split_idx].timestamp_ms;
    let purge_cutoff_ts = oos_start_ts.saturating_sub(embargo_ms);
    let mut train_end = split_idx;
    while train_end > 0 && samples[train_end - 1].timestamp_ms > purge_cutoff_ts {
        train_end -= 1;
    }
    if train_end < MIN_TRAIN_PARTITION_ROWS / 2 {
        train_end = split_idx;
    }
    Ok((&samples[..train_end], &samples[split_idx..]))
}

fn fit_dual_gbdt_model(
    train: &[CompactTrainingSample],
    generation: u64,
    now_ms: i64,
) -> QuantGbdtModel {
    let thresholds = compute_feature_quantile_thresholds(train);
    let long_targets: Vec<f32> = train.iter().map(|r| r.net_long_15m_bps).collect();
    let short_targets: Vec<f32> = train.iter().map(|r| r.net_short_15m_bps).collect();

    let mut feature_gains = [0.0f64; ML_FEATURE_COUNT];
    let (base_long, long_trees) =
        fit_directional_forest(train, &long_targets, &thresholds, &mut feature_gains);
    let (base_short, short_trees) =
        fit_directional_forest(train, &short_targets, &thresholds, &mut feature_gains);

    let mut model = QuantGbdtModel {
        generation,
        trained_at_ms: now_ms,
        learning_rate: LEARNING_RATE,
        entry_threshold_bps: 6.0,
        base_long_bps: base_long,
        base_short_bps: base_short,
        long_trees,
        short_trees,
        oos_win_rate_pct: 0.0,
        oos_avg_net_bps: 0.0,
        oos_ic: 0.0,
        top_features: summarize_top_features(&feature_gains),
    };
    let tail_start = (train.len() * 70) / 100;
    model.entry_threshold_bps = calibrate_entry_threshold(&model, &train[tail_start..]);
    model
}

fn compute_feature_quantile_thresholds(
    train: &[CompactTrainingSample],
) -> [[f32; QUANTILE_BINS]; ML_FEATURE_COUNT] {
    let mut grid = [[0.0f32; QUANTILE_BINS]; ML_FEATURE_COUNT];
    let step = (train.len() / 2_048).max(1);
    for (f_idx, bins) in grid.iter_mut().enumerate() {
        let mut vals: Vec<f32> = train
            .iter()
            .step_by(step)
            .map(|r| r.features[f_idx])
            .collect();
        vals.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        if vals.is_empty() {
            continue;
        }
        for (b_i, slot) in bins.iter_mut().enumerate() {
            let q_pos = ((b_i + 1) * vals.len()) / (QUANTILE_BINS + 1);
            *slot = vals[q_pos.min(vals.len() - 1)];
        }
    }
    grid
}

fn fit_directional_forest(
    train: &[CompactTrainingSample],
    targets: &[f32],
    thresholds: &[[f32; QUANTILE_BINS]; ML_FEATURE_COUNT],
    feature_gains: &mut [f64; ML_FEATURE_COUNT],
) -> (f32, Vec<FlatGbdtTree>) {
    let n = train.len().max(1) as f64;
    let base = (targets.iter().map(|&v| v as f64).sum::<f64>() / n) as f32;
    let mut preds = vec![base; train.len()];
    let mut residuals = vec![0.0f32; train.len()];
    let all_indices: Vec<usize> = (0..train.len()).collect();
    let mut trees = Vec::with_capacity(NUM_TREES);

    for _ in 0..NUM_TREES {
        for i in 0..train.len() {
            residuals[i] = (targets[i] - preds[i]).clamp(-GRADIENT_CLIP_BPS, GRADIENT_CLIP_BPS);
        }
        let mut nodes = Vec::with_capacity(15);
        build_tree_recursive(
            train,
            &residuals,
            &all_indices,
            thresholds,
            0,
            &mut nodes,
            feature_gains,
        );
        let tree = FlatGbdtTree { nodes };
        for (i, sample) in train.iter().enumerate() {
            preds[i] += LEARNING_RATE * tree.predict(&sample.features);
        }
        trees.push(tree);
    }
    (base, trees)
}

fn build_tree_recursive(
    train: &[CompactTrainingSample],
    residuals: &[f32],
    indices: &[usize],
    thresholds: &[[f32; QUANTILE_BINS]; ML_FEATURE_COUNT],
    depth: usize,
    nodes: &mut Vec<GbdtNode>,
    feature_gains: &mut [f64; ML_FEATURE_COUNT],
) -> u16 {
    let sum_g: f64 = indices.iter().map(|&i| residuals[i] as f64).sum();
    let n_total = indices.len();
    let leaf_val = (sum_g / ((n_total as f64) + L2_REG_LAMBDA)) as f32;
    let cur_idx = nodes.len() as u16;
    nodes.push(GbdtNode {
        feature_idx: -1,
        threshold: 0.0,
        left_child: 0,
        right_child: 0,
        leaf_value: leaf_val,
    });

    if depth >= TREE_MAX_DEPTH || n_total < MIN_CHILD_SAMPLES * 2 {
        return cur_idx;
    }
    let Some((best_feat, best_thr, best_gain)) =
        find_best_histogram_split(train, residuals, indices, thresholds, sum_g)
    else {
        return cur_idx;
    };

    let (left_idx, right_idx): (Vec<usize>, Vec<usize>) = indices
        .iter()
        .copied()
        .partition(|&i| train[i].features[best_feat] <= best_thr);
    if left_idx.len() < MIN_CHILD_SAMPLES || right_idx.len() < MIN_CHILD_SAMPLES {
        return cur_idx;
    }

    feature_gains[best_feat] += best_gain;
    let left_child = build_tree_recursive(
        train,
        residuals,
        &left_idx,
        thresholds,
        depth + 1,
        nodes,
        feature_gains,
    );
    let right_child = build_tree_recursive(
        train,
        residuals,
        &right_idx,
        thresholds,
        depth + 1,
        nodes,
        feature_gains,
    );
    nodes[cur_idx as usize] = GbdtNode {
        feature_idx: best_feat as i16,
        threshold: best_thr,
        left_child,
        right_child,
        leaf_value: leaf_val,
    };
    cur_idx
}

fn find_best_histogram_split(
    train: &[CompactTrainingSample],
    residuals: &[f32],
    indices: &[usize],
    thresholds: &[[f32; QUANTILE_BINS]; ML_FEATURE_COUNT],
    parent_sum_g: f64,
) -> Option<(usize, f32, f64)> {
    let n_total = indices.len();
    let parent_score = (parent_sum_g * parent_sum_g) / ((n_total as f64) + L2_REG_LAMBDA);
    let mut best: Option<(usize, f32, f64)> = None;

    for (f_idx, bins) in thresholds.iter().enumerate() {
        let mut bucket_g = [0.0f64; QUANTILE_BINS + 1];
        let mut bucket_n = [0usize; QUANTILE_BINS + 1];
        for &row_i in indices {
            let x = train[row_i].features[f_idx];
            let mut b = QUANTILE_BINS;
            for (k, &thr) in bins.iter().enumerate() {
                if x <= thr {
                    b = k;
                    break;
                }
            }
            bucket_g[b] += residuals[row_i] as f64;
            bucket_n[b] += 1;
        }

        let mut left_g = 0.0f64;
        let mut left_n = 0usize;
        for k in 0..QUANTILE_BINS {
            left_g += bucket_g[k];
            left_n += bucket_n[k];
            let right_n = n_total.saturating_sub(left_n);
            if left_n < MIN_CHILD_SAMPLES || right_n < MIN_CHILD_SAMPLES {
                continue;
            }
            let right_g = parent_sum_g - left_g;
            let gain = (left_g * left_g) / ((left_n as f64) + L2_REG_LAMBDA)
                + (right_g * right_g) / ((right_n as f64) + L2_REG_LAMBDA)
                - parent_score;
            if gain > MIN_SPLIT_GAIN && best.is_none_or(|(_, _, bg)| gain > bg) {
                best = Some((f_idx, bins[k], gain));
            }
        }
    }
    best
}

fn calibrate_entry_threshold(model: &QuantGbdtModel, val_tail: &[CompactTrainingSample]) -> f32 {
    let mut best_thr = 6.0f32;
    let mut best_obj = f64::NEG_INFINITY;
    for thr in CANDIDATE_THRESHOLDS_BPS {
        let mut cnt = 0usize;
        let mut sum_bps = 0.0f64;
        for r in val_tail {
            let pl = model.predict_long_bps(&r.features);
            let ps = model.predict_short_bps(&r.features);
            if pl >= thr && pl >= ps {
                cnt += 1;
                sum_bps += r.net_long_15m_bps as f64;
            } else if ps >= thr && ps > pl {
                cnt += 1;
                sum_bps += r.net_short_15m_bps as f64;
            }
        }
        if cnt >= MIN_OOS_SIGNALS {
            let avg = sum_bps / (cnt as f64);
            let obj = avg * ((cnt as f64).sqrt());
            if obj > best_obj {
                best_obj = obj;
                best_thr = thr;
            }
        }
    }
    best_thr
}

fn evaluate_model_on_oos(model: &QuantGbdtModel, oos: &[CompactTrainingSample]) -> OosEvalMetrics {
    let thr = model.entry_threshold_bps;
    let mut signals = 0usize;
    let mut wins = 0usize;
    let mut sum_net = 0.0f64;
    let mut pred_dir = Vec::with_capacity(oos.len());
    let mut real_dir = Vec::with_capacity(oos.len());

    for r in oos {
        let pl = model.predict_long_bps(&r.features);
        let ps = model.predict_short_bps(&r.features);
        pred_dir.push((pl - ps) as f64);
        real_dir.push((r.net_long_15m_bps - r.net_short_15m_bps) as f64);

        let realized = if pl >= thr && pl >= ps {
            Some(r.net_long_15m_bps)
        } else if ps >= thr && ps > pl {
            Some(r.net_short_15m_bps)
        } else {
            None
        };
        if let Some(net_bps) = realized {
            signals += 1;
            if net_bps > 0.0 {
                wins += 1;
            }
            sum_net += net_bps as f64;
        }
    }
    let win_rate_pct = if signals > 0 {
        ((wins as f32) / (signals as f32)) * 100.0
    } else {
        0.0
    };
    let avg_net_bps = if signals > 0 {
        (sum_net / (signals as f64)) as f32
    } else {
        0.0
    };
    OosEvalMetrics {
        oos_rows: oos.len(),
        signals,
        win_rate_pct,
        avg_net_bps,
        ic: compute_pearson_ic(&pred_dir, &real_dir),
    }
}

fn check_oos_promotion_gate(
    m: &OosEvalMetrics,
    incumbent: Option<&QuantGbdtModel>,
    oos: &[CompactTrainingSample],
) -> (bool, String) {
    if m.signals < MIN_OOS_SIGNALS {
        return (
            false,
            format!(
                "样本外触发信号仅 {} 笔 (< {} 笔门槛)，暂不上线",
                m.signals, MIN_OOS_SIGNALS
            ),
        );
    }
    if m.avg_net_bps < MIN_OOS_AVG_NET_BPS {
        return (
            false,
            format!(
                "样本外扣费均利 {:+.2} bps (< +{:.2} bps 门禁)，已自动拦截防亏损",
                m.avg_net_bps, MIN_OOS_AVG_NET_BPS
            ),
        );
    }
    if m.win_rate_pct < MIN_OOS_WIN_RATE_PCT || m.ic < MIN_OOS_IC {
        return (
            false,
            format!(
                "样本外胜率 {:.1}% 或 IC {:.3} 未达标，已自动拦截",
                m.win_rate_pct, m.ic
            ),
        );
    }
    if let Some(old) = incumbent {
        let old_m = evaluate_model_on_oos(old, oos);
        if old_m.signals >= MIN_OOS_SIGNALS
            && m.avg_net_bps + INCUMBENT_REPLACE_TOLERANCE_BPS < old_m.avg_net_bps
        {
            return (
                false,
                format!(
                    "新模型样本外 {:+.2} bps 低于线上 v{} ({:+.2} bps)，保留现役模型",
                    m.avg_net_bps, old.generation, old_m.avg_net_bps
                ),
            );
        }
    }
    (
        true,
        format!(
            "通过样本外盲测门禁：{} 笔信号 · 扣费胜率 {:.1}% · 笔均 {:+.2} bps · IC {:.3}",
            m.signals, m.win_rate_pct, m.avg_net_bps, m.ic
        ),
    )
}

fn compute_pearson_ic(xs: &[f64], ys: &[f64]) -> f32 {
    let n = xs.len().min(ys.len());
    if n < 4 {
        return 0.0;
    }
    let nf = n as f64;
    let mx = xs.iter().sum::<f64>() / nf;
    let my = ys.iter().sum::<f64>() / nf;
    let mut cov = 0.0f64;
    let mut vx = 0.0f64;
    let mut vy = 0.0f64;
    for i in 0..n {
        let dx = xs[i] - mx;
        let dy = ys[i] - my;
        cov += dx * dy;
        vx += dx * dx;
        vy += dy * dy;
    }
    let denom = (vx * vy).sqrt();
    if denom <= 1e-12 {
        0.0
    } else {
        (cov / denom).clamp(-1.0, 1.0) as f32
    }
}

fn summarize_top_features(gains: &[f64; ML_FEATURE_COUNT]) -> Vec<MlFeatureImportance> {
    let total: f64 = gains.iter().sum();
    if total <= 1e-9 {
        return Vec::new();
    }
    let mut pairs: Vec<(usize, f32)> = gains
        .iter()
        .enumerate()
        .filter(|(_, &g)| g > 0.0)
        .map(|(i, &g)| (i, ((g / total) * 100.0) as f32))
        .collect();
    pairs.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    pairs
        .into_iter()
        .take(5)
        .map(|(i, pct)| MlFeatureImportance {
            feature_name: ML_FEATURE_NAMES[i].to_string(),
            importance_pct: (pct * 10.0).round() / 10.0,
        })
        .collect()
}

fn persist_json_atomic<T: Serialize>(target: &Path, val: &T) -> Result<()> {
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = target.with_extension(format!("tmp.{}", Utc::now().timestamp_millis()));
    let payload = serde_json::to_vec_pretty(val)?;
    fs::write(&tmp, payload)?;
    fs::rename(&tmp, target).with_context(|| format!("atomic rename {}", target.display()))?;
    Ok(())
}

fn load_persisted_model(base_dir: &Path) -> Option<QuantGbdtModel> {
    let bytes = fs::read(base_dir.join(ACTIVE_MODEL_FILENAME)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn load_persisted_status(base_dir: &Path) -> Option<MlAutoTrainStatusSnapshot> {
    let bytes = fs::read(base_dir.join(STATUS_STATE_FILENAME)).ok()?;
    serde_json::from_slice(&bytes).ok()
}
