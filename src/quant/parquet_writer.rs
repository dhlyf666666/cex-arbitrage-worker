use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

const PARQUET_MAGIC: &[u8; 4] = b"PAR1";
const CREATED_BY: &str = "ArbitrageOS Quant Feature Store v4.0";

const CT_STOP: u8 = 0x00;
const CT_I32: u8 = 0x05;
const CT_I64: u8 = 0x06;
const CT_BINARY: u8 = 0x08;
const CT_LIST: u8 = 0x09;
const CT_STRUCT: u8 = 0x0C;

const PQ_TYPE_INT64: i32 = 2;
const PQ_TYPE_FLOAT: i32 = 4;
const PQ_TYPE_BYTE_ARRAY: i32 = 6;
const PQ_REP_REQUIRED: i32 = 0;
const PQ_CONV_UTF8: i32 = 0;
const PQ_ENC_PLAIN: i32 = 0;
const PQ_ENC_RLE: i32 = 3;
const PQ_CODEC_SNAPPY: i32 = 1;
const PQ_PAGE_DATA_PAGE: i32 = 0;

/// 单条完成远期真实扣费收益标签对齐的 26 列标准化机器学习样本。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LabeledFeatureRow {
    pub timestamp_ms: i64,
    pub symbol: String,
    pub primary_exchange: String,
    pub mid_price_usd: f32,
    pub spread_bps: f32,
    pub obi_top1: f32,
    pub obi_top5: f32,
    pub obi_top10: f32,
    pub book_pressure_bps: f32,
    pub depth_top5_usd_log: f32,
    pub ret_15s_bps: f32,
    pub ret_1m_bps: f32,
    pub ret_5m_bps: f32,
    pub ret_15m_bps: f32,
    pub realized_vol_5m_bps: f32,
    pub zscore_5m: f32,
    pub xs_momentum_rank: f32,
    pub lead_lag_div_bps: f32,
    pub spot_perp_basis_bps: f32,
    pub funding_rate_bps: f32,
    pub cross_funding_spread_bps: f32,
    pub fwd_ret_1m_bps: f32,
    pub fwd_ret_5m_bps: f32,
    pub fwd_ret_15m_bps: f32,
    pub net_long_15m_bps: f32,
    pub net_short_15m_bps: f32,
}

/// 单个本地列式 Parquet 样本文件的元数据摘要。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParquetFileEntry {
    pub file_name: String,
    pub size_bytes: u64,
    pub rows_count: u64,
    pub modified_at_ms: i64,
}

#[derive(Debug, Clone, Copy)]
pub enum ColKind {
    Int64,
    Utf8,
    Float32,
}

pub const FEATURE_COLUMNS: [(&str, ColKind); 26] = [
    ("timestamp_ms", ColKind::Int64),
    ("symbol", ColKind::Utf8),
    ("primary_exchange", ColKind::Utf8),
    ("mid_price_usd", ColKind::Float32),
    ("spread_bps", ColKind::Float32),
    ("obi_top1", ColKind::Float32),
    ("obi_top5", ColKind::Float32),
    ("obi_top10", ColKind::Float32),
    ("book_pressure_bps", ColKind::Float32),
    ("depth_top5_usd_log", ColKind::Float32),
    ("ret_15s_bps", ColKind::Float32),
    ("ret_1m_bps", ColKind::Float32),
    ("ret_5m_bps", ColKind::Float32),
    ("ret_15m_bps", ColKind::Float32),
    ("realized_vol_5m_bps", ColKind::Float32),
    ("zscore_5m", ColKind::Float32),
    ("xs_momentum_rank", ColKind::Float32),
    ("lead_lag_div_bps", ColKind::Float32),
    ("spot_perp_basis_bps", ColKind::Float32),
    ("funding_rate_bps", ColKind::Float32),
    ("cross_funding_spread_bps", ColKind::Float32),
    ("fwd_ret_1m_bps", ColKind::Float32),
    ("fwd_ret_5m_bps", ColKind::Float32),
    ("fwd_ret_15m_bps", ColKind::Float32),
    ("net_long_15m_bps", ColKind::Float32),
    ("net_short_15m_bps", ColKind::Float32),
];

/// 记录同一天活跃 Parquet 文件的多 RowGroup 增量追加游标。
#[derive(Default)]
pub struct ActiveParquetDayCursor {
    pub day_key: String,
    pub file_path: PathBuf,
    pub data_end_offset: u64,
    pub total_rows: i64,
    pub encoded_row_groups: Vec<Vec<u8>>,
}

/// 将新一批已对齐样本作为新 RowGroup 追加写入当日 Snappy 压缩 Apache Parquet 文件。
pub fn append_rows_to_daily_parquet(
    base_dir: &Path,
    day_key: &str,
    session_tag: u64,
    cursor: &mut ActiveParquetDayCursor,
    rows: &[LabeledFeatureRow],
) -> Result<PathBuf> {
    if rows.is_empty() {
        bail!("cannot write empty parquet row group");
    }
    fs::create_dir_all(base_dir).context("create parquet feature_store dir")?;
    ensure_day_cursor_ready(base_dir, day_key, session_tag, cursor)?;

    let mut file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&cursor.file_path)
        .with_context(|| format!("open parquet file {}", cursor.file_path.display()))?;

    if cursor.data_end_offset == 0 {
        file.seek(SeekFrom::Start(0))?;
        file.write_all(PARQUET_MAGIC)?;
        cursor.data_end_offset = 4;
    } else {
        file.seek(SeekFrom::Start(cursor.data_end_offset))?;
    }

    let (rg_meta_bytes, new_data_end) =
        write_snappy_row_group(&mut file, cursor.data_end_offset, rows)?;
    cursor.data_end_offset = new_data_end;
    cursor.total_rows += rows.len() as i64;
    cursor.encoded_row_groups.push(rg_meta_bytes);

    let footer_bytes = encode_file_metadata(cursor.total_rows, &cursor.encoded_row_groups);
    let footer_len = (footer_bytes.len() as u32).to_le_bytes();
    file.write_all(&footer_bytes)?;
    file.write_all(&footer_len)?;
    file.write_all(PARQUET_MAGIC)?;
    let final_len = cursor.data_end_offset + footer_bytes.len() as u64 + 8;
    file.set_len(final_len)?;
    file.sync_data()?;
    Ok(cursor.file_path.clone())
}

fn ensure_day_cursor_ready(
    base_dir: &Path,
    day_key: &str,
    session_tag: u64,
    cursor: &mut ActiveParquetDayCursor,
) -> Result<()> {
    if cursor.day_key == day_key && !cursor.file_path.as_os_str().is_empty() {
        return Ok(());
    }
    let primary = base_dir.join(format!("features_{}.parquet", day_key));
    let target = if primary.exists() {
        base_dir.join(format!("features_{}_s{}.parquet", day_key, session_tag))
    } else {
        primary
    };
    *cursor = ActiveParquetDayCursor {
        day_key: day_key.to_string(),
        file_path: target,
        data_end_offset: 0,
        total_rows: 0,
        encoded_row_groups: Vec::new(),
    };
    Ok(())
}

fn write_snappy_row_group(
    file: &mut File,
    start_offset: u64,
    rows: &[LabeledFeatureRow],
) -> Result<(Vec<u8>, u64)> {
    let mut cur_offset = start_offset;
    let mut total_uncomp: i64 = 0;
    let mut total_comp: i64 = 0;
    let mut col_chunks: Vec<Vec<u8>> = Vec::with_capacity(FEATURE_COLUMNS.len());
    let mut encoder = snap::raw::Encoder::new();

    for (col_idx, (col_name, col_kind)) in FEATURE_COLUMNS.iter().enumerate() {
        let plain_bytes = encode_plain_column(rows, col_idx);
        let compressed_bytes = encoder
            .compress_vec(&plain_bytes)
            .context("snappy compress parquet column")?;
        let page_header = encode_data_page_header(
            rows.len() as i32,
            plain_bytes.len() as i32,
            compressed_bytes.len() as i32,
        );
        let col_page_offset = cur_offset as i64;
        file.write_all(&page_header)?;
        file.write_all(&compressed_bytes)?;

        let chunk_uncomp = (page_header.len() + plain_bytes.len()) as i64;
        let chunk_comp = (page_header.len() + compressed_bytes.len()) as i64;
        cur_offset += chunk_comp as u64;
        total_uncomp += chunk_uncomp;
        total_comp += chunk_comp;

        col_chunks.push(encode_column_chunk(
            col_name,
            *col_kind,
            rows.len() as i64,
            chunk_uncomp,
            chunk_comp,
            col_page_offset,
        ));
    }

    let rg_bytes = encode_row_group(
        &col_chunks,
        total_uncomp,
        rows.len() as i64,
        start_offset as i64,
        total_comp,
    );
    Ok((rg_bytes, cur_offset))
}

fn encode_plain_column(rows: &[LabeledFeatureRow], col_idx: usize) -> Vec<u8> {
    match col_idx {
        0 => {
            let mut out = Vec::with_capacity(rows.len() * 8);
            for r in rows {
                out.extend_from_slice(&r.timestamp_ms.to_le_bytes());
            }
            out
        }
        1 | 2 => {
            let mut out = Vec::with_capacity(rows.len() * 14);
            for r in rows {
                let s = if col_idx == 1 {
                    r.symbol.as_bytes()
                } else {
                    r.primary_exchange.as_bytes()
                };
                out.extend_from_slice(&(s.len() as u32).to_le_bytes());
                out.extend_from_slice(s);
            }
            out
        }
        _ => {
            let mut out = Vec::with_capacity(rows.len() * 4);
            for r in rows {
                let val = extract_f32_column(r, col_idx);
                out.extend_from_slice(&val.to_le_bytes());
            }
            out
        }
    }
}

fn extract_f32_column(r: &LabeledFeatureRow, col_idx: usize) -> f32 {
    match col_idx {
        3 => r.mid_price_usd,
        4 => r.spread_bps,
        5 => r.obi_top1,
        6 => r.obi_top5,
        7 => r.obi_top10,
        8 => r.book_pressure_bps,
        9 => r.depth_top5_usd_log,
        10 => r.ret_15s_bps,
        11 => r.ret_1m_bps,
        12 => r.ret_5m_bps,
        13 => r.ret_15m_bps,
        14 => r.realized_vol_5m_bps,
        15 => r.zscore_5m,
        16 => r.xs_momentum_rank,
        17 => r.lead_lag_div_bps,
        18 => r.spot_perp_basis_bps,
        19 => r.funding_rate_bps,
        20 => r.cross_funding_spread_bps,
        21 => r.fwd_ret_1m_bps,
        22 => r.fwd_ret_5m_bps,
        23 => r.fwd_ret_15m_bps,
        24 => r.net_long_15m_bps,
        25 => r.net_short_15m_bps,
        _ => 0.0,
    }
}

fn pq_physical_type(kind: ColKind) -> i32 {
    match kind {
        ColKind::Int64 => PQ_TYPE_INT64,
        ColKind::Utf8 => PQ_TYPE_BYTE_ARRAY,
        ColKind::Float32 => PQ_TYPE_FLOAT,
    }
}

fn encode_data_page_header(num_values: i32, uncomp_size: i32, comp_size: i32) -> Vec<u8> {
    let mut buf = Vec::with_capacity(32);
    let mut prev = 0i16;
    write_field_i32(&mut buf, &mut prev, 1, PQ_PAGE_DATA_PAGE);
    write_field_i32(&mut buf, &mut prev, 2, uncomp_size);
    write_field_i32(&mut buf, &mut prev, 3, comp_size);
    write_field_header(&mut buf, &mut prev, 5, CT_STRUCT);
    let mut dp_prev = 0i16;
    write_field_i32(&mut buf, &mut dp_prev, 1, num_values);
    write_field_i32(&mut buf, &mut dp_prev, 2, PQ_ENC_PLAIN);
    write_field_i32(&mut buf, &mut dp_prev, 3, PQ_ENC_RLE);
    write_field_i32(&mut buf, &mut dp_prev, 4, PQ_ENC_RLE);
    buf.push(CT_STOP);
    buf.push(CT_STOP);
    buf
}

fn encode_column_chunk(
    col_name: &str,
    kind: ColKind,
    num_values: i64,
    total_uncomp: i64,
    total_comp: i64,
    data_page_offset: i64,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(64);
    let mut prev = 0i16;
    write_field_i64(&mut buf, &mut prev, 2, 0);
    write_field_header(&mut buf, &mut prev, 3, CT_STRUCT);
    let mut m_prev = 0i16;
    write_field_i32(&mut buf, &mut m_prev, 1, pq_physical_type(kind));
    write_field_header(&mut buf, &mut m_prev, 2, CT_LIST);
    write_list_header(&mut buf, 1, CT_I32);
    write_zigzag_i32(&mut buf, PQ_ENC_PLAIN);
    write_field_header(&mut buf, &mut m_prev, 3, CT_LIST);
    write_list_header(&mut buf, 1, CT_BINARY);
    write_string(&mut buf, col_name);
    write_field_i32(&mut buf, &mut m_prev, 4, PQ_CODEC_SNAPPY);
    write_field_i64(&mut buf, &mut m_prev, 5, num_values);
    write_field_i64(&mut buf, &mut m_prev, 6, total_uncomp);
    write_field_i64(&mut buf, &mut m_prev, 7, total_comp);
    write_field_i64(&mut buf, &mut m_prev, 9, data_page_offset);
    buf.push(CT_STOP);
    buf.push(CT_STOP);
    buf
}

fn encode_row_group(
    col_chunks: &[Vec<u8>],
    total_uncomp: i64,
    num_rows: i64,
    file_offset: i64,
    total_comp: i64,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(col_chunks.len() * 64 + 32);
    let mut prev = 0i16;
    write_field_header(&mut buf, &mut prev, 1, CT_LIST);
    write_list_header(&mut buf, col_chunks.len(), CT_STRUCT);
    for c in col_chunks {
        buf.extend_from_slice(c);
    }
    write_field_i64(&mut buf, &mut prev, 2, total_uncomp);
    write_field_i64(&mut buf, &mut prev, 3, num_rows);
    write_field_i64(&mut buf, &mut prev, 5, file_offset);
    write_field_i64(&mut buf, &mut prev, 6, total_comp);
    buf.push(CT_STOP);
    buf
}

fn encode_file_metadata(total_rows: i64, row_groups: &[Vec<u8>]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(1024 + row_groups.len() * 1024);
    let mut prev = 0i16;
    write_field_i32(&mut buf, &mut prev, 1, 1);

    write_field_header(&mut buf, &mut prev, 2, CT_LIST);
    write_list_header(&mut buf, FEATURE_COLUMNS.len() + 1, CT_STRUCT);
    encode_root_schema_element(&mut buf, FEATURE_COLUMNS.len() as i32);
    for (name, kind) in FEATURE_COLUMNS {
        encode_leaf_schema_element(&mut buf, name, kind);
    }

    write_field_i64(&mut buf, &mut prev, 3, total_rows);
    write_field_header(&mut buf, &mut prev, 4, CT_LIST);
    write_list_header(&mut buf, row_groups.len(), CT_STRUCT);
    for rg in row_groups {
        buf.extend_from_slice(rg);
    }
    write_field_header(&mut buf, &mut prev, 6, CT_BINARY);
    write_string(&mut buf, CREATED_BY);
    buf.push(CT_STOP);
    buf
}

fn encode_root_schema_element(buf: &mut Vec<u8>, num_children: i32) {
    let mut prev = 0i16;
    write_field_header(buf, &mut prev, 4, CT_BINARY);
    write_string(buf, "quant_features");
    write_field_i32(buf, &mut prev, 5, num_children);
    buf.push(CT_STOP);
}

fn encode_leaf_schema_element(buf: &mut Vec<u8>, name: &str, kind: ColKind) {
    let mut prev = 0i16;
    write_field_i32(buf, &mut prev, 1, pq_physical_type(kind));
    write_field_i32(buf, &mut prev, 3, PQ_REP_REQUIRED);
    write_field_header(buf, &mut prev, 4, CT_BINARY);
    write_string(buf, name);
    if matches!(kind, ColKind::Utf8) {
        write_field_i32(buf, &mut prev, 6, PQ_CONV_UTF8);
    }
    buf.push(CT_STOP);
}

fn write_uvarint(buf: &mut Vec<u8>, mut val: u64) {
    while val >= 0x80 {
        buf.push(((val as u8) & 0x7F) | 0x80);
        val >>= 7;
    }
    buf.push(val as u8);
}

fn write_zigzag_i32(buf: &mut Vec<u8>, n: i32) {
    let zz = ((n << 1) ^ (n >> 31)) as u32;
    write_uvarint(buf, zz as u64);
}

fn write_zigzag_i64(buf: &mut Vec<u8>, n: i64) {
    let zz = ((n << 1) ^ (n >> 63)) as u64;
    write_uvarint(buf, zz);
}

fn write_field_header(buf: &mut Vec<u8>, prev_id: &mut i16, field_id: i16, ctype: u8) {
    let delta = field_id - *prev_id;
    if (1..=15).contains(&delta) {
        buf.push(((delta as u8) << 4) | ctype);
    } else {
        buf.push(ctype);
        let zz = ((field_id << 1) ^ (field_id >> 15)) as u16;
        write_uvarint(buf, zz as u64);
    }
    *prev_id = field_id;
}

fn write_field_i32(buf: &mut Vec<u8>, prev_id: &mut i16, field_id: i16, val: i32) {
    write_field_header(buf, prev_id, field_id, CT_I32);
    write_zigzag_i32(buf, val);
}

fn write_field_i64(buf: &mut Vec<u8>, prev_id: &mut i16, field_id: i16, val: i64) {
    write_field_header(buf, prev_id, field_id, CT_I64);
    write_zigzag_i64(buf, val);
}

fn write_list_header(buf: &mut Vec<u8>, len: usize, elem_ctype: u8) {
    if len < 15 {
        buf.push(((len as u8) << 4) | elem_ctype);
    } else {
        buf.push(0xF0 | elem_ctype);
        write_uvarint(buf, len as u64);
    }
}

fn write_string(buf: &mut Vec<u8>, s: &str) {
    write_uvarint(buf, s.len() as u64);
    buf.extend_from_slice(s.as_bytes());
}

/// 参与线上 GBDT 自进化训练的无量纲微观结构与跨所特征维度数（排除绝对价格列以跨币种泛化）。
pub const ML_FEATURE_COUNT: usize = 17;

/// 紧凑定长训练样本（每条仅 88 字节，加载 6 万条样本仅占约 5.2 MB 内存）。
#[derive(Debug, Clone, Copy)]
pub struct CompactTrainingSample {
    pub timestamp_ms: i64,
    pub features: [f32; ML_FEATURE_COUNT],
    pub net_long_15m_bps: f32,
    pub net_short_15m_bps: f32,
}

#[derive(Default, Clone, Copy)]
struct ColumnChunkSpan {
    num_values: usize,
    total_comp: usize,
    data_page_offset: u64,
}

/// 按列投影流式读取单个 Snappy Parquet 特征文件，仅解压训练所需的 17 个无量纲特征列、时间戳与多空扣费净收益标签。
pub fn read_parquet_compact_samples(path: &Path) -> Result<Vec<CompactTrainingSample>> {
    let mut file = File::open(path)
        .with_context(|| format!("open parquet training file {}", path.display()))?;
    let footer = read_verified_footer_bytes(&mut file)?;
    let row_group_spans = parse_footer_column_spans(&footer)?;

    let mut out = Vec::new();
    let mut decoder = snap::raw::Decoder::new();
    for rg_cols in row_group_spans {
        if rg_cols.len() < FEATURE_COLUMNS.len() {
            continue;
        }
        let n = rg_cols[0].num_values;
        if n == 0 {
            continue;
        }
        let ts_col = decode_i64_column(&mut file, &mut decoder, rg_cols[0])?;
        let mut feat_cols: Vec<Vec<f32>> = Vec::with_capacity(ML_FEATURE_COUNT);
        for &col_span in &rg_cols[4..=20] {
            feat_cols.push(decode_f32_column(&mut file, &mut decoder, col_span)?);
        }
        let long_col = decode_f32_column(&mut file, &mut decoder, rg_cols[24])?;
        let short_col = decode_f32_column(&mut file, &mut decoder, rg_cols[25])?;

        out.reserve(n);
        for row_i in 0..n {
            let mut feats = [0.0f32; ML_FEATURE_COUNT];
            for (f_i, col_vals) in feat_cols.iter().enumerate() {
                let v = col_vals.get(row_i).copied().unwrap_or(0.0);
                feats[f_i] = if v.is_finite() { v } else { 0.0 };
            }
            let nl = long_col.get(row_i).copied().unwrap_or(0.0);
            let ns = short_col.get(row_i).copied().unwrap_or(0.0);
            if !nl.is_finite() || !ns.is_finite() {
                continue;
            }
            out.push(CompactTrainingSample {
                timestamp_ms: ts_col.get(row_i).copied().unwrap_or(0),
                features: feats,
                net_long_15m_bps: nl,
                net_short_15m_bps: ns,
            });
        }
    }
    Ok(out)
}

fn read_verified_footer_bytes(f: &mut File) -> Result<Vec<u8>> {
    let file_len = f.metadata()?.len();
    if file_len < 16 {
        bail!("parquet file too small");
    }
    let mut head = [0u8; 4];
    f.seek(SeekFrom::Start(0))?;
    f.read_exact(&mut head)?;
    if &head != PARQUET_MAGIC {
        bail!("invalid leading PAR1 magic");
    }
    f.seek(SeekFrom::End(-8))?;
    let mut tail = [0u8; 8];
    f.read_exact(&mut tail)?;
    if &tail[4..8] != PARQUET_MAGIC {
        bail!("invalid trailing PAR1 magic");
    }
    let footer_len = u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]) as u64;
    if footer_len + 12 > file_len {
        bail!("corrupt parquet footer length");
    }
    f.seek(SeekFrom::End(-8 - (footer_len as i64)))?;
    let mut footer = vec![0u8; footer_len as usize];
    f.read_exact(&mut footer)?;
    Ok(footer)
}

fn parse_footer_column_spans(footer: &[u8]) -> Result<Vec<Vec<ColumnChunkSpan>>> {
    let mut pos = 0usize;
    let mut prev_id = 0i16;
    let mut groups = Vec::new();
    while pos < footer.len() {
        let hdr = footer[pos];
        pos += 1;
        if hdr == CT_STOP {
            break;
        }
        let field_id = decode_field_id(footer, &mut pos, &mut prev_id, hdr)?;
        let ctype = hdr & 0x0F;
        if field_id == 4 && ctype == CT_LIST {
            let rg_cnt = read_list_count(footer, &mut pos)?;
            groups.reserve(rg_cnt);
            for _ in 0..rg_cnt {
                groups.push(parse_single_row_group_spans(footer, &mut pos)?);
            }
        } else {
            skip_compact_value(footer, &mut pos, ctype)?;
        }
    }
    Ok(groups)
}

fn parse_single_row_group_spans(footer: &[u8], pos: &mut usize) -> Result<Vec<ColumnChunkSpan>> {
    let mut prev_id = 0i16;
    let mut cols = Vec::new();
    while *pos < footer.len() {
        let hdr = footer[*pos];
        *pos += 1;
        if hdr == CT_STOP {
            break;
        }
        let field_id = decode_field_id(footer, pos, &mut prev_id, hdr)?;
        let ctype = hdr & 0x0F;
        if field_id == 1 && ctype == CT_LIST {
            let col_cnt = read_list_count(footer, pos)?;
            cols.reserve(col_cnt);
            for _ in 0..col_cnt {
                cols.push(parse_column_chunk_span(footer, pos)?);
            }
        } else {
            skip_compact_value(footer, pos, ctype)?;
        }
    }
    Ok(cols)
}

fn parse_column_chunk_span(footer: &[u8], pos: &mut usize) -> Result<ColumnChunkSpan> {
    let mut prev_id = 0i16;
    let mut span = ColumnChunkSpan::default();
    while *pos < footer.len() {
        let hdr = footer[*pos];
        *pos += 1;
        if hdr == CT_STOP {
            break;
        }
        let field_id = decode_field_id(footer, pos, &mut prev_id, hdr)?;
        let ctype = hdr & 0x0F;
        if field_id == 3 && ctype == CT_STRUCT {
            let mut m_prev = 0i16;
            while *pos < footer.len() {
                let mh = footer[*pos];
                *pos += 1;
                if mh == CT_STOP {
                    break;
                }
                let mf_id = decode_field_id(footer, pos, &mut m_prev, mh)?;
                let mc = mh & 0x0F;
                match (mf_id, mc) {
                    (5, CT_I64) => span.num_values = read_zigzag_i64(footer, pos)?.max(0) as usize,
                    (7, CT_I64) => span.total_comp = read_zigzag_i64(footer, pos)?.max(0) as usize,
                    (9, CT_I64) => {
                        span.data_page_offset = read_zigzag_i64(footer, pos)?.max(0) as u64
                    }
                    _ => skip_compact_value(footer, pos, mc)?,
                }
            }
        } else {
            skip_compact_value(footer, pos, ctype)?;
        }
    }
    Ok(span)
}

fn decode_snappy_page_payload(
    file: &mut File,
    decoder: &mut snap::raw::Decoder,
    span: ColumnChunkSpan,
) -> Result<Vec<u8>> {
    if span.total_comp == 0 {
        bail!("empty column chunk");
    }
    file.seek(SeekFrom::Start(span.data_page_offset))?;
    let mut chunk_buf = vec![0u8; span.total_comp];
    file.read_exact(&mut chunk_buf)?;

    let mut pos = 0usize;
    let mut prev_id = 0i16;
    let mut comp_size = 0usize;
    while pos < chunk_buf.len() {
        let hdr = chunk_buf[pos];
        pos += 1;
        if hdr == CT_STOP {
            break;
        }
        let field_id = decode_field_id(&chunk_buf, &mut pos, &mut prev_id, hdr)?;
        let ctype = hdr & 0x0F;
        if field_id == 3 && ctype == CT_I32 {
            comp_size = read_zigzag_i32(&chunk_buf, &mut pos)?.max(0) as usize;
        } else {
            skip_compact_value(&chunk_buf, &mut pos, ctype)?;
        }
    }
    let end = (pos + comp_size).min(chunk_buf.len());
    decoder
        .decompress_vec(&chunk_buf[pos..end])
        .context("snappy decompress parquet column page")
}

fn decode_i64_column(
    file: &mut File,
    decoder: &mut snap::raw::Decoder,
    span: ColumnChunkSpan,
) -> Result<Vec<i64>> {
    let raw = decode_snappy_page_payload(file, decoder, span)?;
    let cnt = span.num_values.min(raw.len() / 8);
    let mut out = Vec::with_capacity(cnt);
    for i in 0..cnt {
        let off = i * 8;
        let mut arr = [0u8; 8];
        arr.copy_from_slice(&raw[off..off + 8]);
        out.push(i64::from_le_bytes(arr));
    }
    Ok(out)
}

fn decode_f32_column(
    file: &mut File,
    decoder: &mut snap::raw::Decoder,
    span: ColumnChunkSpan,
) -> Result<Vec<f32>> {
    let raw = decode_snappy_page_payload(file, decoder, span)?;
    let cnt = span.num_values.min(raw.len() / 4);
    let mut out = Vec::with_capacity(cnt);
    for i in 0..cnt {
        let off = i * 4;
        let mut arr = [0u8; 4];
        arr.copy_from_slice(&raw[off..off + 4]);
        out.push(f32::from_le_bytes(arr));
    }
    Ok(out)
}

fn decode_field_id(buf: &[u8], pos: &mut usize, prev_id: &mut i16, hdr: u8) -> Result<i16> {
    let delta = (hdr >> 4) as i16;
    let field_id = if delta == 0 {
        let zz = read_uvarint(buf, pos)? as u16;
        ((zz >> 1) as i16) ^ (-((zz & 1) as i16))
    } else {
        *prev_id + delta
    };
    *prev_id = field_id;
    Ok(field_id)
}

fn read_list_count(buf: &[u8], pos: &mut usize) -> Result<usize> {
    if *pos >= buf.len() {
        bail!("unexpected eof in list header");
    }
    let lh = buf[*pos];
    *pos += 1;
    let cnt = (lh >> 4) as usize;
    if cnt < 15 {
        Ok(cnt)
    } else {
        Ok(read_uvarint(buf, pos)? as usize)
    }
}

fn read_zigzag_i32(buf: &[u8], pos: &mut usize) -> Result<i32> {
    let zz = read_uvarint(buf, pos)? as u32;
    Ok(((zz >> 1) as i32) ^ (-((zz & 1) as i32)))
}

fn read_zigzag_i64(buf: &[u8], pos: &mut usize) -> Result<i64> {
    let zz = read_uvarint(buf, pos)?;
    Ok(((zz >> 1) as i64) ^ (-((zz & 1) as i64)))
}

/// 校验 Parquet 文件尾部 `PAR1` 魔数并从 Compact Thrift `FileMetaData` 快速解析总行数与 RowGroup 数。
pub fn inspect_parquet_file_rows(path: &Path) -> Result<(u64, usize)> {
    let mut f = File::open(path)?;
    let footer = read_verified_footer_bytes(&mut f)?;
    parse_footer_rows_and_groups(&footer)
}

fn parse_footer_rows_and_groups(footer: &[u8]) -> Result<(u64, usize)> {
    let mut pos = 0usize;
    let mut prev_id = 0i16;
    let mut num_rows = 0u64;
    let mut rg_count = 0usize;

    while pos < footer.len() {
        let hdr = footer[pos];
        pos += 1;
        if hdr == CT_STOP {
            break;
        }
        let delta = (hdr >> 4) as i16;
        let ctype = hdr & 0x0F;
        let field_id = if delta == 0 {
            let zz = read_uvarint(footer, &mut pos)? as u16;
            ((zz >> 1) as i16) ^ (-((zz & 1) as i16))
        } else {
            prev_id + delta
        };
        prev_id = field_id;

        if field_id == 3 && ctype == CT_I64 {
            let zz = read_uvarint(footer, &mut pos)?;
            let signed = ((zz >> 1) as i64) ^ (-((zz & 1) as i64));
            num_rows = signed.max(0) as u64;
        } else if field_id == 4 && ctype == CT_LIST {
            let lh = footer[pos];
            pos += 1;
            let cnt = (lh >> 4) as usize;
            rg_count = if cnt < 15 {
                cnt
            } else {
                read_uvarint(footer, &mut pos)? as usize
            };
            break;
        } else {
            skip_compact_value(footer, &mut pos, ctype)?;
        }
    }
    Ok((num_rows, rg_count))
}

fn read_uvarint(buf: &[u8], pos: &mut usize) -> Result<u64> {
    let mut out = 0u64;
    let mut shift = 0u32;
    while *pos < buf.len() {
        let b = buf[*pos];
        *pos += 1;
        out |= ((b & 0x7F) as u64) << shift;
        if (b & 0x80) == 0 {
            return Ok(out);
        }
        shift += 7;
        if shift > 63 {
            bail!("varint overflow");
        }
    }
    bail!("unexpected eof in varint")
}

fn skip_compact_value(buf: &[u8], pos: &mut usize, ctype: u8) -> Result<()> {
    match ctype {
        1 | 2 => Ok(()),
        3 => {
            *pos += 1;
            Ok(())
        }
        4..=6 => {
            let _ = read_uvarint(buf, pos)?;
            Ok(())
        }
        7 => {
            *pos += 8;
            Ok(())
        }
        8 => {
            let len = read_uvarint(buf, pos)? as usize;
            *pos += len;
            Ok(())
        }
        9 | 10 => {
            let lh = buf[*pos];
            *pos += 1;
            let elem_t = lh & 0x0F;
            let cnt = if (lh >> 4) < 15 {
                (lh >> 4) as usize
            } else {
                read_uvarint(buf, pos)? as usize
            };
            for _ in 0..cnt {
                skip_compact_value(buf, pos, elem_t)?;
            }
            Ok(())
        }
        12 => {
            while *pos < buf.len() {
                let h = buf[*pos];
                *pos += 1;
                if h == CT_STOP {
                    break;
                }
                if (h >> 4) == 0 {
                    let _ = read_uvarint(buf, pos)?;
                }
                skip_compact_value(buf, pos, h & 0x0F)?;
            }
            Ok(())
        }
        _ => bail!("unsupported compact thrift type {}", ctype),
    }
}

/// 扫描特征存储目录下的全部 `.parquet` 文件，清理超过保留天数的旧文件并返回最新文件清单与总统计。
pub fn scan_and_prune_parquet_dir(
    base_dir: &Path,
    retention_days: u64,
    now_ms: i64,
) -> (Vec<ParquetFileEntry>, u64, u64) {
    let Ok(rd) = fs::read_dir(base_dir) else {
        return (Vec::new(), 0, 0);
    };
    let cutoff_ms = now_ms - (retention_days.max(3) as i64) * 86_400_000;
    let mut entries = Vec::new();
    let mut total_bytes = 0u64;
    let mut total_rows = 0u64;

    for item in rd.flatten() {
        let path = item.path();
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !name.ends_with(".parquet") || !name.starts_with("features_") {
            continue;
        }
        let Ok(meta) = item.metadata() else {
            continue;
        };
        let mod_ms = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(now_ms, |d| d.as_millis() as i64);
        if mod_ms < cutoff_ms {
            let _ = fs::remove_file(&path);
            continue;
        }
        let rows_count = inspect_parquet_file_rows(&path).map_or(0, |(r, _)| r);
        let size_bytes = meta.len();
        total_bytes += size_bytes;
        total_rows += rows_count;
        entries.push(ParquetFileEntry {
            file_name: name.to_string(),
            size_bytes,
            rows_count,
            modified_at_ms: mod_ms,
        });
    }
    entries.sort_by_key(|a| std::cmp::Reverse(a.modified_at_ms));
    (entries, total_bytes, total_rows)
}
