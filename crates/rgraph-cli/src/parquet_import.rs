//! Streaming Apache Parquet / Arrow importer for `rgraph import --format parquet`.
//!
//! Reads record batches in chunks directly into `rgraph_core::ingest::NodeArena`,
//! `NodeAttrsBuilder`, and `EdgeAttrsBuilder`, keeping `rgraph-core` strictly dependency-free.

use std::fs::File;
use std::io::{self, ErrorKind};
use std::path::Path;

use arrow_array::RecordBatch;
use arrow_array::array::{
    Array, BooleanArray, Date32Array, Date64Array, Decimal128Array, DictionaryArray, Float16Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeStringArray, StringArray, StringViewArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array,
};
use arrow_array::types::{
    ArrowDictionaryKeyType, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_schema::{DataType, TimeUnit};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use rgraph_core::attrs::{AttrValue, EdgeAttrsBuilder, NodeAttrsBuilder};
use rgraph_core::external_build::{ExternalBuildConfig, ExternalBuildStats, ExternalCsrBuilder, StagedNodeAttrs};
use rgraph_core::graph::NodeId;
use rgraph_core::hot_cols::{
    MISSING_AMOUNT, MISSING_TIMESTAMP, attr_to_amount, attr_to_node_code, attr_to_node_score, attr_to_timestamp,
    is_amount_col, is_node_code_col, is_node_score_col, is_timestamp_col,
};
use rgraph_core::ingest::{
    CsvImportConfig, NodeArena, ensure_default_profile, resolve_or_add_edge_type, resolve_or_add_label,
};
use rgraph_core::schema::{EdgeTypeId, Schema};
use rgraph_core::snapshot::Snapshot;

const BATCH_SIZE: usize = 65_536;

fn timestamp_cell_as_secs(col: &dyn Array, row: usize, unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => col.as_any().downcast_ref::<TimestampSecondArray>().unwrap().value(row),
        TimeUnit::Millisecond => {
            col.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().value(row).div_euclid(1_000)
        }
        TimeUnit::Microsecond => {
            col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row).div_euclid(1_000_000)
        }
        TimeUnit::Nanosecond => {
            col.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(row).div_euclid(1_000_000_000)
        }
    }
}

fn find_col(names: &[String], aliases: &[&str]) -> Option<usize> {
    names.iter().position(|h| aliases.iter().any(|a| h.trim().eq_ignore_ascii_case(a)))
}

fn is_string_col(cfg: &CsvImportConfig, col_name: &str) -> bool {
    let trimmed = col_name.trim();
    cfg.string_cols.iter().any(|c| c.trim().eq_ignore_ascii_case(trimmed))
}

fn dict_cell_as_string<K: ArrowDictionaryKeyType>(col: &dyn Array, row: usize) -> io::Result<Option<String>> {
    let dict = col
        .as_any()
        .downcast_ref::<DictionaryArray<K>>()
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "failed to downcast Parquet dictionary array"))?;
    if dict.is_null(row) {
        return Ok(None);
    }
    let key_idx =
        dict.key(row).ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "null dictionary key for non-null row"))?;
    cell_as_string(dict.values().as_ref(), key_idx)
}

fn dict_cell_as_attr<K: ArrowDictionaryKeyType>(
    col: &dyn Array,
    row: usize,
    force_str: bool,
) -> io::Result<Option<AttrValue>> {
    let dict = col
        .as_any()
        .downcast_ref::<DictionaryArray<K>>()
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "failed to downcast Parquet dictionary array"))?;
    if dict.is_null(row) {
        return Ok(None);
    }
    let key_idx =
        dict.key(row).ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "null dictionary key for non-null row"))?;
    cell_as_attr(dict.values().as_ref(), key_idx, force_str)
}

fn decimal128_to_f64(raw: i128, scale: i8) -> f64 {
    (raw as f64) / 10f64.powi(i32::from(scale))
}

fn cell_as_string(col: &dyn Array, row: usize) -> io::Result<Option<String>> {
    if col.is_null(row) {
        return Ok(None);
    }
    match col.data_type() {
        DataType::Null => Ok(None),
        DataType::Utf8 => {
            let a = col.as_any().downcast_ref::<StringArray>().unwrap();
            Ok(Some(a.value(row).to_string()))
        }
        DataType::LargeUtf8 => {
            let a = col.as_any().downcast_ref::<LargeStringArray>().unwrap();
            Ok(Some(a.value(row).to_string()))
        }
        DataType::Utf8View => {
            let a = col.as_any().downcast_ref::<StringViewArray>().unwrap();
            Ok(Some(a.value(row).to_string()))
        }
        DataType::Int64 => {
            let a = col.as_any().downcast_ref::<Int64Array>().unwrap();
            Ok(Some(a.value(row).to_string()))
        }
        DataType::Int32 => {
            let a = col.as_any().downcast_ref::<Int32Array>().unwrap();
            Ok(Some(a.value(row).to_string()))
        }
        DataType::Int16 => {
            let a = col.as_any().downcast_ref::<Int16Array>().unwrap();
            Ok(Some(a.value(row).to_string()))
        }
        DataType::Int8 => {
            let a = col.as_any().downcast_ref::<Int8Array>().unwrap();
            Ok(Some(a.value(row).to_string()))
        }
        DataType::UInt64 => {
            let a = col.as_any().downcast_ref::<UInt64Array>().unwrap();
            Ok(Some(a.value(row).to_string()))
        }
        DataType::UInt32 => {
            let a = col.as_any().downcast_ref::<UInt32Array>().unwrap();
            Ok(Some(a.value(row).to_string()))
        }
        DataType::UInt16 => {
            let a = col.as_any().downcast_ref::<UInt16Array>().unwrap();
            Ok(Some(a.value(row).to_string()))
        }
        DataType::UInt8 => {
            let a = col.as_any().downcast_ref::<UInt8Array>().unwrap();
            Ok(Some(a.value(row).to_string()))
        }
        DataType::Float64 => {
            let a = col.as_any().downcast_ref::<Float64Array>().unwrap();
            Ok(Some(a.value(row).to_string()))
        }
        DataType::Float32 => {
            let a = col.as_any().downcast_ref::<Float32Array>().unwrap();
            Ok(Some(a.value(row).to_string()))
        }
        DataType::Float16 => {
            let a = col.as_any().downcast_ref::<Float16Array>().unwrap();
            Ok(Some(a.value(row).to_f64().to_string()))
        }
        DataType::Decimal128(_, scale) => {
            let a = col.as_any().downcast_ref::<Decimal128Array>().unwrap();
            Ok(Some(decimal128_to_f64(a.value(row), *scale).to_string()))
        }
        DataType::Boolean => {
            let a = col.as_any().downcast_ref::<BooleanArray>().unwrap();
            Ok(Some(if a.value(row) { "true".to_string() } else { "false".to_string() }))
        }
        DataType::Date32 => {
            let days = i64::from(col.as_any().downcast_ref::<Date32Array>().unwrap().value(row));
            Ok(Some((days * 86_400).to_string()))
        }
        DataType::Date64 => {
            let ms = col.as_any().downcast_ref::<Date64Array>().unwrap().value(row);
            Ok(Some(ms.div_euclid(1_000).to_string()))
        }
        DataType::Timestamp(unit, _) => {
            let secs = timestamp_cell_as_secs(col, row, *unit);
            Ok(Some(secs.to_string()))
        }
        DataType::Dictionary(key_dt, _) => match key_dt.as_ref() {
            DataType::Int8 => dict_cell_as_string::<Int8Type>(col, row),
            DataType::Int16 => dict_cell_as_string::<Int16Type>(col, row),
            DataType::Int32 => dict_cell_as_string::<Int32Type>(col, row),
            DataType::Int64 => dict_cell_as_string::<Int64Type>(col, row),
            DataType::UInt8 => dict_cell_as_string::<UInt8Type>(col, row),
            DataType::UInt16 => dict_cell_as_string::<UInt16Type>(col, row),
            DataType::UInt32 => dict_cell_as_string::<UInt32Type>(col, row),
            DataType::UInt64 => dict_cell_as_string::<UInt64Type>(col, row),
            other => Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("unsupported Parquet dictionary key type {other:?}"),
            )),
        },
        other => Err(io::Error::new(ErrorKind::InvalidData, format!("unsupported Parquet column type {other:?}"))),
    }
}

fn cell_as_f64(col: &dyn Array, row: usize) -> io::Result<Option<f64>> {
    if col.is_null(row) {
        return Ok(None);
    }
    match col.data_type() {
        DataType::Null => Ok(None),
        DataType::Float64 => Ok(Some(col.as_any().downcast_ref::<Float64Array>().unwrap().value(row))),
        DataType::Float32 => Ok(Some(f64::from(col.as_any().downcast_ref::<Float32Array>().unwrap().value(row)))),
        DataType::Float16 => Ok(Some(col.as_any().downcast_ref::<Float16Array>().unwrap().value(row).to_f64())),
        DataType::Decimal128(_, scale) => {
            let raw = col.as_any().downcast_ref::<Decimal128Array>().unwrap().value(row);
            Ok(Some(decimal128_to_f64(raw, *scale)))
        }
        DataType::Int64 => Ok(Some(col.as_any().downcast_ref::<Int64Array>().unwrap().value(row) as f64)),
        DataType::Int32 => Ok(Some(f64::from(col.as_any().downcast_ref::<Int32Array>().unwrap().value(row)))),
        DataType::Int16 => Ok(Some(f64::from(col.as_any().downcast_ref::<Int16Array>().unwrap().value(row)))),
        DataType::Int8 => Ok(Some(f64::from(col.as_any().downcast_ref::<Int8Array>().unwrap().value(row)))),
        DataType::UInt64 => Ok(Some(col.as_any().downcast_ref::<UInt64Array>().unwrap().value(row) as f64)),
        DataType::UInt32 => Ok(Some(f64::from(col.as_any().downcast_ref::<UInt32Array>().unwrap().value(row)))),
        DataType::UInt16 => Ok(Some(f64::from(col.as_any().downcast_ref::<UInt16Array>().unwrap().value(row)))),
        DataType::UInt8 => Ok(Some(f64::from(col.as_any().downcast_ref::<UInt8Array>().unwrap().value(row)))),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Dictionary(_, _) => {
            let Some(s) = cell_as_string(col, row)? else {
                return Ok(None);
            };
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            let v: f64 = trimmed
                .parse()
                .map_err(|_| io::Error::new(ErrorKind::InvalidData, format!("invalid numeric weight '{trimmed}'")))?;
            Ok(Some(v))
        }
        other => {
            Err(io::Error::new(ErrorKind::InvalidData, format!("unsupported Parquet weight column type {other:?}")))
        }
    }
}

fn cell_as_attr(col: &dyn Array, row: usize, force_str: bool) -> io::Result<Option<AttrValue>> {
    if col.is_null(row) {
        return Ok(None);
    }
    if force_str {
        let Some(s) = cell_as_string(col, row)? else {
            return Ok(None);
        };
        let trimmed = s.trim();
        return Ok((!trimmed.is_empty()).then(|| AttrValue::String(trimmed.to_string())));
    }
    match col.data_type() {
        DataType::Null => Ok(None),
        DataType::Utf8 => {
            let v = col.as_any().downcast_ref::<StringArray>().unwrap().value(row).trim();
            Ok((!v.is_empty()).then(|| AttrValue::String(v.to_string())))
        }
        DataType::LargeUtf8 => {
            let v = col.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row).trim();
            Ok((!v.is_empty()).then(|| AttrValue::String(v.to_string())))
        }
        DataType::Utf8View => {
            let v = col.as_any().downcast_ref::<StringViewArray>().unwrap().value(row).trim();
            Ok((!v.is_empty()).then(|| AttrValue::String(v.to_string())))
        }
        DataType::Int64 => Ok(Some(AttrValue::Int(col.as_any().downcast_ref::<Int64Array>().unwrap().value(row)))),
        DataType::Int32 => {
            Ok(Some(AttrValue::Int(i64::from(col.as_any().downcast_ref::<Int32Array>().unwrap().value(row)))))
        }
        DataType::Int16 => {
            Ok(Some(AttrValue::Int(i64::from(col.as_any().downcast_ref::<Int16Array>().unwrap().value(row)))))
        }
        DataType::Int8 => {
            Ok(Some(AttrValue::Int(i64::from(col.as_any().downcast_ref::<Int8Array>().unwrap().value(row)))))
        }
        DataType::UInt64 => {
            let v = col.as_any().downcast_ref::<UInt64Array>().unwrap().value(row);
            match i64::try_from(v) {
                Ok(i) => Ok(Some(AttrValue::Int(i))),
                Err(_) => Ok(Some(AttrValue::String(v.to_string()))),
            }
        }
        DataType::UInt32 => {
            Ok(Some(AttrValue::Int(i64::from(col.as_any().downcast_ref::<UInt32Array>().unwrap().value(row)))))
        }
        DataType::UInt16 => {
            Ok(Some(AttrValue::Int(i64::from(col.as_any().downcast_ref::<UInt16Array>().unwrap().value(row)))))
        }
        DataType::UInt8 => {
            Ok(Some(AttrValue::Int(i64::from(col.as_any().downcast_ref::<UInt8Array>().unwrap().value(row)))))
        }
        DataType::Float64 => {
            let v = col.as_any().downcast_ref::<Float64Array>().unwrap().value(row);
            Ok(v.is_finite().then_some(AttrValue::Float(v)))
        }
        DataType::Float32 => {
            let v = f64::from(col.as_any().downcast_ref::<Float32Array>().unwrap().value(row));
            Ok(v.is_finite().then_some(AttrValue::Float(v)))
        }
        DataType::Float16 => {
            let v = col.as_any().downcast_ref::<Float16Array>().unwrap().value(row).to_f64();
            Ok(v.is_finite().then_some(AttrValue::Float(v)))
        }
        DataType::Decimal128(_, scale) => {
            let v = decimal128_to_f64(col.as_any().downcast_ref::<Decimal128Array>().unwrap().value(row), *scale);
            Ok(v.is_finite().then_some(AttrValue::Float(v)))
        }
        DataType::Boolean => Ok(Some(AttrValue::Bool(col.as_any().downcast_ref::<BooleanArray>().unwrap().value(row)))),
        DataType::Date32 => {
            let days = i64::from(col.as_any().downcast_ref::<Date32Array>().unwrap().value(row));
            Ok(Some(AttrValue::Int(days * 86_400)))
        }
        DataType::Date64 => {
            let ms = col.as_any().downcast_ref::<Date64Array>().unwrap().value(row);
            Ok(Some(AttrValue::Int(ms.div_euclid(1_000))))
        }
        DataType::Timestamp(unit, _) => Ok(Some(AttrValue::Int(timestamp_cell_as_secs(col, row, *unit)))),
        DataType::Dictionary(key_dt, _) => match key_dt.as_ref() {
            DataType::Int8 => dict_cell_as_attr::<Int8Type>(col, row, force_str),
            DataType::Int16 => dict_cell_as_attr::<Int16Type>(col, row, force_str),
            DataType::Int32 => dict_cell_as_attr::<Int32Type>(col, row, force_str),
            DataType::Int64 => dict_cell_as_attr::<Int64Type>(col, row, force_str),
            DataType::UInt8 => dict_cell_as_attr::<UInt8Type>(col, row, force_str),
            DataType::UInt16 => dict_cell_as_attr::<UInt16Type>(col, row, force_str),
            DataType::UInt32 => dict_cell_as_attr::<UInt32Type>(col, row, force_str),
            DataType::UInt64 => dict_cell_as_attr::<UInt64Type>(col, row, force_str),
            other => Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("unsupported Parquet dictionary key type {other:?}"),
            )),
        },
        other => {
            Err(io::Error::new(ErrorKind::InvalidData, format!("unsupported Parquet attribute column type {other:?}")))
        }
    }
}

fn open_parquet_batches(
    path: &Path,
) -> io::Result<(Vec<String>, impl Iterator<Item = Result<RecordBatch, arrow_schema::ArrowError>>)> {
    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("{}: {e}", path.display())))?;
    let col_names: Vec<String> = builder.schema().fields().iter().map(|f| f.name().clone()).collect();
    let reader = builder
        .with_batch_size(BATCH_SIZE)
        .build()
        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("{}: {e}", path.display())))?;
    Ok((col_names, reader))
}

/// Stream `nodes.parquet` and `edges.parquet` directly into a [`Snapshot`].
#[allow(clippy::too_many_lines)]
pub fn import_parquet(
    nodes_path: &Path,
    edges_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
) -> io::Result<Snapshot> {
    let infer = schema.is_none();
    let mut schema = schema.unwrap_or_else(|| Schema::new(0.5));
    let mut arena = NodeArena::new();
    let mut node_attrs = NodeAttrsBuilder::new();

    // 1. Stream nodes.parquet
    {
        let (headers, batches) = open_parquet_batches(nodes_path)?;
        let col_key = find_col(&headers, &["key", "id", "node_key"])
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "nodes.parquet missing required 'key' column"))?;
        let col_label = find_col(&headers, &["label", "type", "kind"]);
        let col_name = find_col(&headers, &["name", "display_name", "title"]);
        let attr_cols: Vec<(usize, String, bool)> = headers
            .iter()
            .enumerate()
            .filter(|&(i, _)| Some(i) != Some(col_key) && Some(i) != col_label && Some(i) != col_name)
            .map(|(i, h)| (i, h.clone(), is_string_col(cfg, h)))
            .collect();

        let mut row_no = 0usize;
        for batch_res in batches {
            let batch = batch_res
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("{}: {e}", nodes_path.display())))?;
            let key_arr = batch.column(col_key);
            let label_arr = col_label.map(|c| batch.column(c));
            let name_arr = col_name.map(|c| batch.column(c));

            for r in 0..batch.num_rows() {
                row_no += 1;
                let key_opt = cell_as_string(key_arr.as_ref(), r)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.parquet:{row_no}: {e}")))?;
                let key_raw = key_opt.unwrap_or_default();
                let key = key_raw.trim();
                if key.is_empty() {
                    return Err(io::Error::new(ErrorKind::InvalidData, format!("nodes.parquet:{row_no}: empty key")));
                }
                let lbl_raw = match label_arr {
                    Some(arr) => cell_as_string(arr.as_ref(), r)
                        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.parquet:{row_no}: {e}")))?
                        .unwrap_or_default(),
                    None => String::new(),
                };
                let lbl_name = if lbl_raw.trim().is_empty() { cfg.default_label.as_str() } else { lbl_raw.trim() };
                let lid = resolve_or_add_label(&mut schema, lbl_name, infer)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.parquet:{row_no}: {e}")))?;

                let name_raw = match name_arr {
                    Some(arr) => cell_as_string(arr.as_ref(), r)
                        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.parquet:{row_no}: {e}")))?
                        .unwrap_or_default(),
                    None => String::new(),
                };
                let name = name_raw.trim();

                let Some(node_id) = arena
                    .insert_if_absent(lid, key, name)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.parquet:{row_no}: {e}")))?
                else {
                    if cfg.dedup_nodes {
                        continue;
                    }
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("nodes.parquet:{row_no}: duplicate node '{lbl_name}:{key}'"),
                    ));
                };

                for (col_idx, attr_name, force_str) in &attr_cols {
                    if let Some(av) = cell_as_attr(batch.column(*col_idx).as_ref(), r, *force_str).map_err(|e| {
                        io::Error::new(ErrorKind::InvalidData, format!("nodes.parquet:{row_no} ({attr_name}): {e}"))
                    })? {
                        if is_node_code_col(attr_name)
                            && let Some(code) = attr_to_node_code(&av)
                        {
                            arena.set_hot_code(node_id, code);
                        } else if is_node_score_col(attr_name)
                            && let Some(score) = attr_to_node_score(&av)
                        {
                            arena.set_hot_score(node_id, score);
                        }
                        node_attrs.push(node_id, attr_name, &av);
                    }
                }
            }
        }
    }

    // 2. Stream edges.parquet
    let mut edges: Vec<(NodeId, NodeId, EdgeTypeId, Option<f32>)> = Vec::new();
    let mut edge_ts: Vec<i64> = Vec::new();
    let mut edge_amt: Vec<f64> = Vec::new();
    let mut edge_attrs = EdgeAttrsBuilder::new();
    stream_parquet_edges(
        edges_path,
        &mut arena,
        &mut schema,
        infer,
        cfg,
        false,
        &mut edges,
        &mut edge_ts,
        &mut edge_amt,
        &mut edge_attrs,
    )?;
    arena.drop_lookup_index();

    ensure_default_profile(&mut schema)?;
    Ok(arena.build_snapshot_with_hot_cols(
        schema,
        edges,
        (!edge_ts.is_empty()).then_some(edge_ts),
        (!edge_amt.is_empty()).then_some(edge_amt),
        node_attrs,
        edge_attrs,
        cfg.dataset.clone(),
    ))
}

/// Stream `nodes.parquet` and `edges.parquet` through the disk-spilling [`ExternalCsrBuilder`],
/// writing the finalized snapshot atomically to `out_path`.
#[allow(clippy::too_many_lines)]
pub fn external_import_parquet(
    nodes_path: &Path,
    edges_path: &Path,
    out_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
    ext_cfg: &ExternalBuildConfig,
) -> io::Result<ExternalBuildStats> {
    let infer = schema.is_none();
    let mut schema = schema.unwrap_or_else(|| Schema::new(0.5));
    let mut arena = NodeArena::new();
    let mut staged_na = StagedNodeAttrs::new(ext_cfg)?;

    // 1. Stream nodes.parquet to discover node count and key->id map.
    {
        let (headers, batches) = open_parquet_batches(nodes_path)?;
        let col_key = find_col(&headers, &["key", "id", "node_key"])
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "nodes.parquet missing required 'key' column"))?;
        let col_label = find_col(&headers, &["label", "type", "kind"]);
        let col_name = find_col(&headers, &["name", "display_name", "title"]);
        let attr_cols: Vec<(usize, String, bool)> = headers
            .iter()
            .enumerate()
            .filter(|&(i, _)| Some(i) != Some(col_key) && Some(i) != col_label && Some(i) != col_name)
            .map(|(i, h)| (i, h.clone(), is_string_col(cfg, h)))
            .collect();

        let mut row_no = 0usize;
        for batch_res in batches {
            let batch = batch_res
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("{}: {e}", nodes_path.display())))?;
            let key_arr = batch.column(col_key);
            let label_arr = col_label.map(|c| batch.column(c));
            let name_arr = col_name.map(|c| batch.column(c));

            for r in 0..batch.num_rows() {
                row_no += 1;
                let key_opt = cell_as_string(key_arr.as_ref(), r)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.parquet:{row_no}: {e}")))?;
                let key_raw = key_opt.unwrap_or_default();
                let key = key_raw.trim();
                if key.is_empty() {
                    return Err(io::Error::new(ErrorKind::InvalidData, format!("nodes.parquet:{row_no}: empty key")));
                }
                let lbl_raw = match label_arr {
                    Some(arr) => cell_as_string(arr.as_ref(), r)
                        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.parquet:{row_no}: {e}")))?
                        .unwrap_or_default(),
                    None => String::new(),
                };
                let lbl_name = if lbl_raw.trim().is_empty() { cfg.default_label.as_str() } else { lbl_raw.trim() };
                let lid = resolve_or_add_label(&mut schema, lbl_name, infer)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.parquet:{row_no}: {e}")))?;

                let name_raw = match name_arr {
                    Some(arr) => cell_as_string(arr.as_ref(), r)
                        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.parquet:{row_no}: {e}")))?
                        .unwrap_or_default(),
                    None => String::new(),
                };
                let name = name_raw.trim();

                let Some(node_id) = arena
                    .insert_if_absent(lid, key, name)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.parquet:{row_no}: {e}")))?
                else {
                    if cfg.dedup_nodes {
                        continue;
                    }
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("nodes.parquet:{row_no}: duplicate node '{lbl_name}:{key}'"),
                    ));
                };

                for (col_idx, attr_name, force_str) in &attr_cols {
                    if let Some(av) = cell_as_attr(batch.column(*col_idx).as_ref(), r, *force_str).map_err(|e| {
                        io::Error::new(ErrorKind::InvalidData, format!("nodes.parquet:{row_no} ({attr_name}): {e}"))
                    })? {
                        if is_node_code_col(attr_name)
                            && let Some(code) = attr_to_node_code(&av)
                        {
                            arena.set_hot_code(node_id, code);
                        } else if is_node_score_col(attr_name)
                            && let Some(score) = attr_to_node_score(&av)
                        {
                            arena.set_hot_score(node_id, score);
                        }
                        staged_na.push(node_id, attr_name, &av)?;
                    }
                }
            }
        }
    }

    let mut builder = ExternalCsrBuilder::new_with_staged_node_attrs(arena.len(), ext_cfg.clone(), staged_na)?;

    // 2. Stream edges.parquet directly into ExternalCsrBuilder (never holding full edge Vec in RAM).
    {
        let (headers, batches) = open_parquet_batches(edges_path)?;
        let col_src = find_col(&headers, &["src", "from", "source"])
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "edges.parquet missing required 'src' column"))?;
        let col_dst = find_col(&headers, &["dst", "to", "target"])
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "edges.parquet missing required 'dst' column"))?;
        let col_type = find_col(&headers, &["type", "edge_type", "rel", "relation"]);
        let col_weight = find_col(&headers, &["weight", "cost"]);
        let attr_cols: Vec<(usize, String, bool)> = headers
            .iter()
            .enumerate()
            .filter(|&(i, _)| {
                Some(i) != Some(col_src) && Some(i) != Some(col_dst) && Some(i) != col_type && Some(i) != col_weight
            })
            .map(|(i, h)| (i, h.clone(), is_string_col(cfg, h)))
            .collect();

        let mut row_no = 0usize;
        for batch_res in batches {
            let batch = batch_res
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("{}: {e}", edges_path.display())))?;
            let src_arr = batch.column(col_src);
            let dst_arr = batch.column(col_dst);
            let type_arr = col_type.map(|c| batch.column(c));
            let weight_arr = col_weight.map(|c| batch.column(c));

            for r in 0..batch.num_rows() {
                row_no += 1;
                let src_raw = cell_as_string(src_arr.as_ref(), r)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.parquet:{row_no}: {e}")))?
                    .unwrap_or_default();
                let dst_raw = cell_as_string(dst_arr.as_ref(), r)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.parquet:{row_no}: {e}")))?
                    .unwrap_or_default();
                let src_s = src_raw.trim();
                let dst_s = dst_raw.trim();

                let Some(u) = arena.resolve(src_s, &schema) else {
                    if cfg.skip_dangling {
                        continue;
                    }
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("edges.parquet:{row_no}: unknown source '{src_s}'"),
                    ));
                };
                let Some(v) = arena.resolve(dst_s, &schema) else {
                    if cfg.skip_dangling {
                        continue;
                    }
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("edges.parquet:{row_no}: unknown target '{dst_s}'"),
                    ));
                };
                if u == v {
                    continue;
                }

                let et_raw = match type_arr {
                    Some(arr) => cell_as_string(arr.as_ref(), r)
                        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.parquet:{row_no}: {e}")))?
                        .unwrap_or_default(),
                    None => String::new(),
                };
                let et_name = if et_raw.trim().is_empty() { cfg.default_edge_type.as_str() } else { et_raw.trim() };
                let et_id = resolve_or_add_edge_type(&mut schema, et_name, infer, cfg.default_weight)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.parquet:{row_no}: {e}")))?;

                let weight = match weight_arr {
                    Some(arr) => match cell_as_f64(arr.as_ref(), r)
                        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.parquet:{row_no}: {e}")))?
                    {
                        Some(w) => {
                            let w32 = w as f32;
                            if !w.is_finite() || w <= 0.0 || !w32.is_finite() || w32 <= 0.0 {
                                return Err(io::Error::new(
                                    ErrorKind::InvalidData,
                                    format!("edges.parquet:{row_no}: invalid weight {w}"),
                                ));
                            }
                            Some(w32)
                        }
                        None => None,
                    },
                    None => None,
                };

                let mut row_ts = None;
                let mut row_amt = None;
                for (col_idx, attr_name, force_str) in &attr_cols {
                    if let Some(av) = cell_as_attr(batch.column(*col_idx).as_ref(), r, *force_str).map_err(|e| {
                        io::Error::new(ErrorKind::InvalidData, format!("edges.parquet:{row_no} ({attr_name}): {e}"))
                    })? {
                        if is_timestamp_col(attr_name)
                            && let Some(ts) = attr_to_timestamp(&av)
                        {
                            row_ts = Some(ts);
                        } else if is_amount_col(attr_name)
                            && let Some(amt) = attr_to_amount(&av)
                        {
                            row_amt = Some(amt);
                        }
                        builder.push_edge_attr(u, v, et_id, attr_name, &av)?;
                    }
                }
                builder.push_edge(u, v, et_id, weight, row_ts, row_amt)?;
            }
        }
    }

    ensure_default_profile(&mut schema)?;
    builder.finish_to_file(out_path, &schema, arena, cfg.dataset.clone())
}

/// Stream an edge-list-only `edges.parquet` file, auto-discovering nodes from `src`/`dst`.
pub fn import_edges_only_parquet(
    edges_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
) -> io::Result<Snapshot> {
    let infer = schema.is_none();
    let mut schema = schema.unwrap_or_else(|| Schema::new(0.5));
    let mut arena = NodeArena::new();
    let mut edges: Vec<(NodeId, NodeId, EdgeTypeId, Option<f32>)> = Vec::new();
    let mut edge_ts: Vec<i64> = Vec::new();
    let mut edge_amt: Vec<f64> = Vec::new();
    let mut edge_attrs = EdgeAttrsBuilder::new();

    stream_parquet_edges(
        edges_path,
        &mut arena,
        &mut schema,
        infer,
        cfg,
        true,
        &mut edges,
        &mut edge_ts,
        &mut edge_amt,
        &mut edge_attrs,
    )?;
    arena.drop_lookup_index();

    ensure_default_profile(&mut schema)?;
    Ok(arena.build_snapshot_with_hot_cols(
        schema,
        edges,
        (!edge_ts.is_empty()).then_some(edge_ts),
        (!edge_amt.is_empty()).then_some(edge_amt),
        NodeAttrsBuilder::new(),
        edge_attrs,
        cfg.dataset.clone(),
    ))
}

#[allow(clippy::too_many_lines)]
fn stream_parquet_edges(
    edges_path: &Path,
    arena: &mut NodeArena,
    schema: &mut Schema,
    infer: bool,
    cfg: &CsvImportConfig,
    auto_create_nodes: bool,
    edges: &mut Vec<(NodeId, NodeId, EdgeTypeId, Option<f32>)>,
    edge_ts: &mut Vec<i64>,
    edge_amt: &mut Vec<f64>,
    edge_attrs: &mut EdgeAttrsBuilder,
) -> io::Result<()> {
    let (headers, batches) = open_parquet_batches(edges_path)?;
    let col_src = find_col(&headers, &["src", "from", "source"])
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "edges.parquet missing required 'src' column"))?;
    let col_dst = find_col(&headers, &["dst", "to", "target"])
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "edges.parquet missing required 'dst' column"))?;
    let col_type = find_col(&headers, &["type", "edge_type", "rel", "relation"]);
    let col_weight = find_col(&headers, &["weight", "cost"]);
    let attr_cols: Vec<(usize, String, bool)> = headers
        .iter()
        .enumerate()
        .filter(|&(i, _)| {
            Some(i) != Some(col_src) && Some(i) != Some(col_dst) && Some(i) != col_type && Some(i) != col_weight
        })
        .map(|(i, h)| (i, h.clone(), is_string_col(cfg, h)))
        .collect();

    let mut row_no = 0usize;
    for batch_res in batches {
        let batch =
            batch_res.map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("{}: {e}", edges_path.display())))?;
        let src_arr = batch.column(col_src);
        let dst_arr = batch.column(col_dst);
        let type_arr = col_type.map(|c| batch.column(c));
        let weight_arr = col_weight.map(|c| batch.column(c));

        for r in 0..batch.num_rows() {
            row_no += 1;
            let src_raw = cell_as_string(src_arr.as_ref(), r)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.parquet:{row_no}: {e}")))?
                .unwrap_or_default();
            let dst_raw = cell_as_string(dst_arr.as_ref(), r)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.parquet:{row_no}: {e}")))?
                .unwrap_or_default();
            let src_s = src_raw.trim();
            let dst_s = dst_raw.trim();

            let (u, v) = if auto_create_nodes {
                let u = arena
                    .resolve_or_insert(src_s, schema, infer, &cfg.default_label)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.parquet:{row_no}: {e}")))?;
                let v = arena
                    .resolve_or_insert(dst_s, schema, infer, &cfg.default_label)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.parquet:{row_no}: {e}")))?;
                (u, v)
            } else {
                let Some(u) = arena.resolve(src_s, schema) else {
                    if cfg.skip_dangling {
                        continue;
                    }
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("edges.parquet:{row_no}: unknown source '{src_s}'"),
                    ));
                };
                let Some(v) = arena.resolve(dst_s, schema) else {
                    if cfg.skip_dangling {
                        continue;
                    }
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("edges.parquet:{row_no}: unknown target '{dst_s}'"),
                    ));
                };
                (u, v)
            };

            if u == v {
                continue;
            }

            let et_raw = match type_arr {
                Some(arr) => cell_as_string(arr.as_ref(), r)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.parquet:{row_no}: {e}")))?
                    .unwrap_or_default(),
                None => String::new(),
            };
            let et_name = if et_raw.trim().is_empty() { cfg.default_edge_type.as_str() } else { et_raw.trim() };
            let et_id = resolve_or_add_edge_type(schema, et_name, infer, cfg.default_weight)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.parquet:{row_no}: {e}")))?;

            let weight = match weight_arr {
                Some(arr) => match cell_as_f64(arr.as_ref(), r)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.parquet:{row_no}: {e}")))?
                {
                    Some(w) => {
                        let w32 = w as f32;
                        if !w.is_finite() || w <= 0.0 || !w32.is_finite() || w32 <= 0.0 {
                            return Err(io::Error::new(
                                ErrorKind::InvalidData,
                                format!("edges.parquet:{row_no}: invalid weight {w}"),
                            ));
                        }
                        Some(w32)
                    }
                    None => None,
                },
                None => None,
            };

            edges.push((u, v, et_id, weight));
            let mut row_ts = MISSING_TIMESTAMP;
            let mut row_amt = MISSING_AMOUNT;

            for (col_idx, attr_name, force_str) in &attr_cols {
                if let Some(av) = cell_as_attr(batch.column(*col_idx).as_ref(), r, *force_str).map_err(|e| {
                    io::Error::new(ErrorKind::InvalidData, format!("edges.parquet:{row_no} ({attr_name}): {e}"))
                })? {
                    if is_timestamp_col(attr_name)
                        && let Some(ts) = attr_to_timestamp(&av)
                    {
                        row_ts = ts;
                    } else if is_amount_col(attr_name)
                        && let Some(amt) = attr_to_amount(&av)
                    {
                        row_amt = amt;
                    }
                    edge_attrs.push(u, v, et_id, attr_name, &av);
                }
            }
            if row_ts != MISSING_TIMESTAMP {
                if edge_ts.len() + 1 < edges.len() {
                    edge_ts.resize(edges.len() - 1, MISSING_TIMESTAMP);
                }
                edge_ts.push(row_ts);
            } else if !edge_ts.is_empty() {
                edge_ts.push(MISSING_TIMESTAMP);
            }
            if row_amt.is_finite() {
                if edge_amt.len() + 1 < edges.len() {
                    edge_amt.resize(edges.len() - 1, MISSING_AMOUNT);
                }
                edge_amt.push(row_amt);
            } else if !edge_amt.is_empty() {
                edge_amt.push(MISSING_AMOUNT);
            }
        }
    }

    Ok(())
}
