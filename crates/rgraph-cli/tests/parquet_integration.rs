#![cfg(feature = "parquet")]
#![expect(clippy::expect_used, reason = "integration test helpers panic loudly on setup failures")]

use std::fs::{self, File};
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use arrow_array::array::{
    BooleanArray, DictionaryArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, LargeStringArray,
    StringArray, StringViewArray, TimestampMillisecondArray, UInt8Array,
};
use arrow_array::types::Int32Type;
use arrow_schema::{DataType, Field, Schema as ArrowSchema, TimeUnit};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;

use rgraph_core::attrs::AttrValue;
use rgraph_core::pack::open_snapshot_verified;

fn rgraph_bin() -> &'static str {
    env!("CARGO_BIN_EXE_rgraph")
}

fn temp_dir(name: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(1);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("rgraph_parquet_test_{}_{}_{seq}", std::process::id(), name));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn write_parquet_batch(path: &std::path::Path, batch: &RecordBatch) {
    let file = File::create(path).expect("create parquet file");
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).expect("create arrow writer");
    writer.write(batch).expect("write record batch");
    writer.close().expect("close parquet writer");
}

#[test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn cli_parquet_full_and_edges_only_import_roundtrip() {
    let dir = temp_dir("full_and_edges");

    // 1. Build nodes.parquet exercising Utf8, LargeUtf8, Utf8View, Int64, Int32, Float64, Float32, Boolean,
    // nulls, duplicate row (for --dedup-nodes), and numeric string-col coercion (for --string-cols).
    let nodes_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("label", DataType::LargeUtf8, false),
        Field::new("name", DataType::Utf8View, true),
        Field::new("tax_code", DataType::Int64, true),
        Field::new("age", DataType::Int32, true),
        Field::new("score", DataType::Float64, true),
        Field::new("ratio", DataType::Float32, true),
        Field::new("active", DataType::Boolean, true),
    ]));
    let nodes_batch = RecordBatch::try_new(
        nodes_schema,
        vec![
            Arc::new(StringArray::from(vec!["u1", "u2", "u2", "c1"])),
            Arc::new(LargeStringArray::from(vec!["Person", "Person", "Person", "Company"])),
            Arc::new(StringViewArray::from(vec![Some("Alice"), Some("Bob"), Some("Bob Dup"), Some("Acme")])),
            Arc::new(Int64Array::from(vec![Some(100_200_300), Some(400_500_600), Some(999), None])),
            Arc::new(Int32Array::from(vec![Some(31), Some(42), Some(99), None])),
            Arc::new(Float64Array::from(vec![Some(9.5), None, Some(1.0), Some(88.25)])),
            Arc::new(Float32Array::from(vec![Some(0.5), Some(0.25), Some(0.1), None])),
            Arc::new(BooleanArray::from(vec![Some(true), Some(false), Some(true), Some(true)])),
        ],
    )
    .expect("nodes batch");
    let nodes_pq = dir.join("nodes.parquet");
    write_parquet_batch(&nodes_pq, &nodes_batch);

    // 2. Build edges.parquet including a dangling edge (for --skip-dangling), explicit float32 weights,
    // and typed edge attributes.
    let edges_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("src", DataType::Utf8View, false),
        Field::new("dst", DataType::LargeUtf8, false),
        Field::new("type", DataType::Utf8, false),
        Field::new("weight", DataType::Float32, true),
        Field::new("amount", DataType::Int64, true),
        Field::new("verified", DataType::Boolean, true),
    ]));
    let edges_batch = RecordBatch::try_new(
        edges_schema,
        vec![
            Arc::new(StringViewArray::from(vec!["Person:u1", "Person:u2", "Person:u1"])),
            Arc::new(LargeStringArray::from(vec!["Person:u2", "Company:c1", "Person:missing"])),
            Arc::new(StringArray::from(vec!["KNOWS", "WORKS_AT", "KNOWS"])),
            Arc::new(Float32Array::from(vec![Some(0.75), None, Some(1.0)])),
            Arc::new(Int64Array::from(vec![Some(5_000), Some(12_000), Some(99)])),
            Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
        ],
    )
    .expect("edges batch");
    let edges_pq = dir.join("edges.parquet");
    write_parquet_batch(&edges_pq, &edges_batch);

    let full_snap = dir.join("full.rgraph");
    let imp = Command::new(rgraph_bin())
        .args([
            "import",
            "--nodes",
            nodes_pq.to_str().unwrap(),
            "--edges",
            edges_pq.to_str().unwrap(),
            "--string-cols",
            "tax_code",
            "--dedup-nodes",
            "--skip-dangling",
            "--dataset",
            "pq-full",
            "--out",
            full_snap.to_str().unwrap(),
        ])
        .output()
        .expect("run parquet full import");
    assert!(imp.status.success(), "parquet full import failed: {}", String::from_utf8_lossy(&imp.stderr));

    // Verify snapshot integrity, CRC32C checksum, sorted CSR, and typed attributes.
    let snap = open_snapshot_verified(&full_snap, true).expect("open verified full snapshot");
    assert_eq!(snap.provenance.node_count, 3);
    assert_eq!(snap.provenance.edge_count, 2);
    assert!(snap.graph.is_sorted_csr());
    let u1 = snap.resolve_ref("Person:u1").expect("u1");
    let u2 = snap.resolve_ref("Person:u2").expect("u2");
    let c1 = snap.resolve_ref("Company:c1").expect("c1");
    assert_eq!(snap.name_of(u1), "Alice");
    assert_eq!(snap.name_of(u2), "Bob"); // first occurrence kept by --dedup-nodes
    assert_eq!(snap.node_attrs.get(u1, "tax_code"), Some(AttrValue::String("100200300".into())));
    assert_eq!(snap.node_attrs.get(u1, "age"), Some(AttrValue::Int(31)));
    assert_eq!(snap.node_attrs.get(u1, "score"), Some(AttrValue::Float(9.5)));
    assert_eq!(snap.node_attrs.get(u1, "ratio"), Some(AttrValue::Float(0.5)));
    assert_eq!(snap.node_attrs.get(u1, "active"), Some(AttrValue::Bool(true)));
    assert_eq!(snap.node_attrs.get(c1, "score"), Some(AttrValue::Float(88.25)));

    let knows_id = snap.schema.edge_type_by_name("KNOWS").expect("KNOWS");
    assert_eq!(snap.edge_attrs.get(u1, u2, knows_id, "amount"), Some(AttrValue::Int(5_000)));
    assert_eq!(snap.edge_attrs.get(u1, u2, knows_id, "verified"), Some(AttrValue::Bool(true)));
    // Hot CSR-aligned columns populated directly from Parquet (`score` and `amount`).
    assert!(snap.graph.has_node_hot_scores());
    assert!((snap.graph.node_hot_score(u1).unwrap() - 9.5).abs() < 1e-5);
    assert_eq!(snap.graph.node_hot_score(u2), None);
    assert!((snap.graph.node_hot_score(c1).unwrap() - 88.25).abs() < 1e-5);
    assert!(snap.graph.has_arc_amounts());
    let arc_u1_u2 = snap.graph.find_arc_exact(u1, u2, knows_id, true).expect("arc u1->u2");
    assert_eq!(snap.graph.arc_amount(arc_u1_u2), Some(5_000.0));
    drop(snap);

    // Query path via CLI to confirm end-to-end usability and predicate pushdown (`--min-amount`).
    let path_out = Command::new(rgraph_bin())
        .args(["path", full_snap.to_str().unwrap(), "Person:u1", "Company:c1", "--min-amount", "4000", "--json"])
        .output()
        .expect("run path on parquet snapshot");
    assert!(path_out.status.success(), "path stderr: {}", String::from_utf8_lossy(&path_out.stderr));
    let ptxt = String::from_utf8_lossy(&path_out.stdout);
    assert!(ptxt.contains("\"found\":true"), "expected path found: {ptxt}");
    assert!(ptxt.contains("\"hops\":2"), "expected 2 hops: {ptxt}");

    let filtered_out = Command::new(rgraph_bin())
        .args(["path", full_snap.to_str().unwrap(), "Person:u1", "Company:c1", "--min-amount", "6000", "--json"])
        .output()
        .expect("run filtered path on parquet snapshot");
    assert!(filtered_out.status.success());
    let ftxt = String::from_utf8_lossy(&filtered_out.stdout);
    assert!(ftxt.contains("\"found\":false"), "expected path filtered out by --min-amount: {ftxt}");

    // 3. Edge-list-only Parquet import with integer src/dst IDs and native Arrow Timestamp column.
    let eo_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("src", DataType::Int64, false),
        Field::new("dst", DataType::Int64, false),
        Field::new("type", DataType::Utf8, false),
        Field::new("weight", DataType::Float64, false),
        Field::new("timestamp", DataType::Timestamp(TimeUnit::Millisecond, None), false),
    ]));
    let eo_batch = RecordBatch::try_new(
        eo_schema,
        vec![
            Arc::new(Int64Array::from(vec![10, 20])),
            Arc::new(Int64Array::from(vec![20, 30])),
            Arc::new(StringArray::from(vec!["LINK", "LINK"])),
            Arc::new(Float64Array::from(vec![1.5, 2.5])),
            Arc::new(TimestampMillisecondArray::from(vec![1_700_000_100_000i64, 1_700_000_250_000])),
        ],
    )
    .expect("edges-only batch");
    let eo_pq = dir.join("edges_only.parquet");
    write_parquet_batch(&eo_pq, &eo_batch);

    let eo_snap = dir.join("edges_only.rgraph");
    let imp_eo = Command::new(rgraph_bin())
        .args(["import", "--format", "parquet", "--edges", eo_pq.to_str().unwrap(), "--out", eo_snap.to_str().unwrap()])
        .output()
        .expect("run parquet edges-only import");
    assert!(imp_eo.status.success(), "edges-only parquet failed: {}", String::from_utf8_lossy(&imp_eo.stderr));

    let eo_loaded = open_snapshot_verified(&eo_snap, true).expect("open verified edges-only snapshot");
    assert_eq!(eo_loaded.provenance.node_count, 3);
    assert_eq!(eo_loaded.provenance.edge_count, 2);
    let n10 = eo_loaded.resolve_ref("10").unwrap();
    let n20 = eo_loaded.resolve_ref("20").unwrap();
    let link_et = eo_loaded.schema.edge_type_by_name("LINK").unwrap();
    assert!(eo_loaded.graph.has_arc_timestamps());
    let arc_10_20 = eo_loaded.graph.find_arc_exact(n10, n20, link_et, true).expect("arc 10->20");
    assert_eq!(eo_loaded.graph.arc_timestamp(arc_10_20), Some(1_700_000_100));
    assert!(eo_loaded.resolve_ref("30").is_some());

    drop(eo_loaded);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn cli_parquet_multi_row_group_dictionary_narrow_ints_and_invalid_weight() {
    let dir = temp_dir("multi_rg_dict");

    // Multi-row-group nodes.parquet with Dictionary<Int32, Utf8> label, Int16, and UInt8 columns.
    let nodes_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("label", DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)), false),
        Field::new("tier", DataType::Int16, true),
        Field::new("flags", DataType::UInt8, true),
    ]));
    let label_dict: DictionaryArray<Int32Type> = ["Account", "Account", "Merchant"].into_iter().collect();
    let batch1 = RecordBatch::try_new(
        Arc::clone(&nodes_schema),
        vec![
            Arc::new(StringArray::from(vec!["a1", "a2", "m1"])),
            Arc::new(label_dict),
            Arc::new(Int16Array::from(vec![Some(1), Some(2), None])),
            Arc::new(UInt8Array::from(vec![Some(7), None, Some(255)])),
        ],
    )
    .expect("nodes batch 1");
    let label_dict2: DictionaryArray<Int32Type> = ["Merchant", "Account"].into_iter().collect();
    let batch2 = RecordBatch::try_new(
        Arc::clone(&nodes_schema),
        vec![
            Arc::new(StringArray::from(vec!["m2", "a3"])),
            Arc::new(label_dict2),
            Arc::new(Int16Array::from(vec![Some(-3), Some(4)])),
            Arc::new(UInt8Array::from(vec![Some(1), Some(2)])),
        ],
    )
    .expect("nodes batch 2");

    let nodes_pq = dir.join("nodes_rg.parquet");
    let props = WriterProperties::builder().set_max_row_group_row_count(Some(2)).build();
    let mut writer =
        ArrowWriter::try_new(File::create(&nodes_pq).unwrap(), nodes_schema, Some(props)).expect("nodes writer");
    writer.write(&batch1).unwrap();
    writer.write(&batch2).unwrap();
    writer.close().unwrap();

    let edges_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("src", DataType::Utf8, false),
        Field::new("dst", DataType::Utf8, false),
        Field::new("type", DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)), false),
        Field::new("weight", DataType::Float64, true),
    ]));
    let rel_dict: DictionaryArray<Int32Type> = ["PAYS", "PAYS"].into_iter().collect();
    let e_batch = RecordBatch::try_new(
        Arc::clone(&edges_schema),
        vec![
            Arc::new(StringArray::from(vec!["a1", "m1"])),
            Arc::new(StringArray::from(vec!["m1", "a3"])),
            Arc::new(rel_dict),
            Arc::new(Float64Array::from(vec![Some(1.25), Some(2.5)])),
        ],
    )
    .expect("edges batch");
    let edges_pq = dir.join("edges_rg.parquet");
    write_parquet_batch(&edges_pq, &e_batch);

    let out_snap = dir.join("rg.rgraph");
    let imp = Command::new(rgraph_bin())
        .args([
            "import",
            "--nodes",
            nodes_pq.to_str().unwrap(),
            "--edges",
            edges_pq.to_str().unwrap(),
            "--out",
            out_snap.to_str().unwrap(),
        ])
        .output()
        .expect("import multi-rg");
    assert!(imp.status.success(), "stderr: {}", String::from_utf8_lossy(&imp.stderr));
    let snap = open_snapshot_verified(&out_snap, true).expect("open verified multi-rg");
    assert_eq!(snap.provenance.node_count, 5);
    assert_eq!(snap.provenance.edge_count, 2);
    let a1 = snap.resolve_ref("Account:a1").expect("Account:a1");
    let m2 = snap.resolve_ref("Merchant:m2").expect("Merchant:m2");
    assert_eq!(snap.node_attrs.get(a1, "tier"), Some(AttrValue::Int(1)));
    assert_eq!(snap.node_attrs.get(a1, "flags"), Some(AttrValue::Int(7)));
    assert_eq!(snap.node_attrs.get(m2, "tier"), Some(AttrValue::Int(-3)));
    drop(snap);

    // Same multi-row-group Parquet dataset imported via disk-spilling --external builder.
    let ext_snap = dir.join("multi_rg_ext.rgraph");
    let spill = dir.join("pq_spill");
    let imp_ext = Command::new(rgraph_bin())
        .args([
            "import",
            "--format",
            "parquet",
            "--nodes",
            nodes_pq.to_str().unwrap(),
            "--edges",
            edges_pq.to_str().unwrap(),
            "--out",
            ext_snap.to_str().unwrap(),
            "--external",
            "--spill-dir",
            spill.to_str().unwrap(),
            "--memory-budget-mb",
            "1",
            "--partitions",
            "2",
        ])
        .output()
        .expect("import multi-rg external");
    assert!(imp_ext.status.success(), "stderr: {}", String::from_utf8_lossy(&imp_ext.stderr));
    let esnap = open_snapshot_verified(&ext_snap, true).expect("open verified external multi-rg");
    assert_eq!(esnap.provenance.node_count, 5);
    assert_eq!(esnap.provenance.edge_count, 2);
    assert!(esnap.has_label_index());
    let ext_acct1 = esnap.resolve_ref("Account:a1").expect("Account:a1");
    let ext_merch2 = esnap.resolve_ref("Merchant:m2").expect("Merchant:m2");
    assert_eq!(esnap.node_attrs.get(ext_acct1, "tier"), Some(AttrValue::Int(1)));
    assert_eq!(esnap.node_attrs.get(ext_acct1, "flags"), Some(AttrValue::Int(7)));
    assert_eq!(esnap.node_attrs.get(ext_merch2, "tier"), Some(AttrValue::Int(-3)));
    drop(esnap);

    // NaN weight in Parquet must be rejected with non-zero exit code.
    let bad_rel: DictionaryArray<Int32Type> = ["PAYS"].into_iter().collect();
    let bad_edges = RecordBatch::try_new(
        edges_schema,
        vec![
            Arc::new(StringArray::from(vec!["a1"])),
            Arc::new(StringArray::from(vec!["m1"])),
            Arc::new(bad_rel),
            Arc::new(Float64Array::from(vec![Some(f64::NAN)])),
        ],
    )
    .expect("bad edges batch");
    let bad_pq = dir.join("bad_edges.parquet");
    write_parquet_batch(&bad_pq, &bad_edges);
    let bad_out = dir.join("bad.rgraph");
    let bad_imp = Command::new(rgraph_bin())
        .args(["import", "--edges", bad_pq.to_str().unwrap(), "--out", bad_out.to_str().unwrap()])
        .output()
        .expect("import bad weight");
    assert!(!bad_imp.status.success(), "NaN weight should fail");
    assert!(
        String::from_utf8_lossy(&bad_imp.stderr).contains("invalid weight"),
        "stderr: {}",
        String::from_utf8_lossy(&bad_imp.stderr)
    );

    let _ = fs::remove_dir_all(&dir);
}
