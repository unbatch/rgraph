use std::fs;

use super::*;
use crate::attrs::AttrValue;
use crate::ingest::{CsvImportConfig, IdMode, NodeArena, import_csv, import_jsonl};
use crate::pack::{ChecksumAlgo, PackOptions, SectionKind, inspect_snapshot, open_snapshot_verified};
use crate::query::PairQuery;
use crate::schema::{Direction, Schema};
use crate::search::Searcher;

#[test]
fn chunked_string_dict_spills_deduplicates_and_remaps_across_runs() {
    let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("spill dir");
    // Tiny 1 KiB chunk limit forces many disk spill runs!
    let mut dict = ChunkedStringDictBuilder::new(dir.path().to_path_buf(), "test", 1024);
    let mut refs = Vec::new();
    let mut expected = Vec::new();
    for i in 0..300 {
        let s = format!("repeated_string_value_{:02}", i % 40);
        refs.push(dict.intern(&s).expect("intern"));
        expected.push(s);
    }
    let fin = dict
        .finish(dir.path().join("blob.bin"), dir.path().join("off.bin"), ChecksumAlgo::Crc32c)
        .expect("finish dict");
    assert!(fin.spill_runs >= 2, "expected multiple spill runs, got {}", fin.spill_runs);
    assert_eq!(fin.unique_count, 40);

    let blob = fs::read(&fin.blob_path).expect("read blob");
    let off_raw = fs::read(&fin.off_path).expect("read off");
    let off: Vec<u64> = off_raw.as_chunks::<8>().0.iter().map(|&c| u64::from_le_bytes(c)).collect();
    assert_eq!(off.len(), 41);

    for (r, exp) in refs.into_iter().zip(expected) {
        let gid = fin.resolve(r) as usize;
        let lo = usize::try_from(off[gid]).unwrap();
        let hi = usize::try_from(off[gid + 1]).unwrap();
        let got = std::str::from_utf8(&blob[lo..hi]).unwrap();
        assert_eq!(got, exp);
    }
}

#[test]
#[expect(clippy::too_many_lines, reason = "integration test builds synthetic CSV/JSONL fixtures inline")]
fn external_csv_and_jsonl_builders_match_in_memory_snapshots_under_forced_spilling() {
    use std::fmt::Write as _;

    let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");
    let nodes_csv = dir.path().join("nodes.csv");
    let edges_csv = dir.path().join("edges.csv");
    let nodes_jsonl = dir.path().join("nodes.jsonl");
    let edges_jsonl = dir.path().join("edges.jsonl");

    let mut nc = String::from("key,label,name,jurisdiction_code,risk_score,country\n");
    let mut nj = String::new();
    for i in 0..200u32 {
        let lbl = if i % 3 == 0 { "Company" } else { "Person" };
        let code = (i % 5) + 1;
        let score = (f64::from(i % 10) + 1.0) / 10.0;
        let country = if i % 2 == 0 { "US" } else { "DE" };
        let _ = writeln!(nc, "k{i},{lbl},Name {i},{code},{score:.2},{country}");
        let _ = writeln!(
            nj,
            "{{\"key\":\"k{i}\",\"label\":\"{lbl}\",\"name\":\"Name {i}\",\"jurisdiction_code\":{code},\"risk_score\":{score:.2},\"country\":\"{country}\"}}"
        );
    }
    fs::write(&nodes_csv, nc).unwrap();
    fs::write(&nodes_jsonl, nj).unwrap();

    let mut ec = String::from("src,dst,type,weight,timestamp,amount,note\n");
    let mut ej = String::new();
    for i in 0..199u32 {
        let et = if i % 2 == 0 { "WIRE" } else { "OWNS" };
        let w = 1.0 + f64::from(i % 4) * 0.5;
        let ts = 1_700_000_000i64 + i64::from(i) * 100;
        let amt = 100.0 + f64::from(i) * 10.0;
        let note = format!("memo_{}", i % 15);
        let _ = writeln!(ec, "k{i},k{},{et},{w:.2},{ts},{amt:.2},{note}", i + 1);
        let _ = writeln!(
            ej,
            "{{\"src\":\"k{i}\",\"dst\":\"k{}\",\"type\":\"{et}\",\"weight\":{w:.2},\"timestamp\":{ts},\"amount\":{amt:.2},\"note\":\"{note}\"}}",
            i + 1
        );
        // Add cross edges so nodes have higher degree and multi-partition runs.
        let target = (i * 37 + 13) % 200;
        if target != i {
            let _ = writeln!(ec, "k{i},k{target},WIRE,2.50,{ts},{amt:.2},cross_{}", i % 10);
            let _ = writeln!(
                ej,
                "{{\"src\":\"k{i}\",\"dst\":\"k{target}\",\"type\":\"WIRE\",\"weight\":2.50,\"timestamp\":{ts},\"amount\":{amt:.2},\"note\":\"cross_{}\"}}",
                i % 10
            );
        }
    }
    // Include a self-loop to verify it is stripped identically.
    ec.push_str("k0,k0,WIRE,1.0,1700000000,10.0,self\n");
    ej.push_str("{\"src\":\"k0\",\"dst\":\"k0\",\"type\":\"WIRE\",\"weight\":1.0,\"timestamp\":1700000000,\"amount\":10.0,\"note\":\"self\"}\n");
    fs::write(&edges_csv, ec).unwrap();
    fs::write(&edges_jsonl, ej).unwrap();

    let cfg = CsvImportConfig { dataset: "ext-test".into(), ..CsvImportConfig::default() };
    let mem_snap = import_csv(&nodes_csv, &edges_csv, None, &cfg).expect("in-memory csv");

    // Force tiny 64 KiB budget + 8 partitions so multiple arc & dict runs spill to disk!
    let ext_cfg = ExternalBuildConfig::default()
        .with_spill_dir(dir.path())
        .with_memory_budget_bytes(64 * 1024)
        .with_partitions(8);
    let out_csv = dir.path().join("ext_csv.rgraph");
    let stats_csv = external_import_csv(&nodes_csv, &edges_csv, &out_csv, None, &cfg, &ext_cfg).expect("external csv");
    assert!(stats_csv.arc_spill_runs >= 8, "expected multi-partition spill runs, got {}", stats_csv.arc_spill_runs);
    assert_eq!(stats_csv.node_count, mem_snap.provenance.node_count);
    assert_eq!(stats_csv.edge_count, mem_snap.provenance.edge_count);

    let info = inspect_snapshot(&out_csv, true).expect("inspect ext csv");
    assert_eq!(info.format_version, 1);
    assert!(info.sorted_csr);
    assert!(info.header_checksum.is_some());
    assert!(info.has_label_index);

    let ext_snap = open_snapshot_verified(&out_csv, true).expect("open ext csv");
    assert_eq!(ext_snap.owned_bytes(), 0);
    assert_eq!(ext_snap.graph.node_count(), mem_snap.graph.node_count());
    assert_eq!(ext_snap.graph.arc_count(), mem_snap.graph.arc_count());

    // Exact node-by-node, arc-by-arc, hot-column, and attribute parity!
    for u in 0..mem_snap.provenance.node_count {
        assert_eq!(ext_snap.key_of(u), mem_snap.key_of(u));
        assert_eq!(ext_snap.name_of(u), mem_snap.name_of(u));
        assert_eq!(ext_snap.graph.label(u), mem_snap.graph.label(u));
        assert_eq!(ext_snap.graph.degree(u), mem_snap.graph.degree(u));
        assert_eq!(ext_snap.graph.node_hot_code(u), mem_snap.graph.node_hot_code(u));
        assert_eq!(ext_snap.graph.node_hot_score(u), mem_snap.graph.node_hot_score(u));
        assert_eq!(ext_snap.node_attrs.get(u, "country"), mem_snap.node_attrs.get(u, "country"));
        let r_mem = mem_snap.graph.arcs(u);
        let r_ext = ext_snap.graph.arcs(u);
        assert_eq!(r_mem.len(), r_ext.len());
        for (am, ae) in r_mem.zip(r_ext) {
            assert_eq!(ext_snap.graph.arc_target(ae), mem_snap.graph.arc_target(am));
            assert_eq!(ext_snap.graph.arc_type(ae), mem_snap.graph.arc_type(am));
            assert_eq!(ext_snap.graph.arc_forward(ae), mem_snap.graph.arc_forward(am));
            assert_eq!(ext_snap.graph.arc_timestamp(ae), mem_snap.graph.arc_timestamp(am));
            assert_eq!(ext_snap.graph.arc_amount(ae), mem_snap.graph.arc_amount(am));
        }
    }
    assert_eq!(
        ext_snap.edge_attrs.get(0, 1, ext_snap.schema.edge_type_by_name("WIRE").unwrap(), "note"),
        mem_snap.edge_attrs.get(0, 1, mem_snap.schema.edge_type_by_name("WIRE").unwrap(), "note"),
    );

    // Shortest-path query parity.
    let mut sc1 = Searcher::new(mem_snap.graph.node_count());
    let mut sc2 = Searcher::new(ext_snap.graph.node_count());
    let v1 = mem_snap.graph.view(mem_snap.schema.all_edge_types_mask(), 1000, Direction::Outgoing);
    let v2 = ext_snap.graph.view(ext_snap.schema.all_edge_types_mask(), 1000, Direction::Outgoing);
    let (p1, _) = PairQuery::new(0, 199).max_hops(12).cost_cap(500.0).run(&mut sc1, v1);
    let (p2, _) = PairQuery::new(0, 199).max_hops(12).cost_cap(500.0).run(&mut sc2, v2);
    assert_eq!(p1.unwrap().nodes, p2.unwrap().nodes);

    // JSONL external import parity too.
    let mem_jsonl = import_jsonl(&nodes_jsonl, &edges_jsonl, None, &cfg).expect("in-memory jsonl");
    let out_jsonl = dir.path().join("ext_jsonl.rgraph");
    let stats_jsonl =
        external_import_jsonl(&nodes_jsonl, &edges_jsonl, &out_jsonl, None, &cfg, &ext_cfg).expect("external jsonl");
    assert_eq!(stats_jsonl.node_count, mem_jsonl.provenance.node_count);
    assert_eq!(stats_jsonl.edge_count, mem_jsonl.provenance.edge_count);
    let ext_jsonl = open_snapshot_verified(&out_jsonl, true).expect("open ext jsonl");
    assert_eq!(ext_jsonl.graph.arc_count(), mem_jsonl.graph.arc_count());
}

#[test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn multipass_bounded_fanin_merge_handles_over_64_runs_parallel_edges_and_empty_graph() {
    let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");

    // 1. Force > 80 dict runs (> MAX_MERGE_FANIN = 64) to exercise multi-pass dict merge!
    let mut dict = ChunkedStringDictBuilder::new(dir.path().to_path_buf(), "mp", 1024);
    let mut refs = Vec::new();
    let mut expected = Vec::new();
    for i in 0..2_500usize {
        let s = format!("multipass_long_payload_value_{:04}_padding_0123456789abcdef", i % 120);
        refs.push(dict.intern(&s).expect("intern"));
        expected.push(s);
    }
    let fin = dict
        .finish(dir.path().join("mp_blob.bin"), dir.path().join("mp_off.bin"), ChecksumAlgo::Crc32c)
        .expect("finish multipass dict");
    assert!(fin.spill_runs > MAX_MERGE_FANIN, "expected > {} dict runs, got {}", MAX_MERGE_FANIN, fin.spill_runs);
    assert_eq!(fin.unique_count, 120);
    let blob = fs::read(&fin.blob_path).unwrap();
    let off_raw = fs::read(&fin.off_path).unwrap();
    let off: Vec<u64> = off_raw.as_chunks::<8>().0.iter().map(|&c| u64::from_le_bytes(c)).collect();
    for (r, exp) in refs.into_iter().zip(expected) {
        let gid = fin.resolve(r) as usize;
        let lo = usize::try_from(off[gid]).unwrap();
        let hi = usize::try_from(off[gid + 1]).unwrap();
        assert_eq!(std::str::from_utf8(&blob[lo..hi]).unwrap(), exp);
    }

    // 2. Force > 64 CSR arc runs in a SINGLE partition + > 64 attr runs + parallel edges + duplicate attr overwrite!
    let mut schema = Schema::new(0.0);
    let lbl = schema.add_label("Acc", false).unwrap();
    let wire = schema.add_edge_type("WIRE", 1.0, true).unwrap();
    let mut arena = NodeArena::new();
    for i in 0..50u32 {
        arena.insert(lbl, &format!("n{i}"), "").unwrap();
    }
    let cfg = ExternalBuildConfig::default()
        .with_spill_dir(dir.path())
        .with_memory_budget_bytes(MIN_MEMORY_BUDGET_BYTES)
        .with_partitions(1);
    let mut builder = ExternalCsrBuilder::new(arena.len(), cfg).expect("builder");

    // Push 40,000 directed edges (= 80,000 arcs) -> with 32 KiB arc budget (~800 arcs/run) -> ~100 runs in partition 0!
    for i in 0..40_000u32 {
        let u = i % 50;
        let v = (i * 7 + 1) % 50;
        if u != v {
            builder
                .push_edge(
                    u,
                    v,
                    wire,
                    Some(1.0 + f32::from((i % 5) as u8)),
                    Some(1_000 + i64::from(i)),
                    Some(f64::from(i)),
                )
                .unwrap();
        }
    }
    // Push parallel edge (0 -> 1) twice with different timestamps + duplicate attr rows (last-write-wins!).
    builder.push_edge(0, 1, wire, Some(2.0), Some(9_000_001), Some(111.0)).unwrap();
    builder.push_edge(0, 1, wire, Some(3.0), Some(9_000_002), Some(222.0)).unwrap();
    for r in 0..20_000u32 {
        let nid = r % 50;
        builder.push_node_attr(nid, "tag", &AttrValue::String(format!("v_{r}_long_value_padding_0123456789"))).unwrap();
        if r < 15_000 {
            builder
                .push_edge_attr(0, 1, wire, "memo", &AttrValue::String(format!("e_{r}_long_value_padding_0123456789")))
                .unwrap();
        }
    }
    builder.push_node_attr(0, "tag", &AttrValue::String("final_node_val".into())).unwrap();
    builder.push_edge_attr(0, 1, wire, "memo", &AttrValue::String("final_edge_val".into())).unwrap();

    let out_mp = dir.path().join("multipass.rgraph");
    let stats = builder.finish_to_file(&out_mp, &schema, arena, "mp-test".into()).expect("finish multipass");
    assert!(
        stats.arc_spill_runs > MAX_MERGE_FANIN,
        "expected > {} arc spill runs in 1 partition, got {}",
        MAX_MERGE_FANIN,
        stats.arc_spill_runs
    );
    assert!(
        stats.dict_spill_runs > MAX_MERGE_FANIN,
        "expected > {} dict spill runs, got {}",
        MAX_MERGE_FANIN,
        stats.dict_spill_runs
    );

    let snap = open_snapshot_verified(&out_mp, true).expect("open verified multipass");
    assert_eq!(snap.node_attrs.get(0, "tag"), Some(AttrValue::String("final_node_val".into())));
    assert_eq!(snap.edge_attrs.get(0, 1, wire, "memo"), Some(AttrValue::String("final_edge_val".into())));
    // Both parallel edges (0 -> 1) with timestamps 9_000_001 and 9_000_002 must exist.
    let mut saw_ts1 = false;
    let mut saw_ts2 = false;
    for arc in snap.graph.arcs(0) {
        if snap.graph.arc_target(arc) == Some(1) && snap.graph.arc_forward(arc) == Some(true) {
            match snap.graph.arc_timestamp(arc) {
                Some(9_000_001) => saw_ts1 = true,
                Some(9_000_002) => saw_ts2 = true,
                _ => {}
            }
        }
    }
    assert!(saw_ts1 && saw_ts2, "parallel edges lost during multi-pass merge");

    // 3. Empty 0-node / 0-edge snapshot builds and verifies cleanly.
    let empty_arena = NodeArena::new();
    let empty_cfg = ExternalBuildConfig::default().with_spill_dir(dir.path());
    let empty_builder = ExternalCsrBuilder::new(0, empty_cfg).expect("empty builder");
    let out_empty = dir.path().join("empty.rgraph");
    let empty_stats = empty_builder.finish_to_file(&out_empty, &schema, empty_arena, "empty".into()).unwrap();
    assert_eq!(empty_stats.node_count, 0);
    assert_eq!(empty_stats.edge_count, 0);
    let empty_snap = open_snapshot_verified(&out_empty, true).expect("open empty");
    assert_eq!(empty_snap.graph.node_count(), 0);
    assert_eq!(empty_snap.graph.arc_count(), 0);
}

#[test]
fn external_build_emits_empty_penalty_graph_stats_and_key_radix() {
    use crate::pack::{OpenOptions, VerifyMode, inspect_snapshot, open_snapshot_with_options};

    let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");
    let mut schema = Schema::new(0.0);
    let l = schema.add_label("Account", false).unwrap();
    let e = schema.add_edge_type("WIRE", 1.0, true).unwrap();

    let n = 1200usize;
    let mut arena = NodeArena::new();
    for i in 0..n {
        arena.insert(l, &format!("ext-key-{i:05}"), &format!("Node {i}")).unwrap();
    }
    let cfg = ExternalBuildConfig::default().with_spill_dir(dir.path());
    let mut builder = ExternalCsrBuilder::new(n, cfg).expect("builder");
    builder.push_edge(0, 1, e, Some(0.42), None, None).unwrap();
    builder.push_edge(1, 2, e, Some(1.75), None, None).unwrap();

    let out = dir.path().join("ext_m1a.rgraph");
    builder.finish_to_file(&out, &schema, arena, "ext-m1a".into()).expect("finish");

    let info = inspect_snapshot(&out, true).expect("inspect verified");
    let pen = info.sections.iter().find(|s| s.kind == SectionKind::NodePenalty).unwrap();
    assert_eq!(pen.elem_len, 0, "alpha == 0.0 must emit empty NodePenalty");
    assert!(info.sections.iter().any(|s| s.kind == SectionKind::KeyRadixIndex && s.elem_len > 0));
    assert!(info.sections.iter().any(|s| s.kind == SectionKind::GraphStats && s.elem_len == 16));

    let ho = open_snapshot_with_options(&out, OpenOptions { verify: VerifyMode::HeaderOnly }).expect("HeaderOnly");
    assert!(ho.has_key_radix());
    assert_eq!(ho.resolve(None, "ext-key-00512"), Some(512));
    assert!((ho.graph.min_explicit_weight() - f64::from(0.42f32)).abs() < 1e-12);
}

#[test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn external_node_builder_dedup_label_key_fallback_dangling_and_edges_only_parity() {
    use crate::ingest::{import_edges_only_csv, import_edges_only_jsonl};

    let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");
    let nodes_csv = dir.path().join("nodes.csv");
    let edges_csv = dir.path().join("edges.csv");

    // Includes:
    // - Duplicate (Company, k1) with different name/hot_code/risk_score/country (first must win!)
    // - Same key `k1` under DIFFERENT label `Person` (must NOT be deduped!)
    // - Literal key containing colon `Company:literal` under `Person` (tests Label:key -> bare fallback!)
    // - Dangling src & dst edges
    fs::write(
        &nodes_csv,
        "key,label,name,jurisdiction_code,risk_score,country\n\
         k1,Company,CorpOne,11,0.25,US\n\
         k1,Company,DupShouldIgnore,99,0.99,ZZ\n\
         k1,Person,PersonOne,22,0.50,DE\n\
         k2,Person,PersonTwo,33,0.75,UK\n\
         Company:literal,Person,LiteralKeyNode,44,0.10,FR\n\
         k3,Company,CorpThree,55,0.40,JP\n",
    )
    .unwrap();
    fs::write(
        &edges_csv,
        "src,dst,type,weight,timestamp,amount,note\n\
         Company:k1,Person:k1,OWNS,1.5,1000,50.0,typed_both\n\
         k1,k2,WIRE,2.0,2000,75.0,bare_resolves_first\n\
         Company:literal,k3,WIRE,0.5,3000,10.0,fallback_bare_src\n\
         k3,Company:literal,WIRE,0.8,4000,20.0,fallback_bare_dst\n\
         ghost_src,k2,WIRE,1.0,5000,1.0,dangling_src\n\
         k2,ghost_dst,WIRE,1.0,6000,2.0,dangling_dst\n",
    )
    .unwrap();

    let ext_cfg = ExternalBuildConfig::default()
        .with_spill_dir(dir.path())
        .with_memory_budget_bytes(MIN_MEMORY_BUDGET_BYTES)
        .with_partitions(4)
        .with_threads(2);

    // 1. dedup_nodes = false must reject duplicate (Company, k1).
    let out_err = dir.path().join("err_dup.rgraph");
    let cfg_strict = CsvImportConfig::default();
    assert!(external_import_csv(&nodes_csv, &edges_csv, &out_err, None, &cfg_strict, &ext_cfg).is_err());

    // 2. dedup_nodes = true, skip_dangling = false must reject dangling edge.
    let cfg_dedup_only = CsvImportConfig { dedup_nodes: true, ..CsvImportConfig::default() };
    assert!(external_import_csv(&nodes_csv, &edges_csv, &out_err, None, &cfg_dedup_only, &ext_cfg).is_err());

    // 3. dedup_nodes = true, skip_dangling = true must match in-memory import bit-for-bit!
    let cfg_both = CsvImportConfig {
        dataset: "dedup-parity".into(),
        dedup_nodes: true,
        skip_dangling: true,
        ..CsvImportConfig::default()
    };
    let mem_snap = import_csv(&nodes_csv, &edges_csv, None, &cfg_both).expect("in-memory csv");
    let out_ok = dir.path().join("dedup_ok.rgraph");
    let stats =
        external_import_csv(&nodes_csv, &edges_csv, &out_ok, None, &cfg_both, &ext_cfg).expect("external csv dedup");
    assert_eq!(stats.node_count, 5);
    assert_eq!(stats.edge_count, 4);

    let ext_snap = open_snapshot_verified(&out_ok, true).expect("open verified");
    assert_eq!(ext_snap.graph.node_count(), mem_snap.graph.node_count());
    assert_eq!(ext_snap.graph.arc_count(), mem_snap.graph.arc_count());
    assert!(ext_snap.has_label_index());

    for u in 0..mem_snap.provenance.node_count {
        assert_eq!(ext_snap.key_of(u), mem_snap.key_of(u), "key mismatch node {u}");
        assert_eq!(ext_snap.name_of(u), mem_snap.name_of(u), "name mismatch node {u}");
        assert_eq!(ext_snap.graph.label(u), mem_snap.graph.label(u), "label mismatch node {u}");
        assert_eq!(ext_snap.graph.node_hot_code(u), mem_snap.graph.node_hot_code(u));
        assert_eq!(ext_snap.graph.node_hot_score(u), mem_snap.graph.node_hot_score(u));
        assert_eq!(ext_snap.node_attrs.get(u, "country"), mem_snap.node_attrs.get(u, "country"));
        let rm: Vec<_> = mem_snap
            .graph
            .arcs(u)
            .map(|a| (mem_snap.graph.arc_target(a), mem_snap.graph.arc_type(a), mem_snap.graph.arc_forward(a)))
            .collect();
        let re: Vec<_> = ext_snap
            .graph
            .arcs(u)
            .map(|a| (ext_snap.graph.arc_target(a), ext_snap.graph.arc_type(a), ext_snap.graph.arc_forward(a)))
            .collect();
        assert_eq!(re, rm, "arcs mismatch node {u}");
    }
    // Verify first-wins on duplicate node 0 (`CorpOne`, code=11, country=US, NOT DupShouldIgnore).
    assert_eq!(ext_snap.name_of(0), "CorpOne");
    assert_eq!(ext_snap.graph.node_hot_code(0), 11);
    assert_eq!(ext_snap.node_attrs.get(0, "country"), Some(AttrValue::String("US".into())));

    // 4. Edges-only --external CSV & JSONL parity vs in-memory!
    let eo_csv = dir.path().join("eo_edges.csv");
    let eo_jsonl = dir.path().join("eo_edges.jsonl");
    fs::write(
        &eo_csv,
        "src,dst,type,weight,note\n\
         Account:a1,Account:a2,WIRE,1.2,e1\n\
         a2,a3,OWNS,2.5,e2\n\
         a3,a1,WIRE,0.7,e3\n",
    )
    .unwrap();
    fs::write(
        &eo_jsonl,
        "{\"src\":\"Account:a1\",\"dst\":\"Account:a2\",\"type\":\"WIRE\",\"weight\":1.2,\"note\":\"e1\"}\n\
         {\"src\":\"a2\",\"dst\":\"a3\",\"type\":\"OWNS\",\"weight\":2.5,\"note\":\"e2\"}\n\
         {\"src\":\"a3\",\"dst\":\"a1\",\"type\":\"WIRE\",\"weight\":0.7,\"note\":\"e3\"}\n",
    )
    .unwrap();
    let mut preset_schema = Schema::new(0.2);
    preset_schema.add_label("Account", false).unwrap();
    preset_schema.add_label("Node", false).unwrap();
    preset_schema.add_edge_type("WIRE", 1.0, true).unwrap();
    preset_schema.add_edge_type("OWNS", 1.0, true).unwrap();

    let eo_cfg = CsvImportConfig { dataset: "eo".into(), ..CsvImportConfig::default() };
    let mem_eo_csv = import_edges_only_csv(&eo_csv, Some(preset_schema.clone()), &eo_cfg).unwrap();
    let out_eo_csv = dir.path().join("eo_csv.rgraph");
    let st_eo_csv =
        external_import_edges_only_csv(&eo_csv, &out_eo_csv, Some(preset_schema.clone()), &eo_cfg, &ext_cfg).unwrap();
    assert_eq!(st_eo_csv.node_count, mem_eo_csv.provenance.node_count);
    assert_eq!(st_eo_csv.edge_count, mem_eo_csv.provenance.edge_count);
    let ext_eo_csv = open_snapshot_verified(&out_eo_csv, true).unwrap();
    assert_eq!(ext_eo_csv.graph.node_count(), 3);
    for u in 0..3u32 {
        assert_eq!(ext_eo_csv.key_of(u), mem_eo_csv.key_of(u));
        assert_eq!(ext_eo_csv.graph.label(u), mem_eo_csv.graph.label(u));
    }

    let mem_eo_jl = import_edges_only_jsonl(&eo_jsonl, Some(preset_schema.clone()), &eo_cfg).unwrap();
    let out_eo_jl = dir.path().join("eo_jl.rgraph");
    let st_eo_jl =
        external_import_edges_only_jsonl(&eo_jsonl, &out_eo_jl, Some(preset_schema), &eo_cfg, &ext_cfg).unwrap();
    assert_eq!(st_eo_jl.node_count, mem_eo_jl.provenance.node_count);
    assert_eq!(st_eo_jl.edge_count, mem_eo_jl.provenance.edge_count);
    let ext_eo_jl = open_snapshot_verified(&out_eo_jl, true).unwrap();
    assert_eq!(ext_eo_jl.graph.arc_count(), mem_eo_jl.graph.arc_count());
}

#[test]
fn external_csr_adaptive_promotion_parallel_merge_compressed_and_over_256_parts() {
    let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");
    let mut schema = Schema::new(0.25);
    let lbl = schema.add_label("Host", true).unwrap();
    let link = schema.add_edge_type("LINK", 1.0, true).unwrap();

    let n = 400u32;
    let mut arena_flat = NodeArena::new();
    let mut arena_comp = NodeArena::new();
    for i in 0..n {
        let k = format!("host_{i:04}");
        arena_flat.insert(lbl, &k, "").unwrap();
        arena_comp.insert(lbl, &k, "").unwrap();
    }

    // Tiny 64 KiB budget + 300 partitions (> old 256 cap!) + 4 threads!
    let flat_cfg = ExternalBuildConfig::default()
        .with_spill_dir(dir.path())
        .with_memory_budget_bytes(MIN_MEMORY_BUDGET_BYTES)
        .with_partitions(300)
        .with_threads(4)
        .with_compress_csr(false);
    let comp_cfg = flat_cfg
        .clone()
        .with_compress_csr(true)
        .with_pack_options(PackOptions { checksum: ChecksumAlgo::Fnv1a64, write_label_index: true });

    let mut b_flat = ExternalCsrBuilder::new(n as usize, flat_cfg).unwrap();
    let mut b_comp = ExternalCsrBuilder::new(n as usize, comp_cfg).unwrap();

    // Phase 1: push 10,000 UNWEIGHTED edges (20,000 arcs) -> forces multiple Base (9B/arc) flushes & parallel sort!
    for i in 0..10_000u32 {
        let u = i % n;
        let v = (i * 29 + 7) % n;
        if u != v {
            b_flat.push_edge(u, v, link, None, None, None).unwrap();
            b_comp.push_edge(u, v, link, None, None, None).unwrap();
        }
    }
    // Phase 2: promote mid-stream to weighted + timestamped + amounted edges!
    for i in 0..10_000u32 {
        let u = (i * 3) % n;
        let v = (i * 41 + 11) % n;
        if u != v {
            let w = Some(0.5 + f32::from(u8::try_from(i % 5).unwrap()));
            let ts = Some(1_700_000_000i64 + i64::from(i));
            let amt = Some(10.0 + f64::from(i % 100));
            b_flat.push_edge(u, v, link, w, ts, amt).unwrap();
            b_comp.push_edge(u, v, link, w, ts, amt).unwrap();
        }
    }

    let out_flat = dir.path().join("par_flat.rgraph");
    let out_comp = dir.path().join("par_comp.rgraph");
    let st_flat = b_flat.finish_to_file(&out_flat, &schema, arena_flat, "par-flat".into()).unwrap();
    let st_comp = b_comp.finish_to_file(&out_comp, &schema, arena_comp, "par-comp".into()).unwrap();

    assert_eq!(st_flat.partitions, 300, "partition cap must allow > 256 partitions");
    assert_eq!(st_comp.partitions, 300);
    assert_eq!(st_flat.edge_count, st_comp.edge_count);

    let info_comp = inspect_snapshot(&out_comp, true).expect("inspect verified compressed");
    assert!(info_comp.compressed_csr);
    assert!(info_comp.sorted_csr);
    assert_eq!(info_comp.checksum_algo, ChecksumAlgo::Fnv1a64);

    let snap_flat = open_snapshot_verified(&out_flat, true).expect("open flat");
    let snap_comp = open_snapshot_verified(&out_comp, true).expect("open comp");
    assert_eq!(snap_flat.graph.arc_count(), snap_comp.graph.arc_count());
    assert!((snap_comp.graph.min_explicit_weight() - 0.5).abs() < 1e-6);

    // Verify exact query & arc-column parity between flat and directly-compressed external builds.
    for u in [0u32, 1, 17, 199, 399] {
        let mut flat_arcs = Vec::new();
        snap_flat.graph.for_each_arc(u, |v, code, a| {
            flat_arcs.push((
                v,
                code,
                snap_flat.graph.arc_explicit_weight(a).map(f32::to_bits),
                snap_flat.graph.arc_timestamp(a),
                snap_flat.graph.arc_amount(a).map(f64::to_bits),
            ));
            true
        });
        let mut comp_arcs = Vec::new();
        snap_comp.graph.for_each_arc(u, |v, code, a| {
            comp_arcs.push((
                v,
                code,
                snap_comp.graph.arc_explicit_weight(a).map(f32::to_bits),
                snap_comp.graph.arc_timestamp(a),
                snap_comp.graph.arc_amount(a).map(f64::to_bits),
            ));
            true
        });
        assert_eq!(comp_arcs, flat_arcs, "arc mismatch on node {u}");
    }

    let mut sc1 = Searcher::new(n as usize);
    let mut sc2 = Searcher::new(n as usize);
    let v1 = snap_flat.graph.view(snap_flat.schema.all_edge_types_mask(), 1000, Direction::Outgoing);
    let v2 = snap_comp.graph.view(snap_comp.schema.all_edge_types_mask(), 1000, Direction::Outgoing);
    let (p1, _) = PairQuery::new(0, 399).max_hops(10).cost_cap(500.0).run(&mut sc1, v1);
    let (p2, _) = PairQuery::new(0, 399).max_hops(10).cost_cap(500.0).run(&mut sc2, v2);
    assert_eq!(p1.unwrap().nodes, p2.unwrap().nodes);
}

#[test]
fn external_dense_u32_no_header_bypasses_hash_join_and_validates_bounds() {
    let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");
    let nodes_tsv = dir.path().join("vertices.tsv");
    let edges_tsv = dir.path().join("edges.tsv");
    fs::write(&nodes_tsv, "0\tcom.example\n1\torg.rust\n2\tnet.kernel\n3\tio.crates\n").unwrap();
    fs::write(&edges_tsv, "0\t1\n1\t2\n2\t3\n3\t0\n1\t1\n").unwrap();

    let cfg = CsvImportConfig {
        delimiter: b'\t',
        dataset: "cc-dense".into(),
        no_header: true,
        id_mode: IdMode::DenseU32,
        ..CsvImportConfig::default()
    };
    let ext_cfg = ExternalBuildConfig::default()
        .with_spill_dir(dir.path())
        .with_partitions(2)
        .with_threads(2)
        .with_compress_csr(true);

    let out = dir.path().join("dense.rgraph");
    let stats = external_import_csv(&nodes_tsv, &edges_tsv, &out, None, &cfg, &ext_cfg).expect("dense ext");
    assert_eq!(stats.node_count, 4);
    assert_eq!(stats.edge_count, 4); // self-loop 1->1 stripped

    let snap = open_snapshot_verified(&out, true).expect("open dense");
    assert_eq!(snap.key_of(0), "com.example");
    assert_eq!(snap.key_of(3), "io.crates");
    assert_eq!(snap.resolve(None, "org.rust"), Some(1));
    assert!(snap.graph.is_compressed_csr());

    // Edges-only dense-u32 mode also works cleanly.
    let out_eo = dir.path().join("dense_eo.rgraph");
    let st_eo = external_import_edges_only_csv(&edges_tsv, &out_eo, None, &cfg, &ext_cfg).expect("dense eo");
    assert_eq!(st_eo.node_count, 4);
    assert_eq!(st_eo.edge_count, 4);
}

#[test]
fn external_csr_large_arcs_layout_omits_csr_off_emits_degree_and_u64_comp_off() {
    use crate::pack::{OpenOptions, VerifyMode, decompress_snapshot_file, open_snapshot_with_options};

    let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");
    let mut schema = Schema::new(0.15);
    let lbl = schema.add_label("Host", true).unwrap();
    let link = schema.add_edge_type("LINK", 1.0, true).unwrap();

    let n = 64u32;
    let mut arena = NodeArena::new();
    for i in 0..n {
        arena.insert(lbl, &format!("h{i}"), "").unwrap();
    }
    let cfg = ExternalBuildConfig::default()
        .with_spill_dir(dir.path())
        .with_memory_budget_bytes(MIN_MEMORY_BUDGET_BYTES)
        .with_partitions(8)
        .with_threads(2)
        .with_compress_csr(true);
    let mut builder = ExternalCsrBuilder::new(n as usize, cfg).unwrap();
    builder.force_large_arcs_layout = true;
    for i in 0..n {
        builder.push_edge(i, (i + 1) % n, link, None, None, None).unwrap();
        builder.push_edge(i, (i * 7 + 3) % n, link, None, None, None).unwrap();
    }

    let out_comp = dir.path().join("large_layout.rgraph");
    let stats = builder.finish_to_file(&out_comp, &schema, arena, "large-layout".into()).unwrap();
    assert_eq!(stats.node_count, n);
    assert!(stats.edge_count > 0);

    // Verify CsrOff is omitted, NodeDegree is populated, and CsrCompOff uses 8-byte u64 offsets!
    let info = inspect_snapshot(&out_comp, true).expect("inspect verified large layout");
    assert!(info.compressed_csr);
    assert!(info.sections.iter().all(|s| s.kind != SectionKind::CsrOff), "CsrOff must be omitted");
    let deg_sec = info.sections.iter().find(|s| s.kind == SectionKind::NodeDegree).unwrap();
    assert_eq!(deg_sec.elem_len, u64::from(n));
    let comp_off_sec = info.sections.iter().find(|s| s.kind == SectionKind::CsrCompOff).unwrap();
    assert_eq!(comp_off_sec.elem_size, 8);
    assert_eq!(comp_off_sec.elem_len, u64::from(n + 1));

    // Open and query in all 3 VerifyModes (HeaderOnly, Structural, Full).
    for mode in [VerifyMode::HeaderOnly, VerifyMode::Structural, VerifyMode::Full] {
        let snap = open_snapshot_with_options(&out_comp, OpenOptions { verify: mode }).expect("open large layout");
        assert!(snap.graph.is_compressed_csr());
        assert_eq!(snap.graph.node_count(), n as usize);
        assert_eq!(snap.graph.arc_count() as u64, stats.edge_count * 2);
        let mut sc = Searcher::new(n as usize);
        let v = snap.graph.view(snap.schema.all_edge_types_mask(), 1000, Direction::Outgoing);
        let (p, _) = PairQuery::new(0, 31).max_hops(16).cost_cap(100.0).run(&mut sc, v);
        assert!(p.is_some(), "expected path under mode {mode:?}");
    }

    // Decompress back to flat CSR and verify full parity.
    let out_flat = dir.path().join("large_layout_flat.rgraph");
    decompress_snapshot_file(&out_comp, &out_flat).expect("decompress large layout");
    let snap_flat = open_snapshot_verified(&out_flat, true).expect("open decompressed");
    assert!(!snap_flat.graph.is_compressed_csr());
    assert_eq!(snap_flat.graph.arc_count() as u64, stats.edge_count * 2);
}

#[test]
fn external_node_builder_empty_key_dedup_duplicate_only_hot_cols_and_fallback_attr_order() {
    let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");
    let ext_cfg = ExternalBuildConfig::default()
        .with_spill_dir(dir.path())
        .with_memory_budget_bytes(MIN_MEMORY_BUDGET_BYTES)
        .with_partitions(4)
        .with_threads(2);

    // 1. Duplicate-only hot_code/hot_score must NOT emit spurious all-UNSET hot sections,
    //    AND labeled->bare fallback edge attr order must preserve input line_no last-write-wins!
    let nodes_csv = dir.path().join("nodes_edge_cases.csv");
    let edges_csv = dir.path().join("edges_edge_cases.csv");
    fs::write(
        &nodes_csv,
        "key,label,name,jurisdiction_code,risk_score\n\
         k1,Company,KeepMe,,\n\
         k1,Company,DropMe,99,0.95\n\
         Company:literal,Person,LitNode,,\n\
         target,Person,Target,,\n",
    )
    .unwrap();
    // Line 2 (`Company:literal`) falls back from Company->bare (`src_fb_sinks`),
    // Line 3 (`Person:Company:literal`) resolves directly in `src_sinks`.
    // Line 3 MUST win last-write-wins for `note`!
    fs::write(
        &edges_csv,
        "src,dst,type,note\n\
         Company:literal,target,WIRE,older_fallback_line2\n\
         Person:Company:literal,target,WIRE,newer_direct_line3\n",
    )
    .unwrap();

    let cfg = CsvImportConfig { dataset: "edge-cases".into(), dedup_nodes: true, ..CsvImportConfig::default() };
    let mem_snap = import_csv(&nodes_csv, &edges_csv, None, &cfg).expect("in-memory");
    let out = dir.path().join("edge_cases.rgraph");
    external_import_csv(&nodes_csv, &edges_csv, &out, None, &cfg, &ext_cfg).expect("external");

    let info = inspect_snapshot(&out, true).expect("inspect verified");
    assert!(info.sections.iter().all(|s| s.kind != SectionKind::NodeHotCodes), "spurious NodeHotCodes");
    assert!(info.sections.iter().all(|s| s.kind != SectionKind::NodeHotScores), "spurious NodeHotScores");

    let ext_snap = open_snapshot_verified(&out, true).expect("open verified");
    let lit_id = ext_snap.resolve(Some(ext_snap.schema.label_by_name("Person").unwrap()), "Company:literal").unwrap();
    let tgt_id = ext_snap.resolve(None, "target").unwrap();
    let wire = ext_snap.schema.edge_type_by_name("WIRE").unwrap();
    assert_eq!(
        ext_snap.edge_attrs.get(lit_id, tgt_id, wire, "note"),
        Some(AttrValue::String("newer_direct_line3".into()))
    );
    assert_eq!(
        ext_snap.edge_attrs.get(lit_id, tgt_id, wire, "note"),
        mem_snap.edge_attrs.get(lit_id, tgt_id, wire, "note")
    );

    // 2. Empty-key node pushed via public ExternalNodeBuilder API + duplicate + dedup_nodes=true
    //    must keep exact node_count == 2 and verify cleanly.
    let mut schema = Schema::new(0.0);
    let lbl = schema.add_label("Item", false).unwrap();
    let mut nb = ExternalNodeBuilder::new(&ext_cfg, false).unwrap();
    let id0 = nb.push_node(lbl, "dup", "First", None, None).unwrap();
    let _id1 = nb.push_node(lbl, "dup", "Second", None, None).unwrap();
    let _id2 = nb.push_node(lbl, "", "EmptyKey", None, None).unwrap();
    nb.push_node_attr(id0, "k", &AttrValue::Int(7)).unwrap();
    let finalized = nb.finalize(true, false).expect("finalize with empty key");
    assert_eq!(finalized.node_count, 2);

    // Conflicting node attrs pushed to BOTH ExternalNodeBuilder and ExternalCsrBuilder must error explicitly.
    let mut bad_csr = ExternalCsrBuilder::new(finalized.node_count as usize, ext_cfg.clone()).unwrap();
    bad_csr.push_node_attr(0, "extra", &AttrValue::Int(1)).unwrap();
    let err = bad_csr.finish_external_to_file(&dir.path().join("conflict.rgraph"), &schema, finalized, "c".into());
    assert!(err.is_err());

    // Without conflict, empty-key compacted snapshot writes and verifies cleanly.
    let mut nb2 = ExternalNodeBuilder::new(&ext_cfg, false).unwrap();
    nb2.push_node(lbl, "dup", "First", None, None).unwrap();
    nb2.push_node(lbl, "dup", "Second", None, None).unwrap();
    nb2.push_node(lbl, "", "EmptyKey", None, None).unwrap();
    let fin2 = nb2.finalize(true, false).unwrap();
    let csr2 = ExternalCsrBuilder::new(fin2.node_count as usize, ext_cfg).unwrap();
    let out_empty_key = dir.path().join("empty_key_dedup.rgraph");
    csr2.finish_external_to_file(&out_empty_key, &schema, fin2, "ek".into()).unwrap();
    let snap_ek = open_snapshot_verified(&out_empty_key, true).expect("open verified empty key");
    assert_eq!(snap_ek.graph.node_count(), 2);
    assert_eq!(snap_ek.key_of(0), "dup");
    assert_eq!(snap_ek.key_of(1), "");
    assert_eq!(snap_ek.name_of(1), "EmptyKey");
}

#[test]
fn dense_u32_jsonl_full_and_edges_only_parity_in_memory_and_external() {
    use crate::ingest::import_edges_only_jsonl;

    let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");
    let nodes_jl = dir.path().join("dense_nodes.jsonl");
    let edges_jl = dir.path().join("dense_edges.jsonl");
    fs::write(
        &nodes_jl,
        "{\"id\":0,\"key\":\"h0\",\"label\":\"Host\"}\n\
         {\"id\":1,\"key\":\"h1\",\"label\":\"Host\"}\n\
         {\"id\":2,\"key\":\"h2\",\"label\":\"Host\"}\n",
    )
    .unwrap();
    fs::write(
        &edges_jl,
        "{\"src\":0,\"dst\":2,\"type\":\"LINK\",\"weight\":1.5}\n\
         {\"src\":2,\"dst\":1,\"type\":\"LINK\",\"weight\":2.0}\n\
         {\"src\":1,\"dst\":1,\"type\":\"LINK\",\"weight\":1.0}\n",
    )
    .unwrap();

    let cfg = CsvImportConfig { dataset: "dense-jl".into(), id_mode: IdMode::DenseU32, ..CsvImportConfig::default() };
    let ext_cfg = ExternalBuildConfig::default().with_spill_dir(dir.path()).with_compress_csr(true);

    let mem_full = import_jsonl(&nodes_jl, &edges_jl, None, &cfg).expect("in-mem dense jsonl");
    let out_full = dir.path().join("dense_jl_full.rgraph");
    let st_full =
        external_import_jsonl(&nodes_jl, &edges_jl, &out_full, None, &cfg, &ext_cfg).expect("ext dense jsonl");
    let ext_full = open_snapshot_verified(&out_full, true).unwrap();
    assert_eq!(mem_full.graph.node_count(), 3);
    assert_eq!(st_full.node_count, 3);
    assert_eq!(mem_full.graph.arc_count(), 4);
    assert_eq!(ext_full.graph.arc_count(), 4);
    assert_eq!(mem_full.key_of(2), "h2");
    assert_eq!(ext_full.key_of(2), "h2");

    // Edges-only dense-u32 JSONL with sparse IDs (0 -> 5) must synthesize 6 nodes 0..=5 in both modes!
    let eo_jl = dir.path().join("dense_eo.jsonl");
    fs::write(&eo_jl, "{\"src\":0,\"dst\":5,\"type\":\"LINK\"}\n{\"src\":5,\"dst\":2,\"type\":\"LINK\"}\n").unwrap();
    let mem_eo = import_edges_only_jsonl(&eo_jl, None, &cfg).expect("in-mem dense eo jsonl");
    let out_eo = dir.path().join("dense_jl_eo.rgraph");
    let st_eo = external_import_edges_only_jsonl(&eo_jl, &out_eo, None, &cfg, &ext_cfg).expect("ext dense eo jsonl");
    let ext_eo = open_snapshot_verified(&out_eo, true).unwrap();
    assert_eq!(mem_eo.graph.node_count(), 6);
    assert_eq!(st_eo.node_count, 6);
    assert_eq!(ext_eo.graph.node_count(), 6);
    assert_eq!(mem_eo.graph.arc_count(), 4);
    assert_eq!(ext_eo.graph.arc_count(), 4);
    assert_eq!(mem_eo.key_of(5), "5");
    assert_eq!(ext_eo.key_of(5), "5");
}
