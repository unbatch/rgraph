//! Deterministic fuzz-smoke suite exercising the exact same decoder, ingest, and differential
//! oracle logic as `fuzz/fuzz_targets/*.rs` across 250+ mutated inputs on stable Rust in CI.

#![expect(clippy::unwrap_used, reason = "integration test helpers panic loudly on setup failures")]

use std::io::Cursor;
use std::sync::Arc;

use rgraph_core::attrs::{AttrValue, EdgeAttrsBuilder, NodeAttrsBuilder};
use rgraph_core::engine::{DeltaMutation, QuerySpec};
use rgraph_core::expand;
use rgraph_core::graph::{CancelToken, NoopPathFilter, build_csr, build_csr_with_named_hot_cols};
use rgraph_core::hot_cols::{NamedEdgeHotInput, NamedHotCol};
use rgraph_core::ingest::{CsvImportConfig, import_edges_only_csv_reader, import_edges_only_jsonl_reader};
use rgraph_core::label_index::LabelIndex;
use rgraph_core::pack::{
    ChecksumAlgo, OpenOptions, VerifyMode, compress_snapshot_file, inspect_snapshot_bytes, open_snapshot_from_bytes,
    open_snapshot_from_bytes_with_options, write_snapshot, write_snapshot_to_vec, write_snapshot_to_vec_with_checksum,
};
use rgraph_core::schema::{Direction, Schema};
use rgraph_core::search::{Mask, Potential, Searcher};
use rgraph_core::snapshot::{Provenance, Snapshot};
use rgraph_core::yen;

struct SplitMix64(u64);

impl SplitMix64 {
    const fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn fill_bytes(&mut self, buf: &mut [u8]) {
        for b in buf {
            *b = u8::try_from(self.next() >> 56).unwrap();
        }
    }

    fn next_index(&mut self, bound: usize) -> usize {
        let bound_u64 = u64::try_from(bound).unwrap();
        usize::try_from(self.next() % bound_u64).unwrap()
    }

    fn next_u32(&mut self) -> u32 {
        u32::try_from(self.next() & u64::from(u32::MAX)).unwrap()
    }
}

fn mutate_bytes(seed_buf: &[u8], rng: &mut SplitMix64) -> Vec<u8> {
    const INTERESTING: [u8; 8] = [0x00, 0x01, 0x7f, 0x80, 0xff, b'"', b'\n', b'\\'];
    let mut out = seed_buf.to_vec();
    let ops = (rng.next() % 5) + 1;
    for _ in 0..ops {
        match rng.next() % 5 {
            0 if !out.is_empty() => {
                // Bit flip
                let idx = rng.next_index(out.len());
                out[idx] ^= 1u8 << (rng.next() % 8);
            }
            1 if !out.is_empty() => {
                // Byte overwrite with interesting boundary values
                let idx = rng.next_index(out.len());
                out[idx] = INTERESTING[rng.next_index(INTERESTING.len())];
            }
            2 if out.len() > 2 => {
                // Truncate
                let new_len = rng.next_index(out.len());
                out.truncate(new_len);
            }
            3 => {
                // Insert random byte
                let pos = if out.is_empty() { 0 } else { rng.next_index(out.len()) };
                out.insert(pos, u8::try_from(rng.next() & 0xff).unwrap());
            }
            _ if out.len() >= 8 => {
                // Overwrite u32/u64 integer field with extreme value
                let pos = rng.next_index(out.len() - 4);
                let val: u32 = match rng.next() % 4 {
                    0 => 0,
                    1 => u32::MAX,
                    2 => 0x7fff_ffff,
                    _ => rng.next_u32(),
                };
                out[pos..pos + 4].copy_from_slice(&val.to_le_bytes());
            }
            _ => {}
        }
    }
    out
}

fn fuzz_pack_decode_input(data: &[u8]) {
    let _ = Schema::from_bytes(data);
    let _ = inspect_snapshot_bytes(data, false);
    let _ = inspect_snapshot_bytes(data, true);

    let shared: Arc<[u8]> = Arc::from(data);
    let _ = open_snapshot_from_bytes(Arc::clone(&shared), false);
    let _ = open_snapshot_from_bytes_with_options(Arc::clone(&shared), OpenOptions { verify: VerifyMode::HeaderOnly });
    if let Ok(snap) = open_snapshot_from_bytes(shared, true) {
        let n = snap.graph.node_count();
        if let Ok(last) = n.checked_sub(1).ok_or(()).and_then(|v| u32::try_from(v).map_err(|_| ())) {
            let _ = snap.key_of(0);
            let _ = snap.name_of(0);
            let _ = snap.node_attrs.get_all(0);
            let _ = snap.resolve_ref("#0");
            let _ = snap.graph.find_arc_exact(0, last, 0, true);
            if n <= 4_096 {
                let view = snap.graph.view(snap.schema.all_edge_types_mask(), 1_000, Direction::Undirected);
                let mut sc = Searcher::new(n);
                let _ = sc.run_to(view, 0, last, 10.0, 3, Mask::default());
                let _ = sc.path(view, last);
            }
        }
    }
}

fn fuzz_ingest_input(data: &[u8]) {
    let cfg = CsvImportConfig::default();
    let _ = import_edges_only_csv_reader(Cursor::new(data), None, &cfg);
    let _ = import_edges_only_jsonl_reader(Cursor::new(data), None, &cfg);

    let permissive =
        CsvImportConfig { skip_dangling: true, dedup_nodes: true, delimiter: b'\t', ..CsvImportConfig::default() };
    let _ = import_edges_only_csv_reader(Cursor::new(data), None, &permissive);
    let _ = import_edges_only_jsonl_reader(Cursor::new(data), None, &permissive);

    if let Ok(text) = std::str::from_utf8(data) {
        let _ = Schema::from_toml_str(text);
    }
}

fn fuzz_search_oracle_input(data: &[u8]) {
    if data.len() < 8 {
        return;
    }
    let n = ((data[0] as usize) % 10) + 2;
    let et_count = ((data[1] as usize) % 3) + 1;
    let dir = match data[2] % 4 {
        0 => Direction::Undirected,
        1 => Direction::Outgoing,
        2 => Direction::Incoming,
        _ => Direction::Schema,
    };
    let max_hops = (data[3] % 4) + 1;
    let cost_cap = f64::from((data[4] % 12) + 1);
    let n_u32 = u32::try_from(n).unwrap();
    let et_count_u8 = u8::try_from(et_count).unwrap();
    let src = u32::from(data[5]) % n_u32;
    let dst = u32::from(data[6]) % n_u32;

    let mut schema = Schema::new(if data[7] & 1 != 0 { 0.25 } else { 0.0 });
    let lbl = schema.add_label("N", data[7] & 2 != 0).unwrap();
    for i in 0..et_count_u8 {
        let base = 0.5 + f64::from(data[7].wrapping_add(i) % 4) * 0.5;
        let directed = (data[7] >> (i + 2)) & 1 != 0;
        schema.add_edge_type(format!("E{i}"), base, directed).unwrap();
    }

    let mut edges = Vec::new();
    for chunk in data[8..].as_chunks::<4>().0.iter().take(48) {
        let u = u32::from(chunk[0]) % n_u32;
        let v = u32::from(chunk[1]) % n_u32;
        let et = chunk[2] % et_count_u8;
        let w = if chunk[3] & 1 != 0 { Some(f32::from((chunk[3] >> 1) % 8 + 1) * 0.25) } else { None };
        edges.push((u, v, et, w));
    }

    let g = build_csr(&schema, n, vec![lbl; n], &edges, None);
    let view = g.view(schema.all_edge_types_mask(), 1_000, dir);

    let mut sc_sparse = Searcher::new(n);
    let mut sc_dense = Searcher::new(n);
    sc_dense.set_sparse_max_cap(0);

    let pot = Potential::build(view, &[dst], cost_cap * 0.5, 1_024, 8_192);
    let _ = sc_sparse.run_to_with_cancel(
        view,
        src,
        dst,
        cost_cap,
        max_hops,
        Mask::default(),
        pot.as_ref(),
        CancelToken::none(),
    );
    let _ = sc_dense.run_to(view, src, dst, cost_cap, max_hops, Mask::default());

    let c_sparse = sc_sparse.cost(dst);
    let c_dense = sc_dense.cost(dst);
    assert_eq!(c_sparse.is_some(), c_dense.is_some());
    if let (Some(a), Some(b)) = (c_sparse, c_dense) {
        assert!((a - b).abs() < 1e-7, "sparse={a} dense={b}");
    }

    let (ranked, _) = yen::run(&mut sc_sparse, view, &NoopPathFilter, src, dst, 3, cost_cap, max_hops, 30);
    for w in ranked.windows(2) {
        assert!(w[0].path.cost <= w[1].path.cost + 1e-9);
    }
    let _ = expand::neighbourhood(view, src, 2, n);
}

#[test]
fn fuzz_smoke_pack_decode_on_mutated_valid_and_random_inputs() {
    let mut schema = Schema::new(0.5);
    let l = schema.add_label("Person", false).unwrap();
    let e = schema.add_edge_type("KNOWS", 1.0, false).unwrap();
    let g = build_csr(&schema, 3, vec![l; 3], &[(0, 1, e, Some(0.5)), (1, 2, e, None)], None);
    let mut nb = NodeAttrsBuilder::new();
    nb.push(0, "country", &AttrValue::String("DE".into()));
    let mut eb = EdgeAttrsBuilder::new();
    eb.push(0, 1, e, "weight_tag", &AttrValue::Int(7));
    let prov = Provenance { node_count: 3, edge_count: 2, created_at: 1_700_000_000, dataset: "fuzz".into() };
    let snap = Snapshot::from_parts(
        schema,
        prov,
        g,
        nb.finish(),
        eb.finish(),
        &["k0".into(), "k1".into(), "k2".into()],
        &["A".into(), "B".into(), "C".into()],
    );

    let seed_crc = write_snapshot_to_vec_with_checksum(&snap, ChecksumAlgo::Crc32c).expect("write crc");
    let seed_fnv = write_snapshot_to_vec_with_checksum(&snap, ChecksumAlgo::Fnv1a64).expect("write fnv");
    let tmp_dir = std::env::temp_dir();
    let pid = std::process::id();
    let flat_tmp = tmp_dir.join(format!("rgraph_fuzz_flat_{pid}.rgraph"));
    let comp_tmp = tmp_dir.join(format!("rgraph_fuzz_comp_{pid}.rgraph"));
    write_snapshot(&snap, &flat_tmp).expect("write flat for compress");
    compress_snapshot_file(&flat_tmp, &comp_tmp).expect("compress fuzz seed");
    let seed_comp = std::fs::read(&comp_tmp).expect("read compressed fuzz seed");
    let _ = std::fs::remove_file(&flat_tmp);
    let _ = std::fs::remove_file(&comp_tmp);

    fuzz_pack_decode_input(&[]);
    fuzz_pack_decode_input(b"RGRAPH01");
    fuzz_pack_decode_input(&seed_crc);
    fuzz_pack_decode_input(&seed_fnv);
    fuzz_pack_decode_input(&seed_comp);

    let mut rng = SplitMix64::new(0xf00d_cafe_0001);
    for i in 0..150 {
        let base = match i % 3 {
            0 => &seed_crc,
            1 => &seed_fnv,
            _ => &seed_comp,
        };
        let mutated = mutate_bytes(base, &mut rng);
        fuzz_pack_decode_input(&mutated);
    }
    for _ in 0..40 {
        let len = rng.next_index(256);
        let mut buf = vec![0u8; len];
        rng.fill_bytes(&mut buf);
        fuzz_pack_decode_input(&buf);
    }
}

#[test]
fn fuzz_smoke_ingest_csv_jsonl_on_mutated_inputs() {
    let seeds: &[&[u8]] = &[
        b"",
        b"\xef\xbb\xbfsrc,dst,type,weight,note\n\"a\",\"b\",KNOWS,1.5,\"hello \"\"world\"\"\"\n",
        b"src\tdst\ttype\na\tb\tLINK\n",
        b"{\"src\":\"u1\",\"dst\":\"u2\",\"type\":\"PAY\",\"weight\":2.5,\"attrs\":{\"k\":\"v\",\"u\":\"\\uD83D\\uDE00\"}}\n",
        b"{\"src\":123,\"dst\":456,\"nested\":{\"a\":[1,2,{\"b\":true}]}}\n",
        b"degree_penalty_alpha = 0.5\n[[labels]]\nname = \"Node\"\n[[edge_types]]\nname = \"E\"\n",
    ];
    for &seed in seeds {
        fuzz_ingest_input(seed);
    }
    let mut rng = SplitMix64::new(0xf00d_cafe_0002);
    for i in 0..100 {
        let base = seeds[i % seeds.len()];
        let mutated = mutate_bytes(base, &mut rng);
        fuzz_ingest_input(&mutated);
    }
    for _ in 0..40 {
        let len = rng.next_index(256);
        let mut buf = vec![0u8; len];
        rng.fill_bytes(&mut buf);
        fuzz_ingest_input(&buf);
    }
}

#[test]
fn fuzz_smoke_search_oracle_on_250_random_inputs() {
    let mut rng = SplitMix64::new(0xf00d_cafe_0003);
    for _ in 0..250 {
        let len = 8 + rng.next_index(160);
        let mut buf = vec![0u8; len];
        rng.fill_bytes(&mut buf);
        fuzz_search_oracle_input(&buf);
    }
}

#[test]
fn fuzz_smoke_engine_json_and_rgraph01_label_index_hot_cols() {
    // 1. Fuzz QuerySpec::from_json and DeltaMutation::from_json on mutated/random inputs.
    let json_seeds: &[&[u8]] = &[
        br#"{"profile":"aml","direction":"outgoing","maxHops":4,"costCap":12.5,"includeAttrs":true,"edgeTypes":["WIRE"],"allowedLabels":["Account"],"predicate":{"minTs":100,"maxTs":500,"minAmount":10.0,"allowedNodeCodes":[1,2],"minNodeScore":0.5,"named":[{"name":"currency_id","scope":"arc","type":"u32","in":[840,978]},{"name":"kyc_tier","scope":"node","type":"f32","min":1.0,"max":3.0}]},"temporal":{"monotonic":true,"minGap":0,"maxGap":3600},"hopTemplate":[{"edgeTypes":["OWNS"],"targetLabels":["Account"]},{"edgeTypes":["*"]}]}"#,
        br#"{"hopTemplate":"OWNS:Account,WIRE:*","profile":"p\uD83D\uDE00\u0026x"}"#,
        br#"{"addEdges":[{"from":0,"to":"a1","edgeType":"WIRE","weight":1.5,"timestamp":1700000000,"amount":99.5}],"deleteEdges":[{"from":"a0","to":1,"edgeType":0}],"patchNodes":[{"node":0,"attrs":{"k":"v","n":-42,"f":3.5,"b":true}}]}"#,
        b"{}",
        b"",
    ];
    for &seed in json_seeds {
        if let Ok(s) = std::str::from_utf8(seed) {
            let _ = QuerySpec::from_json(Some(s));
            let _ = DeltaMutation::from_json(s);
        }
    }
    let mut rng = SplitMix64::new(0xf00d_cafe_0004);
    for i in 0..250 {
        let mutated = mutate_bytes(json_seeds[i % json_seeds.len()], &mut rng);
        if let Ok(s) = std::str::from_utf8(&mutated) {
            let _ = QuerySpec::from_json(Some(s));
            let _ = DeltaMutation::from_json(s);
        }
    }

    // 2. Fuzz LabelIndex::from_region (Array, Bitset, Run containers) for both verify=false and verify=true.
    let mut labels = vec![0u8; 70_000];
    for (idx, slot) in labels.iter_mut().enumerate().take(65_536) {
        if idx % 2 == 1 {
            *slot = 1; // Bitset container
        }
    }
    for slot in labels.iter_mut().take(69_900).skip(66_000) {
        *slot = 2; // Run container
    }
    labels[5] = 3; // Array container
    labels[69_999] = 3;
    let lidx = LabelIndex::build(&labels);
    let lidx_bytes = lidx.as_bytes().to_vec();
    for i in 0..200 {
        let mutated = if i == 0 { lidx_bytes.clone() } else { mutate_bytes(&lidx_bytes, &mut rng) };
        let shared: Arc<[u8]> = Arc::from(mutated);
        for verify in [false, true] {
            if let Ok(parsed) = LabelIndex::from_region(
                rgraph_core::label_index::LabelIndex::build(&[]).as_bytes().to_vec().into(),
                0,
                verify,
            ) {
                let _ = parsed.iter_label(0).count();
            }
            if let Ok(parsed) = LabelIndex::from_region(shared.to_vec().into(), 70_000, verify) {
                for lbl in 0u8..=3 {
                    let _ = parsed.contains(lbl, 0);
                    let _ = parsed.contains(lbl, 69_999);
                    for id in parsed.iter_label(lbl).take(64) {
                        assert!((id as usize) < 70_000, "LabelNodesIter yielded oob id {id}");
                    }
                }
            }
        }
    }

    // 3. Fuzz full RGRAPH01 snapshot with NamedHotCol + LabelIndex on both verify=false and verify=true.
    let mut schema = Schema::new(0.0);
    let acc = schema.add_label("Account", false).unwrap();
    let org = schema.add_label("Org", false).unwrap();
    let wire = schema.add_edge_type("WIRE", 1.0, true).unwrap();
    let g = build_csr_with_named_hot_cols(
        &schema,
        4,
        vec![acc, acc, org, acc],
        &[(0, 1, wire, Some(1.0)), (1, 2, wire, Some(2.0)), (2, 3, wire, Some(1.5))],
        None,
        Some(&[100, 200, 300]),
        Some(&[10.0, 20.0, 30.0]),
        Some(vec![1, 2, 3, 4]),
        Some(vec![0.1, 0.2, 0.3, 0.4]),
        &[
            NamedEdgeHotInput::U32 { name: "currency_id".into(), values: vec![840, 978, 840] },
            NamedEdgeHotInput::F64 { name: "fee_usd".into(), values: vec![1.0, 2.0, 3.0] },
        ],
        vec![NamedHotCol::node_i64("onboarded_ts", vec![10, 20, 30, 40])],
    );
    let snap = Snapshot::from_parts(
        schema,
        Provenance { node_count: 4, edge_count: 3, created_at: 1_700_000_000, dataset: "fuzz-rgraph01".into() },
        g,
        NodeAttrsBuilder::new().finish(),
        EdgeAttrsBuilder::new().finish(),
        &["a0".into(), "a1".into(), "o2".into(), "a3".into()],
        &["A".into(), "B".into(), "C".into(), "D".into()],
    );
    let raw_bytes = write_snapshot_to_vec(&snap).expect("write rgraph01");
    for i in 0..150 {
        let mutated = if i == 0 { raw_bytes.clone() } else { mutate_bytes(&raw_bytes, &mut rng) };
        let _ = inspect_snapshot_bytes(&mutated, false);
        let _ = inspect_snapshot_bytes(&mutated, true);
        let shared: Arc<[u8]> = Arc::from(mutated);
        for verify in [false, true] {
            if let Ok(loaded) = open_snapshot_from_bytes(Arc::clone(&shared), verify) {
                let _ = loaded.top_degree_nodes(Some(acc), 4);
                let _ = loaded.search_nodes("a", Some(acc), 4, CancelToken::none());
                let _ = loaded.graph.node_hot_i64("onboarded_ts", 0);
            }
        }
    }
}
