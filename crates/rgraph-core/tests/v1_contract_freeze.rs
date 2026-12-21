//! `v1.0` compatibility freeze tests pinning the `RGRAPH01` binary snapshot wire contract,
//! section IDs, 64-byte alignment, CRC32C checksum verification, and temporal AML cycles.

use rgraph_core::attrs::{EdgeAttrsBuilder, NodeAttrsBuilder};
use rgraph_core::delta::{DeltaEdge, DeltaOverlay};
use rgraph_core::engine::{QueryEngine, QuerySpec};
use rgraph_core::graph::{CancelToken, build_csr_with_hot_cols};
use rgraph_core::hash::crc32c;
use rgraph_core::hot_cols::MISSING_TIMESTAMP;
use rgraph_core::pack::{
    COMPAT_FLAG_CHECKSUM_CRC32C, COMPAT_FLAG_SORTED_CSR, COMPAT_FLAGS_MASK, ChecksumAlgo, FORMAT_VERSION,
    INCOMPAT_FLAG_COMPRESSED_CSR, INCOMPAT_FLAGS_MASK, MAGIC, OpenOptions, PackOptions, SECTION_OPTIONAL, SectionKind,
    VerifyMode, inspect_snapshot_bytes, open_snapshot_from_bytes_with_options, write_snapshot_to_vec_with_options,
};
use rgraph_core::query::CyclesQuery;
use rgraph_core::schema::{Direction, Schema};
use rgraph_core::snapshot::{Provenance, Snapshot};
use rgraph_core::temporal::TemporalBounds;

const HEADER_FIXED_BYTES: usize = 44;
const DIR_ENTRY_BYTES: usize = 40;

fn build_temporal_aml_snapshot() -> std::io::Result<Snapshot> {
    let mut s = Schema::new(0.0);
    s.tie_break_eps = 0.0;
    let acc = s.add_label("Account", false)?;
    let wire = s.add_edge_type("WIRE", 1.0, true)?;

    // Seed 0 has three directed rings:
    //  1. Valid chronological ring:  0 -> 1 (t=100) -> 2 (t=120) -> 0 (t=140)
    //  2. Out-of-order ring:         0 -> 3 (t=100) -> 4 (t=160) -> 0 (t=120)
    //  3. Missing-timestamp ring:    0 -> 5 (t=100) -> 6 (MISSING) -> 0 (t=140)
    let edges = [
        (0, 1, wire, Some(1.0)),
        (1, 2, wire, Some(1.0)),
        (2, 0, wire, Some(1.0)),
        (0, 3, wire, Some(1.0)),
        (3, 4, wire, Some(1.0)),
        (4, 0, wire, Some(1.0)),
        (0, 5, wire, Some(1.0)),
        (5, 6, wire, Some(1.0)),
        (6, 0, wire, Some(1.0)),
    ];
    let ts = [100, 120, 140, 100, 160, 120, 100, MISSING_TIMESTAMP, 140];
    let amt = [1_000.0, 980.0, 950.0, 2_000.0, 1_900.0, 1_850.0, 500.0, 500.0, 500.0];
    let g = build_csr_with_hot_cols(&s, 7, vec![acc; 7], &edges, None, Some(&ts), Some(&amt), None, None);

    let prov = Provenance { node_count: 7, edge_count: 9, created_at: 1_700_000_000, dataset: "v1-freeze".into() };
    Ok(Snapshot::from_parts(
        s,
        prov,
        g,
        NodeAttrsBuilder::new().finish(),
        EdgeAttrsBuilder::new().finish(),
        &["a0".into(), "a1".into(), "a2".into(), "a3".into(), "a4".into(), "a5".into(), "a6".into()],
        &[],
    ))
}

#[test]
fn rgraph01_v1_header_envelope_flags_alignment_and_crc32c_are_frozen() {
    // 1. Frozen wire constants.
    assert_eq!(MAGIC, b"RGRAPH01");
    assert_eq!(FORMAT_VERSION, 1);
    assert_eq!(INCOMPAT_FLAGS_MASK, 0x0000_FFFF);
    assert_eq!(INCOMPAT_FLAG_COMPRESSED_CSR, 1 << 0);
    assert_eq!(COMPAT_FLAGS_MASK, 0xFFFF_0000);
    assert_eq!(COMPAT_FLAG_SORTED_CSR, 1 << 16);
    assert_eq!(COMPAT_FLAG_CHECKSUM_CRC32C, 1 << 17);
    assert_eq!(SECTION_OPTIONAL, 1 << 0);

    // 2. Serialize a real snapshot with default v1 CRC32C options and inspect raw wire bytes.
    let snap = build_temporal_aml_snapshot().expect("build snapshot");
    let bytes = write_snapshot_to_vec_with_options(
        &snap,
        PackOptions { checksum: ChecksumAlgo::Crc32c, write_label_index: true },
    )
    .expect("serialize RGRAPH01 snapshot");

    // Fixed 44-byte header envelope.
    assert!(bytes.len() > HEADER_FIXED_BYTES);
    assert_eq!(&bytes[0..8], b"RGRAPH01");
    assert_eq!(u32::from_le_bytes(bytes[8..12].try_into().unwrap()), 1);

    let flags = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
    assert_ne!(flags & COMPAT_FLAG_CHECKSUM_CRC32C, 0);
    assert_ne!(flags & COMPAT_FLAG_SORTED_CSR, 0);
    assert_eq!(flags & INCOMPAT_FLAGS_MASK, 0);

    let node_count = u32::from_le_bytes(bytes[16..20].try_into().unwrap());
    let edge_count = u64::from_le_bytes(bytes[20..28].try_into().unwrap());
    let created_at = i64::from_le_bytes(bytes[28..36].try_into().unwrap());
    let section_count = u32::from_le_bytes(bytes[36..40].try_into().unwrap()) as usize;
    let dataset_len = u32::from_le_bytes(bytes[40..44].try_into().unwrap()) as usize;
    assert_eq!(node_count, 7);
    assert_eq!(edge_count, 9);
    assert_eq!(created_at, 1_700_000_000);
    assert_eq!(&bytes[HEADER_FIXED_BYTES..HEADER_FIXED_BYTES + dataset_len], b"v1-freeze");

    // Directory starts at 8-byte aligned offset after dataset string, followed by 8-byte CRC32C.
    let ds_end = HEADER_FIXED_BYTES + dataset_len;
    let dir_start = (ds_end + 7) & !7;
    let dir_end = dir_start + section_count * DIR_ENTRY_BYTES;
    let stored_hdr_cksum = u64::from_le_bytes(bytes[dir_end..dir_end + 8].try_into().unwrap());
    let computed_hdr_cksum = u64::from(crc32c(&bytes[..dir_end]));
    assert_eq!(stored_hdr_cksum, computed_hdr_cksum, "header+directory CRC32C mismatch");

    // Every non-empty section payload must start at a 64-byte aligned offset and verify CRC32C.
    let info = inspect_snapshot_bytes(&bytes, true).expect("inspect CRC32C snapshot");
    assert_eq!(info.format_version, 1);
    assert_eq!(info.checksum_algo, ChecksumAlgo::Crc32c);
    assert_eq!(info.header_checksum, Some(stored_hdr_cksum));
    assert_eq!(info.sections.len(), section_count);
    for entry in &info.sections {
        if entry.byte_len() > 0 {
            assert_eq!(entry.offset % 64, 0, "section {:?} offset {} is not 64-byte aligned", entry.kind, entry.offset);
            let start = usize::try_from(entry.offset).unwrap();
            let len = usize::try_from(entry.byte_len()).unwrap();
            let actual = u64::from(crc32c(&bytes[start..start + len]));
            assert_eq!(entry.checksum, actual, "section {:?} CRC32C mismatch", entry.kind);
        }
    }

    // 3. Bit-flip in header MUST fail even under VerifyMode::HeaderOnly (unconditional header check).
    let mut bad_header = bytes.clone();
    bad_header[20] ^= 0x01;
    let err_hdr = open_snapshot_from_bytes_with_options(
        std::sync::Arc::from(bad_header.as_slice()),
        OpenOptions { verify: VerifyMode::HeaderOnly },
    );
    assert!(err_hdr.is_err(), "corrupted header must be rejected unconditionally");

    // 4. Bit-flip inside a section payload MUST fail under VerifyMode::Full.
    let ts_sec = info.sections.iter().find(|s| s.kind == SectionKind::CsrArcTimestamps).expect("timestamps section");
    let mut bad_payload = bytes;
    let flip_pos = usize::try_from(ts_sec.offset).unwrap();
    bad_payload[flip_pos] ^= 0x80;
    let err_payload = open_snapshot_from_bytes_with_options(
        std::sync::Arc::from(bad_payload.as_slice()),
        OpenOptions { verify: VerifyMode::Full },
    );
    assert!(err_payload.is_err(), "corrupted section payload must fail VerifyMode::Full");
}

#[test]
fn rgraph01_v1_section_ids_are_frozen() {
    let expected: &[(u32, SectionKind, &str)] = &[
        (1, SectionKind::SchemaBlob, "schema"),
        (2, SectionKind::CsrOff, "csr.off"),
        (3, SectionKind::CsrAdj, "csr.adj"),
        (4, SectionKind::CsrEtype, "csr.etype"),
        (5, SectionKind::CsrArcWeights, "csr.arc_weights"),
        (6, SectionKind::NodeDegree, "node.degree"),
        (7, SectionKind::NodeLabel, "node.label"),
        (8, SectionKind::NodePenalty, "node.penalty"),
        (9, SectionKind::KeyBlob, "keys.blob"),
        (10, SectionKind::KeyOff, "keys.off"),
        (11, SectionKind::KeyHashes, "keys.hashes"),
        (12, SectionKind::KeyNodes, "keys.nodes"),
        (13, SectionKind::NameBlob, "names.blob"),
        (14, SectionKind::NameOff, "names.off"),
        (15, SectionKind::NodeAttrDictBlob, "node_attrs.dict.blob"),
        (16, SectionKind::NodeAttrDictOff, "node_attrs.dict.off"),
        (17, SectionKind::NodeAttrNodes, "node_attrs.nodes"),
        (18, SectionKind::NodeAttrNames, "node_attrs.names"),
        (19, SectionKind::NodeAttrTags, "node_attrs.tags"),
        (20, SectionKind::NodeAttrValues, "node_attrs.values"),
        (21, SectionKind::EdgeAttrDictBlob, "edge_attrs.dict.blob"),
        (22, SectionKind::EdgeAttrDictOff, "edge_attrs.dict.off"),
        (23, SectionKind::EdgeAttrPairs, "edge_attrs.pairs"),
        (24, SectionKind::EdgeAttrEtypes, "edge_attrs.etypes"),
        (25, SectionKind::EdgeAttrNames, "edge_attrs.names"),
        (26, SectionKind::EdgeAttrTags, "edge_attrs.tags"),
        (27, SectionKind::EdgeAttrValues, "edge_attrs.values"),
        (28, SectionKind::MetadataJson, "metadata.json"),
        (29, SectionKind::CsrArcTimestamps, "csr.arc_timestamps"),
        (30, SectionKind::CsrArcAmounts, "csr.arc_amounts"),
        (31, SectionKind::NodeHotCodes, "node.hot_codes"),
        (32, SectionKind::NodeHotScores, "node.hot_scores"),
        (33, SectionKind::HotColManifest, "hot_cols.manifest"),
        (34, SectionKind::HotColData, "hot_cols.data"),
        (35, SectionKind::LabelIndex, "node.label_index"),
        (36, SectionKind::CsrCompOff, "csr.comp_off"),
        (37, SectionKind::CsrCompData, "csr.comp_data"),
        (38, SectionKind::KeyRadixIndex, "keys.radix"),
        (41, SectionKind::GraphStats, "graph.stats"),
    ];

    assert_eq!(expected.len(), 39);
    for &(id, kind, name) in expected {
        assert_eq!(kind as u32, id, "discriminant mismatch for {name}");
        assert_eq!(SectionKind::from_u32(id), Some(kind), "from_u32 mismatch for {id}");
        assert_eq!(kind.name(), name, "name mismatch for section {id}");
    }
    for unassigned in [0u32, 39, 40, 42, 255] {
        assert_eq!(SectionKind::from_u32(unassigned), None, "unexpected section id {unassigned}");
    }
}

#[test]
fn temporal_aml_cycles_roundtrip_through_rgraph01_and_query_engine() {
    let snap = build_temporal_aml_snapshot().expect("build snapshot");
    let bytes = write_snapshot_to_vec_with_options(&snap, PackOptions::default()).expect("pack");
    let loaded = open_snapshot_from_bytes_with_options(
        std::sync::Arc::from(bytes.as_slice()),
        OpenOptions { verify: VerifyMode::Full },
    )
    .expect("reopen verified");

    // 1. Low-level CyclesQuery::temporal over reloaded CSR timestamps.
    let view = loaded.graph.view(loaded.schema.all_edge_types_mask(), 100, Direction::Outgoing);
    let q_res = CyclesQuery::new(0)
        .min_hops(2)
        .max_hops(4)
        .cost_cap(10.0)
        .temporal(TemporalBounds::monotonic().with_min_gap(15).with_max_gap(25))
        .run(view);
    assert_eq!(q_res.cycles.len(), 1);
    assert_eq!(q_res.cycles[0].nodes, vec![0, 1, 2, 0]);

    // 2. QueryEngine::cycles & cycles_json with JSON temporal options.
    let engine = QueryEngine::new(&loaded);
    let spec = QuerySpec::from_json(Some(
        r#"{"direction":"outgoing","minHops":2,"maxHops":4,"temporal":{"monotonic":true,"minGap":15,"maxGap":25}}"#,
    ))
    .expect("parse temporal cycles spec");
    let eng_res = engine.cycles(0, &spec, CancelToken::none()).expect("engine temporal cycles");
    assert_eq!(eng_res.cycles.len(), 1);
    assert_eq!(eng_res.cycles[0].nodes, vec![0, 1, 2, 0]);

    let json = engine.cycles_json(0, &spec, CancelToken::none()).expect("engine temporal cycles json");
    assert!(json.contains("\"key\":\"a1\"") && json.contains("\"key\":\"a2\""), "{json}");
    assert!(!json.contains("\"key\":\"a3\"") && !json.contains("\"key\":\"a5\""), "{json}");

    // 3. Delta overlay adds a chronological 2-hop return 1 -> 0 (t=120) and an invalid 3 -> 0 (t=90).
    let wire = loaded.schema.edge_type_by_name("WIRE").unwrap();
    let mut delta = DeltaOverlay::new();
    delta.add_edge(DeltaEdge::new(1, 0, wire).with_weight(1.0).with_timestamp(120)).unwrap();
    delta.add_edge(DeltaEdge::new(3, 0, wire).with_weight(1.0).with_timestamp(90)).unwrap();
    let d_engine = QueryEngine::new(&loaded).with_delta(&delta);
    let d_res = d_engine.cycles(0, &spec, CancelToken::none()).expect("delta temporal cycles");
    let rings: Vec<Vec<u32>> = d_res.cycles.iter().map(|p| p.nodes.clone()).collect();
    assert_eq!(rings, vec![vec![0, 1, 0], vec![0, 1, 2, 0]]);
}
