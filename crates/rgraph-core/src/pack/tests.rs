use std::fs;
use std::io::ErrorKind;
use std::sync::Arc;

use super::header::parse_header;
use super::*;
use crate::attrs::{AttrValue, EdgeAttrs, EdgeAttrsBuilder, NodeAttrs, NodeAttrsBuilder};
use crate::csr_codec;
use crate::graph::build_csr;
use crate::hot_cols::{HotColScope, NamedHotCol};
#[cfg(not(target_family = "wasm"))]
use crate::region::Region;
use crate::schema::Schema;
use crate::snapshot::{Provenance, Snapshot};

fn sample_snapshot() -> Snapshot {
    let mut schema = Schema::new(0.5);
    let l_person = schema.add_label("Person", false).unwrap();
    let l_company = schema.add_label("Company", true).unwrap();
    let e_knows = schema.add_edge_type("KNOWS", 1.0, false).unwrap();
    let e_works = schema.add_edge_type("WORKS_AT", 2.5, true).unwrap();

    let labels = vec![l_person, l_person, l_company];
    let edges = vec![(0, 1, e_knows, Some(0.75)), (1, 2, e_works, None)];
    let graph = build_csr(&schema, 3, labels, &edges, None);

    let mut nb = NodeAttrsBuilder::new();
    nb.push(0, "country", &AttrValue::String("DE".into()));
    nb.push(2, "employees", &AttrValue::Int(250));
    let node_attrs = nb.finish();

    let mut eb = EdgeAttrsBuilder::new();
    eb.push(1, 2, e_works, "role", &AttrValue::String("Engineer".into()));
    let edge_attrs = eb.finish();

    let prov = Provenance { node_count: 3, edge_count: 2, created_at: 1_700_000_000, dataset: "unit-test".into() };
    let keys = vec!["p-1".into(), "p-2".into(), "c-1".into()];
    let names = vec!["Alice".into(), "Bob".into(), "Acme Corp".into()];
    Snapshot::from_parts(schema, prov, graph, node_attrs, edge_attrs, &keys, &names)
}

#[test]
fn write_open_inspect_and_verify_roundtrip() {
    let snap = sample_snapshot();
    let path = std::env::temp_dir().join(format!("rgraph_pack_test_{}.rgraph", std::process::id()));
    let written = write_snapshot(&snap, &path).expect("write snapshot");
    assert!(written > 0);

    let info = inspect_snapshot(&path, true).expect("inspect verified");
    assert_eq!(info.provenance.node_count, 3);
    assert_eq!(info.provenance.edge_count, 2);
    assert_eq!(info.provenance.dataset, "unit-test");
    assert_eq!(info.schema, snap.schema);

    let loaded = open_snapshot_verified(&path, true).expect("open verified");
    assert!(loaded.mapped_bytes() > 0);
    assert_eq!(loaded.owned_bytes(), 0);
    assert_eq!(loaded.resolve_ref("Person:p-1"), Some(0));
    assert_eq!(loaded.resolve_ref("c-1"), Some(2));
    assert_eq!(loaded.name_of(2), "Acme Corp");
    assert_eq!(loaded.node_attrs.get(0, "country"), Some(AttrValue::String("DE".into())));
    assert_eq!(loaded.edge_attrs.get(1, 2, 1, "role"), Some(AttrValue::String("Engineer".into())));
    assert_eq!(loaded.graph.arc_explicit_weight(0), Some(0.75));

    drop(loaded);
    let _ = fs::remove_file(&path);
}

#[test]
fn corrupted_byte_detected_by_checksum() {
    let snap = sample_snapshot();
    let path = std::env::temp_dir().join(format!("rgraph_pack_corrupt_{}.rgraph", std::process::id()));
    write_snapshot(&snap, &path).expect("write");
    let mut bytes = fs::read(&path).expect("read");
    // Flip a byte inside the last section.
    let last = bytes.len() - 64;
    bytes[last] ^= 0xFF;
    fs::write(&path, &bytes).expect("rewrite");

    let err = open_snapshot_verified(&path, true).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    let _ = fs::remove_file(&path);
}

fn header_dir_start(bytes: &[u8]) -> usize {
    let dataset_len = u32::from_le_bytes(bytes[40..44].try_into().unwrap()) as usize;
    usize::try_from(align_up((HEADER_FIXED_BYTES + dataset_len) as u64, 8)).unwrap()
}

fn recompute_header_checksum(bytes: &mut [u8]) {
    if &bytes[0..8] != MAGIC {
        return;
    }
    let dir_start = header_dir_start(bytes);
    let section_count = u32::from_le_bytes(bytes[36..40].try_into().unwrap()) as usize;
    let dir_end = dir_start + section_count * DIR_ENTRY_BYTES;
    let flags = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
    let algo = ChecksumAlgo::from_header_flags(flags);
    let cksum = algo.hash(&bytes[..dir_end]);
    bytes[dir_end..dir_end + 8].copy_from_slice(&cksum.to_le_bytes());
}

#[test]
fn header_incompat_flags_rejected_and_compat_flags_accepted() {
    let snap = sample_snapshot();
    let path = std::env::temp_dir().join(format!("rgraph_pack_flags_{}.rgraph", std::process::id()));
    write_snapshot(&snap, &path).expect("write");
    let mut bytes = fs::read(&path).expect("read");

    // High-16-bit unknown compatible flag must be safely ignored when header checksum matches.
    let orig_flags = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
    assert_ne!(orig_flags & COMPAT_FLAG_SORTED_CSR, 0);
    bytes[12..16].copy_from_slice(&(orig_flags | (1u32 << 31)).to_le_bytes());
    recompute_header_checksum(&mut bytes);
    fs::write(&path, &bytes).expect("rewrite compat");
    assert!(inspect_snapshot(&path, true).is_ok());
    let loaded_sorted = open_snapshot_verified(&path, true).expect("open sorted");
    assert!(loaded_sorted.graph.is_sorted_csr());
    drop(loaded_sorted);

    // Clearing COMPAT_FLAG_SORTED_CSR simulates a legacy unsorted snapshot cleanly.
    bytes[12..16].copy_from_slice(&(orig_flags & !COMPAT_FLAG_SORTED_CSR).to_le_bytes());
    recompute_header_checksum(&mut bytes);
    fs::write(&path, &bytes).expect("rewrite legacy unsorted");
    let legacy_info = inspect_snapshot(&path, true).expect("legacy inspect");
    assert!(!legacy_info.sorted_csr);
    let legacy_snap = open_snapshot_verified(&path, true).expect("legacy open");
    assert!(!legacy_snap.graph.is_sorted_csr());
    drop(legacy_snap);

    // Unknown low-16-bit incompatible flag must be rejected.
    bytes[12..16].copy_from_slice(&(1u32 << 15).to_le_bytes());
    recompute_header_checksum(&mut bytes);
    fs::write(&path, &bytes).expect("rewrite incompat");
    let err = open_snapshot(&path).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(inspect_snapshot(&path, false).is_err());

    let _ = fs::remove_file(&path);
}

#[test]
fn unknown_optional_section_skipped_and_unknown_required_rejected() {
    let snap = sample_snapshot();
    let path = std::env::temp_dir().join(format!("rgraph_pack_opt_{}.rgraph", std::process::id()));
    write_snapshot(&snap, &path).expect("write");
    let orig = fs::read(&path).expect("read");

    let dir_start = header_dir_start(&orig);
    let old_count = u32::from_le_bytes(orig[36..40].try_into().unwrap()) as usize;
    let old_dir_end = dir_start + old_count * DIR_ENTRY_BYTES;
    let old_meta_end = old_dir_end + 8;
    let old_data_start = usize::try_from(align_up(old_meta_end as u64, SECTION_ALIGN)).unwrap();
    let new_count = old_count + 1;
    let new_dir_end = dir_start + new_count * DIR_ENTRY_BYTES;
    let new_meta_end = new_dir_end + 8;
    let new_data_start = usize::try_from(align_up(new_meta_end as u64, SECTION_ALIGN)).unwrap();
    let delta = (new_data_start - old_data_start) as u64;

    let build_with_unknown = |flags: u64| -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&orig[..dir_start]);
        out[36..40].copy_from_slice(&u32::try_from(new_count).unwrap().to_le_bytes());
        // Shift existing directory offsets by `delta`.
        for i in 0..old_count {
            let base = dir_start + i * DIR_ENTRY_BYTES;
            let mut entry = [0u8; DIR_ENTRY_BYTES];
            entry.copy_from_slice(&orig[base..base + DIR_ENTRY_BYTES]);
            let off = u64::from_le_bytes(entry[8..16].try_into().unwrap()) + delta;
            entry[8..16].copy_from_slice(&off.to_le_bytes());
            out.extend_from_slice(&entry);
        }
        // Append unknown kind 999 directory entry.
        let payload = b"{\"future\":true}";
        let payload_off = (new_data_start + (orig.len() - old_data_start)) as u64;
        let mut extra = [0u8; DIR_ENTRY_BYTES];
        extra[0..4].copy_from_slice(&999u32.to_le_bytes());
        extra[4..8].copy_from_slice(&1u32.to_le_bytes());
        extra[8..16].copy_from_slice(&payload_off.to_le_bytes());
        extra[16..24].copy_from_slice(&(payload.len() as u64).to_le_bytes());
        extra[24..32].copy_from_slice(&fnv1a_64(payload).to_le_bytes());
        extra[32..40].copy_from_slice(&flags.to_le_bytes());
        out.extend_from_slice(&extra);
        out.extend_from_slice(&0u64.to_le_bytes());
        recompute_header_checksum(&mut out);
        out.resize(new_data_start, 0);
        out.extend_from_slice(&orig[old_data_start..]);
        out.extend_from_slice(payload);
        out
    };

    // Optional unknown section must be skipped cleanly.
    fs::write(&path, build_with_unknown(SECTION_OPTIONAL)).expect("write optional");
    let info = inspect_snapshot(&path, true).expect("optional unknown section must be skipped");
    assert_eq!(info.sections.len(), old_count);
    let loaded = open_snapshot_verified(&path, true).expect("open with optional unknown section");
    assert_eq!(loaded.resolve_ref("p-1"), Some(0));
    drop(loaded);

    // Required unknown section (flags = 0) must fail.
    fs::write(&path, build_with_unknown(0)).expect("write required");
    let err = open_snapshot(&path).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(inspect_snapshot(&path, false).is_err());

    let _ = fs::remove_file(&path);
}

#[test]
fn duplicate_section_kind_rejected() {
    let snap = sample_snapshot();
    let path = std::env::temp_dir().join(format!("rgraph_pack_dup_{}.rgraph", std::process::id()));
    write_snapshot(&snap, &path).expect("write");
    let mut bytes = fs::read(&path).expect("read");

    let dir_start = header_dir_start(&bytes);
    // Overwrite second directory entry's kind with the first entry's kind (SchemaBlob = 1).
    let first_kind = bytes[dir_start..dir_start + 4].to_vec();
    bytes[dir_start + DIR_ENTRY_BYTES..dir_start + DIR_ENTRY_BYTES + 4].copy_from_slice(&first_kind);
    recompute_header_checksum(&mut bytes);
    fs::write(&path, &bytes).expect("rewrite dup");

    let err = open_snapshot(&path).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(err.to_string().contains("duplicate snapshot section kind"), "unexpected error: {err}");
    assert!(inspect_snapshot(&path, false).is_err());

    let _ = fs::remove_file(&path);
}

#[test]
fn inspect_verify_detects_structural_corruption_even_with_valid_checksum() {
    let snap = sample_snapshot();
    let path = std::env::temp_dir().join(format!("rgraph_pack_struct_{}.rgraph", std::process::id()));
    write_snapshot(&snap, &path).expect("write");
    let mut bytes = fs::read(&path).expect("read");

    let dir_start = header_dir_start(&bytes);
    let section_count = u32::from_le_bytes(bytes[36..40].try_into().unwrap()) as usize;
    let mut patched = false;
    for i in 0..section_count {
        let base = dir_start + i * DIR_ENTRY_BYTES;
        let raw_kind = u32::from_le_bytes(bytes[base..base + 4].try_into().unwrap());
        if raw_kind == SectionKind::CsrAdj as u32 {
            let offset = usize::try_from(u64::from_le_bytes(bytes[base + 8..base + 16].try_into().unwrap())).unwrap();
            let elem_len =
                usize::try_from(u64::from_le_bytes(bytes[base + 16..base + 24].try_into().unwrap())).unwrap();
            let byte_len = elem_len * 4;
            // Corrupt first neighbor node id to out-of-bounds 999, then fix its checksum!
            bytes[offset..offset + 4].copy_from_slice(&999u32.to_le_bytes());
            let flags = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
            let new_cksum = ChecksumAlgo::from_header_flags(flags).hash(&bytes[offset..offset + byte_len]);
            bytes[base + 24..base + 32].copy_from_slice(&new_cksum.to_le_bytes());
            recompute_header_checksum(&mut bytes);
            patched = true;
            break;
        }
    }
    assert!(patched);
    fs::write(&path, &bytes).expect("rewrite struct corrupt");

    // Checksums are valid, yet `inspect_snapshot(..., true)` MUST catch the out-of-bounds adj id!
    let err = inspect_snapshot(&path, true).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(err.to_string().contains("out-of-bounds"), "unexpected error: {err}");

    let _ = fs::remove_file(&path);
}

#[test]
fn refresh_snapshot_edges_preserves_explicit_degree_and_zero_copy_clones_mapped_cold() {
    let mut schema = Schema::new(0.5);
    let l_person = schema.add_label("Person", false).unwrap();
    let e_knows = schema.add_edge_type("KNOWS", 1.0, false).unwrap();
    let graph = build_csr(&schema, 3, vec![l_person; 3], &[(0, 1, e_knows, None)], Some(vec![100, 200, 300]));
    let mut nb = NodeAttrsBuilder::new();
    nb.push(0, "country", &AttrValue::String("US".into()));
    let prov = Provenance { node_count: 3, edge_count: 1, created_at: 1_700_000_000, dataset: "deg-test".into() };
    let snap = Snapshot::from_parts(
        schema,
        prov,
        graph,
        nb.finish(),
        EdgeAttrsBuilder::new().finish(),
        &["n0".into(), "n1".into(), "n2".into()],
        &["Alice".into(), "Bob".into(), "Carol".into()],
    );

    let path = std::env::temp_dir().join(format!("rgraph_pack_refresh_{}.rgraph", std::process::id()));
    write_snapshot(&snap, &path).expect("write");
    let mapped = open_snapshot(&path).expect("open mapped");
    assert_eq!(mapped.graph.degree(0), 100);
    assert_eq!(mapped.graph.degree(1), 200);
    assert_eq!(mapped.graph.degree(2), 300);

    let refreshed = refresh_snapshot_edges(&mapped, 1u64 << e_knows, &[(1, 2, e_knows, None)], EdgeAttrsBuilder::new());
    // Node 0 lost 1 edge (100 -> 99), node 1 lost 1 and gained 1 (200 -> 200), node 2 gained 1 (300 -> 301).
    assert_eq!(refreshed.graph.degree(0), 99);
    assert_eq!(refreshed.graph.degree(1), 200);
    assert_eq!(refreshed.graph.degree(2), 301);
    // Untouched cold sections (node_attrs, keys, names) were zero-copy cloned from mmap.
    assert_eq!(refreshed.node_attrs.owned_bytes(), 0);
    assert_eq!(refreshed.resolve_ref("n2"), Some(2));
    assert_eq!(refreshed.name_of(2), "Carol");
    assert_eq!(refreshed.node_attrs.get(0, "country"), Some(AttrValue::String("US".into())));

    drop(refreshed);
    drop(mapped);
    let _ = fs::remove_file(&path);
}

fn patch_section_and_rechecksum(bytes: &mut [u8], target_kind: SectionKind, patch: impl FnOnce(&mut [u8])) {
    let dir_start = header_dir_start(bytes);
    let section_count = u32::from_le_bytes(bytes[36..40].try_into().unwrap()) as usize;
    for i in 0..section_count {
        let base = dir_start + i * DIR_ENTRY_BYTES;
        let raw_kind = u32::from_le_bytes(bytes[base..base + 4].try_into().unwrap());
        if raw_kind == target_kind as u32 {
            let elem_size = u32::from_le_bytes(bytes[base + 4..base + 8].try_into().unwrap()) as usize;
            let offset = usize::try_from(u64::from_le_bytes(bytes[base + 8..base + 16].try_into().unwrap())).unwrap();
            let elem_len =
                usize::try_from(u64::from_le_bytes(bytes[base + 16..base + 24].try_into().unwrap())).unwrap();
            let byte_len = elem_size * elem_len;
            patch(&mut bytes[offset..offset + byte_len]);
            let flags = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
            let new_cksum = ChecksumAlgo::from_header_flags(flags).hash(&bytes[offset..offset + byte_len]);
            bytes[base + 24..base + 32].copy_from_slice(&new_cksum.to_le_bytes());
            recompute_header_checksum(bytes);
            return;
        }
    }
    panic!("section {target_kind:?} not found");
}

#[test]
fn inspect_verify_detects_corrupt_attribute_structure_with_valid_checksum() {
    let snap = sample_snapshot();
    let path = std::env::temp_dir().join(format!("rgraph_pack_attr_corrupt_{}.rgraph", std::process::id()));
    write_snapshot(&snap, &path).expect("write");
    let orig = fs::read(&path).expect("read");

    // 1. Unsorted `node_attrs.nodes` (swap [0, 2] -> [2, 0]) with valid checksum.
    let mut unsorted = orig.clone();
    patch_section_and_rechecksum(&mut unsorted, SectionKind::NodeAttrNodes, |sec| {
        sec[0..4].copy_from_slice(&2u32.to_le_bytes());
        sec[4..8].copy_from_slice(&0u32.to_le_bytes());
    });
    fs::write(&path, &unsorted).expect("write unsorted");
    let err = inspect_snapshot(&path, true).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(err.to_string().contains("unsorted"), "unexpected error: {err}");

    // 2. Invalid `node_attrs.tags` byte (99) with valid checksum.
    let mut bad_tag = orig.clone();
    patch_section_and_rechecksum(&mut bad_tag, SectionKind::NodeAttrTags, |sec| {
        sec[0] = 99;
    });
    fs::write(&path, &bad_tag).expect("write bad tag");
    let err = inspect_snapshot(&path, true).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(err.to_string().contains("value tag"), "unexpected error: {err}");

    // 3. Out-of-bounds string dictionary index in `node_attrs.values` with valid checksum.
    let mut bad_str_id = orig;
    patch_section_and_rechecksum(&mut bad_str_id, SectionKind::NodeAttrValues, |sec| {
        sec[0..8].copy_from_slice(&999u64.to_le_bytes());
    });
    fs::write(&path, &bad_str_id).expect("write bad str id");
    let err = inspect_snapshot(&path, true).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(err.to_string().contains("string value id"), "unexpected error: {err}");

    let _ = fs::remove_file(&path);
}

#[cfg(not(target_family = "wasm"))]
#[test]
fn parallel_checksum_path_verifies_and_detects_corruption_for_large_sections() {
    // 140_000 nodes gives >= 2 sections >= 1 MiB (KeyOff/NameOff/KeyHashes are 140k * 8B > 1.1 MiB),
    // exercising the multi-threaded `large_indices.len() > 1` branch in both write and verify.
    let mut schema = Schema::new(0.0);
    let l = schema.add_label("N", false).unwrap();
    let e = schema.add_edge_type("E", 1.0, false).unwrap();
    let n = 140_000usize;
    let graph = build_csr(&schema, n, vec![l; n], &[(0, 1, e, None), (1, 2, e, None)], None);
    let prov = Provenance {
        node_count: u32::try_from(n).unwrap(),
        edge_count: 2,
        created_at: 1_700_000_000,
        dataset: "big".into(),
    };
    let snap = Snapshot::from_regions(
        schema,
        prov,
        graph,
        NodeAttrs::default(),
        EdgeAttrs::default(),
        Region::default(),
        vec![0u64; n + 1].into(),
        Region::default(),
        Region::default(),
        Region::default(),
        vec![0u64; n + 1].into(),
        0,
    );

    let path = std::env::temp_dir().join(format!("rgraph_pack_parallel_{}.rgraph", std::process::id()));
    write_snapshot(&snap, &path).expect("write large snapshot");

    let info = inspect_snapshot(&path, true).expect("parallel verify must succeed");
    let large_count = info.sections.iter().filter(|s| s.byte_len() >= PARALLEL_CHECKSUM_MIN_BYTES as u64).count();
    assert!(large_count >= 2, "expected >= 2 sections >= 1 MiB, got {large_count}");

    // Corrupt one byte inside a >= 1 MiB section without updating its checksum.
    let mut bytes = fs::read(&path).expect("read large snapshot");
    let big_sec =
        info.sections.iter().find(|s| s.byte_len() >= PARALLEL_CHECKSUM_MIN_BYTES as u64).expect("large section");
    bytes[usize::try_from(big_sec.offset).unwrap()] ^= 0x55;
    fs::write(&path, &bytes).expect("rewrite corrupt large");

    let err = inspect_snapshot(&path, true).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(err.to_string().contains("checksum mismatch"), "unexpected error: {err}");

    let _ = fs::remove_file(&path);
}

#[test]
fn open_snapshot_from_bytes_and_inspect_bytes_roundtrip() {
    let snap = sample_snapshot();
    let raw = write_snapshot_to_vec(&snap).expect("serialize to vec");
    let info = inspect_snapshot_bytes(&raw, true).expect("inspect bytes");
    assert_eq!(info.provenance.node_count, 3);
    assert_eq!(info.provenance.edge_count, 2);
    assert_eq!(info.provenance.dataset, "unit-test");

    let loaded = open_snapshot_from_bytes(Arc::from(raw.clone()), true).expect("open from bytes");
    assert_eq!(loaded.resolve_ref("Person:p-1"), Some(0));
    assert_eq!(loaded.resolve_ref("c-1"), Some(2));
    assert_eq!(loaded.name_of(2), "Acme Corp");
    assert_eq!(loaded.node_attrs.get(0, "country"), Some(AttrValue::String("DE".into())));
    assert_eq!(loaded.edge_attrs.get(1, 2, 1, "role"), Some(AttrValue::String("Engineer".into())));
    assert_eq!(loaded.graph.arc_explicit_weight(0), Some(0.75));

    // Corrupt a byte and ensure verification rejects it.
    let mut corrupt = raw;
    let last = corrupt.len() - 64;
    corrupt[last] ^= 0xFF;
    let err = open_snapshot_from_bytes(Arc::from(corrupt), true).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
}

#[test]
fn sorted_csr_flag_verified_against_unsorted_rows() {
    let snap = sample_snapshot();
    // Node 1 has two arcs: (0, e_knows, rev) and (2, e_works, fwd).
    let mut raw = write_snapshot_to_vec(&snap).expect("serialize");
    let flags = u32::from_le_bytes(raw[12..16].try_into().unwrap());
    assert_ne!(flags & COMPAT_FLAG_SORTED_CSR, 0);

    // Swap node 1's two etype bytes so node 1's row becomes unsorted, and update checksum.
    let r1 = snap.graph.arcs(1);
    assert_eq!(r1.len(), 2);
    patch_section_and_rechecksum(&mut raw, SectionKind::CsrEtype, |sec| {
        sec.swap(r1.start, r1.start + 1);
    });
    let err = open_snapshot_from_bytes(Arc::from(raw.clone()), true).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(err.to_string().contains("unsorted CSR"), "unexpected error: {err}");

    // Clearing COMPAT_FLAG_SORTED_CSR lets the unsorted row open cleanly as legacy unsorted.
    raw[12..16].copy_from_slice(&(flags & !COMPAT_FLAG_SORTED_CSR).to_le_bytes());
    recompute_header_checksum(&mut raw);
    let loaded = open_snapshot_from_bytes(Arc::from(raw), true).expect("open legacy unsorted");
    assert!(!loaded.graph.is_sorted_csr());
}

#[test]
fn crc32c_and_legacy_fnv1a_checksums_roundtrip_and_detect_corruption() {
    let snap = sample_snapshot();

    // Default writer uses CRC32C and sets COMPAT_FLAG_CHECKSUM_CRC32C.
    let crc_raw = write_snapshot_to_vec(&snap).expect("write crc32c");
    let crc_info = inspect_snapshot_bytes(&crc_raw, true).expect("inspect crc32c");
    assert_eq!(crc_info.checksum_algo, ChecksumAlgo::Crc32c);
    assert!(crc_info.sorted_csr);
    let crc_loaded = open_snapshot_from_bytes(Arc::from(crc_raw.clone()), true).expect("open crc32c");
    assert_eq!(crc_loaded.resolve_ref("Person:p-1"), Some(0));

    // Explicit FNV-1a-64 writer omits COMPAT_FLAG_CHECKSUM_CRC32C.
    let fnv_raw = write_snapshot_to_vec_with_checksum(&snap, ChecksumAlgo::Fnv1a64).expect("write fnv1a");
    let fnv_flags = u32::from_le_bytes(fnv_raw[12..16].try_into().unwrap());
    assert_eq!(fnv_flags & COMPAT_FLAG_CHECKSUM_CRC32C, 0);
    let fnv_info = inspect_snapshot_bytes(&fnv_raw, true).expect("inspect fnv1a");
    assert_eq!(fnv_info.checksum_algo, ChecksumAlgo::Fnv1a64);
    let fnv_loaded = open_snapshot_from_bytes(Arc::from(fnv_raw.clone()), true).expect("open fnv1a");
    assert_eq!(fnv_loaded.resolve_ref("Person:p-1"), Some(0));

    // Flipping the CRC32C flag on an FNV-1a snapshot must fail checksum verification.
    let mut wrong_flag = fnv_raw;
    wrong_flag[12..16].copy_from_slice(&(fnv_flags | COMPAT_FLAG_CHECKSUM_CRC32C).to_le_bytes());
    let err = inspect_snapshot_bytes(&wrong_flag, true).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(err.to_string().contains("CRC32C"), "unexpected error: {err}");

    // File-based write_snapshot_with_checksum roundtrip.
    let path = std::env::temp_dir().join(format!("rgraph_pack_fnv_{}.rgraph", std::process::id()));
    write_snapshot_with_checksum(&snap, &path, ChecksumAlgo::Fnv1a64).expect("write fnv1a file");
    let file_info = inspect_snapshot(&path, true).expect("inspect fnv1a file");
    assert_eq!(file_info.checksum_algo, ChecksumAlgo::Fnv1a64);
    let _ = fs::remove_file(&path);
}

#[test]
fn hot_columns_roundtrip_optional_sections_and_refresh() {
    let mut schema = Schema::new(0.0);
    let acc = schema.add_label("Account", false).unwrap();
    let wire = schema.add_edge_type("WIRE", 1.0, true).unwrap();
    let owns = schema.add_edge_type("OWNS", 1.0, true).unwrap();

    let edges = vec![(0, 2, wire, Some(1.5)), (0, 1, owns, None), (1, 2, wire, Some(2.0))];
    let ts = vec![1_700_000_100i64, crate::hot_cols::MISSING_TIMESTAMP, 1_700_000_200];
    let amt = vec![250.5f64, crate::hot_cols::MISSING_AMOUNT, 9999.75];
    let codes = vec![10u32, 0, 20];
    let scores = vec![0.15f32, f32::NAN, 0.92];

    let graph = crate::graph::build_csr_with_hot_cols(
        &schema,
        3,
        vec![acc; 3],
        &edges,
        None,
        Some(&ts),
        Some(&amt),
        Some(codes),
        Some(scores),
    );
    let prov = Provenance { node_count: 3, edge_count: 3, created_at: 1_700_000_000, dataset: "hot-cols".into() };
    let snap = Snapshot::from_parts(
        schema,
        prov,
        graph,
        NodeAttrs::default(),
        EdgeAttrs::default(),
        &["a0".into(), "a1".into(), "a2".into()],
        &[],
    );

    let raw = write_snapshot_to_vec(&snap).expect("serialize hot cols");
    let info = inspect_snapshot_bytes(&raw, true).expect("inspect hot cols");
    let opt_kinds: Vec<SectionKind> =
        info.sections.iter().filter(|s| (s.flags & SECTION_OPTIONAL) != 0).map(|s| s.kind).collect();
    assert!(opt_kinds.contains(&SectionKind::CsrArcTimestamps));
    assert!(opt_kinds.contains(&SectionKind::CsrArcAmounts));
    assert!(opt_kinds.contains(&SectionKind::NodeHotCodes));
    assert!(opt_kinds.contains(&SectionKind::NodeHotScores));

    let loaded = open_snapshot_from_bytes(Arc::from(raw), true).expect("open hot cols");
    assert!(loaded.graph.has_arc_timestamps());
    assert!(loaded.graph.has_arc_amounts());
    assert!(loaded.graph.has_node_hot_codes());
    assert!(loaded.graph.has_node_hot_scores());
    assert_eq!(loaded.graph.node_hot_code(0), 10);
    assert_eq!(loaded.graph.node_hot_code(1), 0);
    assert_eq!(loaded.graph.node_hot_code(2), 20);
    assert!((loaded.graph.node_hot_score(0).unwrap() - 0.15).abs() < 1e-6);
    assert_eq!(loaded.graph.node_hot_score(1), None);
    assert!((loaded.graph.node_hot_score(2).unwrap() - 0.92).abs() < 1e-6);

    let arc_02 = loaded.graph.find_arc_exact(0, 2, wire, true).expect("arc 0->2");
    assert_eq!(loaded.graph.arc_timestamp(arc_02), Some(1_700_000_100));
    assert_eq!(loaded.graph.arc_amount(arc_02), Some(250.5));
    let arc_20 = loaded.graph.find_arc_exact(2, 0, wire, false).expect("rev arc 2->0");
    assert_eq!(loaded.graph.arc_timestamp(arc_20), Some(1_700_000_100));
    assert_eq!(loaded.graph.arc_amount(arc_20), Some(250.5));

    let arc_01 = loaded.graph.find_arc_exact(0, 1, owns, true).expect("arc 0->1");
    assert_eq!(loaded.graph.arc_timestamp(arc_01), None);
    assert_eq!(loaded.graph.arc_amount(arc_01), None);

    // Refreshing OWNS preserves untouched WIRE timestamps/amounts and node hot columns.
    let refreshed = refresh_snapshot_edges(&loaded, 1u64 << owns, &[(2, 1, owns, None)], EdgeAttrsBuilder::new());
    assert_eq!(refreshed.graph.node_hot_code(0), 10);
    assert_eq!(refreshed.graph.node_hot_code(2), 20);
    let r_arc_02 = refreshed.graph.find_arc_exact(0, 2, wire, true).expect("refreshed arc 0->2");
    assert_eq!(refreshed.graph.arc_timestamp(r_arc_02), Some(1_700_000_100));
    assert_eq!(refreshed.graph.arc_amount(r_arc_02), Some(250.5));
}

#[test]
fn parse_header_rejects_excessive_section_count_and_overlapping_sections() {
    let snap = sample_snapshot();
    let raw = write_snapshot_to_vec(&snap).expect("serialize");

    // 1. Section count > MAX_SECTION_COUNT (256) rejected immediately.
    let mut too_many = raw.clone();
    too_many[36..40].copy_from_slice(&257u32.to_le_bytes());
    let err = parse_header(&too_many).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(err.to_string().contains("exceeds maximum"), "unexpected error: {err}");

    // 2. Overlapping non-empty section byte ranges rejected (even with valid header checksum).
    let mut overlap = raw;
    let dir_start = header_dir_start(&overlap);
    let section_count = u32::from_le_bytes(overlap[36..40].try_into().unwrap()) as usize;
    // Find two distinct non-empty sections and point the second at the first's offset.
    let mut non_empty_bases = Vec::new();
    for i in 0..section_count {
        let base = dir_start + i * DIR_ENTRY_BYTES;
        let elem_size = u32::from_le_bytes(overlap[base + 4..base + 8].try_into().unwrap());
        let elem_len = u64::from_le_bytes(overlap[base + 16..base + 24].try_into().unwrap());
        if u64::from(elem_size) * elem_len > 0 {
            non_empty_bases.push(base);
        }
    }
    assert!(non_empty_bases.len() >= 2);
    let first_off = u64::from_le_bytes(overlap[non_empty_bases[0] + 8..non_empty_bases[0] + 16].try_into().unwrap());
    overlap[non_empty_bases[1] + 8..non_empty_bases[1] + 16].copy_from_slice(&first_off.to_le_bytes());
    recompute_header_checksum(&mut overlap);
    let err = parse_header(&overlap).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(err.to_string().contains("overlapping"), "unexpected error: {err}");
}

#[test]
fn unverified_open_still_enforces_structural_safety_invariants() {
    let snap = sample_snapshot();
    let raw = write_snapshot_to_vec(&snap).expect("serialize");

    // 1. Out-of-bounds adj node id rejected even when verify == false.
    let mut bad_adj = raw.clone();
    patch_section_and_rechecksum(&mut bad_adj, SectionKind::CsrAdj, |sec| {
        sec[0..4].copy_from_slice(&999u32.to_le_bytes());
    });
    assert!(open_snapshot_from_bytes(Arc::from(bad_adj), false).is_err());

    // 2. Out-of-bounds etype id rejected even when verify == false.
    let mut bad_et = raw.clone();
    patch_section_and_rechecksum(&mut bad_et, SectionKind::CsrEtype, |sec| {
        sec[0] = 63;
    });
    assert!(open_snapshot_from_bytes(Arc::from(bad_et), false).is_err());

    // 3. Out-of-bounds key_nodes entry rejected even when verify == false.
    let mut bad_kn = raw.clone();
    patch_section_and_rechecksum(&mut bad_kn, SectionKind::KeyNodes, |sec| {
        sec[0..4].copy_from_slice(&999u32.to_le_bytes());
    });
    assert!(open_snapshot_from_bytes(Arc::from(bad_kn), false).is_err());

    // 4. Negative explicit arc weight rejected even when verify == false.
    let mut bad_w = raw;
    patch_section_and_rechecksum(&mut bad_w, SectionKind::CsrArcWeights, |sec| {
        sec[0..4].copy_from_slice(&(-5.0f32).to_le_bytes());
    });
    assert!(open_snapshot_from_bytes(Arc::from(bad_w), false).is_err());
}

#[test]
fn refresh_snapshot_edges_merges_untouched_edge_attrs_and_recomputes_degrees() {
    let snap = sample_snapshot();
    // `sample_snapshot` has KNOWS (0->1) and WORKS_AT (1->2, attr role="Engineer").
    // Refreshing KNOWS with an empty EdgeAttrsBuilder must preserve untouched WORKS_AT edge attrs!
    let mut new_knows_attrs = EdgeAttrsBuilder::new();
    new_knows_attrs.push(0, 2, 0, "since", &AttrValue::Int(2024));
    let refreshed = refresh_snapshot_edges(&snap, 1u64 << 0, &[(0, 2, 0, None)], new_knows_attrs);
    assert_eq!(refreshed.edge_attrs.get(1, 2, 1, "role"), Some(AttrValue::String("Engineer".into())));
    assert_eq!(refreshed.edge_attrs.get(0, 2, 0, "since"), Some(AttrValue::Int(2024)));
    assert_eq!(refreshed.graph.degree(0), 1);
    assert_eq!(refreshed.graph.degree(1), 1);
    assert_eq!(refreshed.graph.degree(2), 2);
}

#[test]
fn rgraph01_header_directory_checksum_detects_all_metadata_tampering() {
    let snap = sample_snapshot();
    let raw = write_snapshot_to_vec(&snap).expect("write rgraph01");
    assert_eq!(&raw[0..8], MAGIC);
    let info = inspect_snapshot_bytes(&raw, true).expect("inspect rgraph01");
    assert_eq!(info.format_version, FORMAT_VERSION);
    assert!(info.header_checksum.is_some());
    assert!(info.has_label_index);

    // Tamper with created_at timestamp in header -> rejected even with verify == false!
    let mut bad_ts = raw.clone();
    bad_ts[28] ^= 0x01;
    let err = open_snapshot_from_bytes(Arc::from(bad_ts), false).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(err.to_string().contains("header/directory integrity checksum mismatch"), "{err}");

    // Tamper with dataset name byte in header -> rejected.
    let mut bad_dataset = raw.clone();
    bad_dataset[44] ^= 0x20;
    assert!(open_snapshot_from_bytes(Arc::from(bad_dataset), false).is_err());

    // Tamper with a directory entry's section_flags -> rejected.
    let mut bad_dir = raw.clone();
    let dir_start = header_dir_start(&bad_dir);
    bad_dir[dir_start + 32] ^= 0x01;
    assert!(open_snapshot_from_bytes(Arc::from(bad_dir), false).is_err());

    // Tamper with stored header_dir_checksum itself -> rejected.
    let mut bad_cksum = raw;
    let section_count = u32::from_le_bytes(bad_cksum[36..40].try_into().unwrap()) as usize;
    let dir_end = dir_start + section_count * DIR_ENTRY_BYTES;
    bad_cksum[dir_end] ^= 0x80;
    assert!(inspect_snapshot_bytes(&bad_cksum, false).is_err());
}

#[test]
fn rgraph01_named_hot_cols_and_label_index_roundtrip() {
    let mut schema = Schema::new(0.0);
    schema.tie_break_eps = 0.0;
    let acc = schema.add_label("Account", false).unwrap();
    let org = schema.add_label("Org", false).unwrap();
    let wire = schema.add_edge_type("WIRE", 1.0, true).unwrap();

    let edges =
        vec![(0, 1, wire, Some(1.0)), (1, 3, wire, Some(1.0)), (0, 2, wire, Some(2.0)), (2, 3, wire, Some(2.0))];
    let named_edges = vec![
        crate::hot_cols::NamedEdgeHotInput::U32 { name: "currency_id".into(), values: vec![840, 840, 978, 978] },
        crate::hot_cols::NamedEdgeHotInput::F64 { name: "fee_usd".into(), values: vec![1.5, 2.5, 10.0, 20.0] },
    ];
    let named_nodes = vec![
        NamedHotCol::node_i64("onboarded_ts", vec![100, 200, 300, 400]),
        NamedHotCol::node_f32("kyc_tier", vec![1.0, 2.0, 3.0, 1.0]),
    ];
    let graph = crate::graph::build_csr_with_named_hot_cols(
        &schema,
        4,
        vec![acc, acc, org, acc],
        &edges,
        None,
        None,
        None,
        None,
        None,
        &named_edges,
        named_nodes,
    );
    let prov = Provenance { node_count: 4, edge_count: 4, created_at: 1_700_000_000, dataset: "v2-test".into() };
    let snap = Snapshot::from_parts(
        schema,
        prov,
        graph,
        NodeAttrs::default(),
        EdgeAttrs::default(),
        &["a0".into(), "a1".into(), "o2".into(), "a3".into()],
        &["Alpha".into(), "Beta".into(), "Gamma Org".into(), "Delta".into()],
    );

    // 1. Optional write_label_index=false omits LabelIndex while keeping full RGRAPH01 checksums.
    let no_idx_bytes = write_snapshot_to_vec_with_options(
        &snap,
        PackOptions { checksum: ChecksumAlgo::Crc32c, write_label_index: false },
    )
    .expect("write without label index");
    assert_eq!(&no_idx_bytes[0..8], MAGIC);
    let no_idx_info = inspect_snapshot_bytes(&no_idx_bytes, true).expect("inspect without label index");
    assert_eq!(no_idx_info.format_version, FORMAT_VERSION);
    assert!(no_idx_info.header_checksum.is_some());
    assert!(!no_idx_info.has_label_index);
    let no_idx_loaded = open_snapshot_from_bytes(Arc::from(no_idx_bytes), true).expect("open without label index");
    assert!(!no_idx_loaded.has_label_index());
    assert_eq!(no_idx_loaded.label_node_count(acc), 3);
    assert_eq!(no_idx_loaded.label_node_count(org), 1);

    // 2. Default RGRAPH01 write & zero-copy mmap read preserves named hot columns + compressed label index.
    let path = std::env::temp_dir().join(format!("rgraph_v1_hot_{}.rgraph", std::process::id()));
    write_snapshot(&snap, &path).expect("write rgraph01 file");
    let v1_info = inspect_snapshot(&path, true).expect("inspect rgraph01 file");
    assert_eq!(v1_info.format_version, FORMAT_VERSION);
    assert!(v1_info.header_checksum.is_some());
    assert!(v1_info.has_label_index);
    assert_eq!(v1_info.named_hot_cols.len(), 4);

    let v2_loaded = open_snapshot_verified(&path, true).expect("open rgraph01 file");
    assert_eq!(v2_loaded.owned_bytes(), 0, "named hot cols and label index must be zero-copy mapped");
    assert!(v2_loaded.has_label_index());
    assert_eq!(v2_loaded.label_node_count(acc), 3);
    assert_eq!(v2_loaded.label_node_count(org), 1);
    assert_eq!(v2_loaded.top_degree_nodes(Some(org), 5), vec![2]);
    assert_eq!(v2_loaded.search_nodes("gamma", Some(org), 5, crate::CancelToken::none()), vec![2]);
    assert_eq!(v2_loaded.graph.node_hot_i64("onboarded_ts", 2), Some(300));
    assert_eq!(v2_loaded.graph.node_hot_f32("kyc_tier", 2), Some(3.0));

    // Named hot column predicate pushdown: require currency_id == 978 -> forces route 0 -> 2 -> 3!
    let allowed_cur = [978u32];
    let named_preds = [crate::hot_cols::NamedHotPredicate {
        name: "currency_id",
        scope: HotColScope::Arc,
        bound: crate::hot_cols::HotColBound::U32In(&allowed_cur),
    }];
    let pred = crate::hot_cols::EdgePredicate::new().with_named(&named_preds);
    let view =
        v2_loaded.graph.view(v2_loaded.schema.all_edge_types_mask(), 100, crate::Direction::Outgoing).with_filter(pred);
    let mut sc = crate::Searcher::new(4);
    let (path_res, _) = crate::PairQuery::new(0, 3).max_hops(4).cost_cap(20.0).run(&mut sc, view);
    assert_eq!(path_res.unwrap().nodes, vec![0, 2, 3]);

    // Refreshing an unrelated edge type preserves BOTH node-scoped and arc-scoped NamedHotCols!
    let mut s2 = v2_loaded.schema.clone();
    let owns = s2.add_edge_type("OWNS", 1.0, true).unwrap();
    let _ = owns;
    let refreshed = refresh_snapshot_edges(&v2_loaded, 1u64 << 1, &[], EdgeAttrsBuilder::new());
    assert_eq!(refreshed.graph.node_hot_i64("onboarded_ts", 2), Some(300));
    let ref_arc = refreshed.graph.find_arc_exact(0, 2, wire, true).expect("refreshed arc 0->2");
    assert_eq!(refreshed.graph.arc_hot_u32("currency_id", ref_arc), Some(978));
    assert_eq!(refreshed.graph.arc_hot_f64("fee_usd", ref_arc), Some(10.0));

    drop(v2_loaded);
    let _ = fs::remove_file(&path);
}

#[test]
fn rgraph01_rejects_unaligned_and_overlapping_named_hot_cols() {
    let mut schema = Schema::new(0.0);
    let acc = schema.add_label("Account", false).unwrap();
    let wire = schema.add_edge_type("WIRE", 1.0, true).unwrap();
    let named_nodes =
        vec![NamedHotCol::node_i64("col_a", vec![10, 20, 30]), NamedHotCol::node_i64("col_b", vec![40, 50, 60])];
    let graph = crate::graph::build_csr_with_named_hot_cols(
        &schema,
        3,
        vec![acc; 3],
        &[(0, 1, wire, None), (1, 2, wire, None)],
        None,
        None,
        None,
        None,
        None,
        &[],
        named_nodes,
    );
    let prov = Provenance { node_count: 3, edge_count: 2, created_at: 0, dataset: "hc-corrupt".into() };
    let snap = Snapshot::from_parts(
        schema,
        prov,
        graph,
        NodeAttrs::default(),
        EdgeAttrs::default(),
        &["a0".into(), "a1".into(), "a2".into()],
        &[],
    );
    let raw = write_snapshot_to_vec(&snap).expect("write");

    // 1. Overlapping rel_offset: point col_b at rel_offset = 0 (same as col_a).
    // Manifest layout: 8B hdr, col_a = 8B + 5B("col_a") + 16B = 29B (ends at 37),
    // col_b = 8B + 5B("col_b") + rel_offset@50..58 + elem_len@58..66.
    let mut overlap = raw.clone();
    patch_section_and_rechecksum(&mut overlap, SectionKind::HotColManifest, |sec| {
        sec[50..58].copy_from_slice(&0u64.to_le_bytes());
    });
    let err = open_snapshot_from_bytes(Arc::from(overlap), false).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(err.to_string().contains("overlapping"), "unexpected error: {err}");

    // 2. Unaligned rel_offset = 1 for col_a (i64 requires 8-byte alignment).
    let mut unaligned = raw;
    patch_section_and_rechecksum(&mut unaligned, SectionKind::HotColManifest, |sec| {
        sec[21..29].copy_from_slice(&1u64.to_le_bytes());
    });
    let err = open_snapshot_from_bytes(Arc::from(unaligned), false).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(err.to_string().contains("aligned"), "unexpected error: {err}");
}

fn clear_section_len_in_dir(bytes: &mut [u8], target_kind: SectionKind) {
    let dir_start = header_dir_start(bytes);
    let section_count = u32::from_le_bytes(bytes[36..40].try_into().unwrap()) as usize;
    let flags = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
    let empty_cksum = ChecksumAlgo::from_header_flags(flags).hash(&[]);
    for i in 0..section_count {
        let base = dir_start + i * DIR_ENTRY_BYTES;
        let raw_kind = u32::from_le_bytes(bytes[base..base + 4].try_into().unwrap());
        if raw_kind == target_kind as u32 {
            bytes[base + 16..base + 24].copy_from_slice(&0u64.to_le_bytes());
            bytes[base + 24..base + 32].copy_from_slice(&empty_cksum.to_le_bytes());
            recompute_header_checksum(bytes);
            return;
        }
    }
    panic!("section {target_kind:?} not found");
}

#[test]
fn verify_mode_header_only_graph_stats_and_legacy_fallback() {
    let snap = sample_snapshot();
    let raw = write_snapshot_to_vec(&snap).expect("serialize");

    // 1. With GraphStats present, HeaderOnly preserves exact min_explicit_weight (0.75) and LabelIndex.
    let ho =
        open_snapshot_from_bytes_with_options(Arc::from(raw.clone()), OpenOptions { verify: VerifyMode::HeaderOnly })
            .expect("HeaderOnly open");
    assert!((ho.graph.min_explicit_weight() - 0.75).abs() < 1e-12);
    assert!(ho.has_label_index());
    assert_eq!(ho.label_node_count(1), 2);
    assert_eq!(ho.label_node_count(2), 1);

    // 2. Legacy weighted snapshot WITHOUT GraphStats:
    //    - HeaderOnly MUST fall back to f64::MIN_POSITIVE (NEVER 0.0) so pruning at rem == 0.0 works.
    //    - Structural / Full still scan arc_weights and recover exact 0.75.
    let mut legacy = raw.clone();
    clear_section_len_in_dir(&mut legacy, SectionKind::GraphStats);
    let legacy_ho = open_snapshot_from_bytes_with_options(
        Arc::from(legacy.clone()),
        OpenOptions { verify: VerifyMode::HeaderOnly },
    )
    .expect("legacy HeaderOnly open");
    assert_eq!(legacy_ho.graph.min_explicit_weight(), f64::MIN_POSITIVE);
    assert!(legacy_ho.graph.min_explicit_weight() > 0.0);
    // Verify PairQuery works cleanly with tight cost_cap == 0.0 and exact shortest path cost.
    let view = legacy_ho.graph.view(legacy_ho.schema.all_edge_types_mask(), 100, crate::Direction::Undirected);
    let mut sc = crate::Searcher::new(3);
    let (none_res, _) = crate::PairQuery::new(0, 2).max_hops(4).cost_cap(0.0).run(&mut sc, view);
    assert!(none_res.is_none());
    let (ok_res, _) = crate::PairQuery::new(0, 2).max_hops(4).cost_cap(10.0).run(&mut sc, view);
    assert_eq!(ok_res.unwrap().nodes, vec![0, 1, 2]);

    let legacy_struct =
        open_snapshot_from_bytes_with_options(Arc::from(legacy), OpenOptions { verify: VerifyMode::Structural })
            .expect("legacy Structural open");
    assert!((legacy_struct.graph.min_explicit_weight() - 0.75).abs() < 1e-12);

    // 3. HeaderOnly genuinely skips full-array scans (corrupt adj with valid checksum is rejected
    //    by Structural/Full, while HeaderOnly succeeds because header+endpoints are valid).
    let mut bad_adj = raw;
    patch_section_and_rechecksum(&mut bad_adj, SectionKind::CsrAdj, |sec| {
        sec[0..4].copy_from_slice(&999u32.to_le_bytes());
    });
    assert!(
        open_snapshot_from_bytes_with_options(
            Arc::from(bad_adj.clone()),
            OpenOptions { verify: VerifyMode::Structural },
        )
        .is_err()
    );
    assert!(
        open_snapshot_from_bytes_with_options(Arc::from(bad_adj), OpenOptions { verify: VerifyMode::HeaderOnly },)
            .is_ok()
    );
}

#[test]
fn optional_node_penalty_empty_when_alpha_zero_and_on_the_fly_when_alpha_positive() {
    // 1. alpha == 0.0 emits NodePenalty with elem_len == 0.
    let mut s0 = Schema::new(0.0);
    let l0 = s0.add_label("Node", true).unwrap();
    let e0 = s0.add_edge_type("LINK", 1.0, false).unwrap();
    let g0 = build_csr(&s0, 4, vec![l0; 4], &[(0, 1, e0, None), (1, 2, e0, None), (2, 3, e0, None)], None);
    let snap0 = Snapshot::from_parts(
        s0,
        Provenance { node_count: 4, edge_count: 3, created_at: 0, dataset: "no-pen".into() },
        g0,
        NodeAttrs::default(),
        EdgeAttrs::default(),
        &["0".into(), "1".into(), "2".into(), "3".into()],
        &[],
    );
    let raw0 = write_snapshot_to_vec(&snap0).expect("write alpha=0");
    let info0 = inspect_snapshot_bytes(&raw0, true).expect("inspect alpha=0");
    let pen_sec = info0.sections.iter().find(|s| s.kind == SectionKind::NodePenalty).unwrap();
    assert_eq!(pen_sec.elem_len, 0, "alpha==0.0 must emit empty node.penalty");
    let loaded0 = open_snapshot_from_bytes(Arc::from(raw0), true).expect("open alpha=0");
    for u in 0..4 {
        assert_eq!(loaded0.graph.penalty(u), 0.0);
    }

    // 2. alpha > 0.0 with empty NodePenalty computes penalties on the fly bit-identically
    //    (including explicit degree > 4096 beyond penalty_lut!).
    let mut s1 = Schema::new(0.65);
    let lp = s1.add_label("Person", false).unwrap();
    let lc = s1.add_label("Company", true).unwrap();
    let ew = s1.add_edge_type("WORKS_AT", 1.5, false).unwrap();
    let g1 = build_csr(
        &s1,
        4,
        vec![lp, lc, lc, lp],
        &[(0, 1, ew, None), (1, 2, ew, None), (2, 3, ew, None)],
        Some(vec![1, 25, 5000, 1]),
    );
    let snap1 = Snapshot::from_parts(
        s1,
        Provenance { node_count: 4, edge_count: 3, created_at: 0, dataset: "otf-pen".into() },
        g1,
        NodeAttrs::default(),
        EdgeAttrs::default(),
        &["n0".into(), "n1".into(), "n2".into(), "n3".into()],
        &[],
    );
    let raw1 = write_snapshot_to_vec(&snap1).expect("write alpha>0");
    let mut stripped = raw1.clone();
    clear_section_len_in_dir(&mut stripped, SectionKind::NodePenalty);
    let with_pen = open_snapshot_from_bytes(Arc::from(raw1), true).expect("open precomputed");
    let otf_pen = open_snapshot_from_bytes(Arc::from(stripped), true).expect("open on-the-fly");
    for u in 0..4 {
        assert_eq!(
            otf_pen.graph.penalty(u).to_bits(),
            with_pen.graph.penalty(u).to_bits(),
            "on-the-fly penalty mismatch for node {u}"
        );
    }
    assert_eq!(otf_pen.graph.penalty(0), 0.0);
    assert!(otf_pen.graph.penalty(1) > 0.0);
    assert!(otf_pen.graph.penalty(2) > otf_pen.graph.penalty(1));

    let mut sc1 = crate::Searcher::new(4);
    let mut sc2 = crate::Searcher::new(4);
    let (p1, _) = crate::PairQuery::new(0, 3).max_hops(4).cost_cap(50.0).run(
        &mut sc1,
        with_pen.graph.view(with_pen.schema.all_edge_types_mask(), 10_000, crate::Direction::Undirected),
    );
    let (p2, _) = crate::PairQuery::new(0, 3)
        .max_hops(4)
        .cost_cap(50.0)
        .run(&mut sc2, otf_pen.graph.view(otf_pen.schema.all_edge_types_mask(), 10_000, crate::Direction::Undirected));
    assert_eq!(p1.unwrap().cost.to_bits(), p2.unwrap().cost.to_bits());
}

#[test]
fn key_radix_index_exact_resolution_across_page_boundaries_and_duplicates() {
    let n = 2500usize;
    let mut schema = Schema::new(0.0);
    let la = schema.add_label("A", false).unwrap();
    let lb = schema.add_label("B", false).unwrap();
    let e = schema.add_edge_type("E", 1.0, false).unwrap();
    let mut labels = Vec::with_capacity(n);
    let mut keys = Vec::with_capacity(n);
    for i in 0..n {
        if i == 100 || i == 1500 {
            // Duplicate key shared across two different labels.
            labels.push(if i == 100 { la } else { lb });
            keys.push("shared-dup-key".to_string());
        } else {
            labels.push(if i % 2 == 0 { la } else { lb });
            keys.push(format!("node-key-{i:06}"));
        }
    }
    let g = build_csr(&schema, n, labels, &[(0, 1, e, None)], None);
    let snap = Snapshot::from_parts(
        schema,
        Provenance { node_count: u32::try_from(n).unwrap(), edge_count: 1, created_at: 0, dataset: "radix".into() },
        g,
        NodeAttrs::default(),
        EdgeAttrs::default(),
        &keys,
        &[],
    );

    let raw = write_snapshot_to_vec(&snap).expect("write radix");
    let loaded = open_snapshot_from_bytes(Arc::from(raw.clone()), true).expect("open radix full");
    assert!(loaded.has_key_radix());

    let loaded_ho =
        open_snapshot_from_bytes_with_options(Arc::from(raw.clone()), OpenOptions { verify: VerifyMode::HeaderOnly })
            .expect("open radix HeaderOnly");
    assert!(loaded_ho.has_key_radix());

    // Compare against stripped snapshot (no KeyRadixIndex).
    let mut no_radix_bytes = raw.clone();
    clear_section_len_in_dir(&mut no_radix_bytes, SectionKind::KeyRadixIndex);
    let no_radix = open_snapshot_from_bytes(Arc::from(no_radix_bytes), true).expect("open without radix");
    assert!(!no_radix.has_key_radix());

    for u in [0usize, 1, 510, 511, 512, 513, 1023, 1024, 1535, 1536, 2047, 2048, 2498, 2499] {
        let k = &keys[u];
        assert_eq!(loaded.resolve(None, k), no_radix.resolve(None, k), "resolve mismatch for {k}");
        assert_eq!(loaded_ho.resolve(None, k), no_radix.resolve(None, k), "HeaderOnly resolve mismatch for {k}");
        assert_eq!(loaded.resolve_all(k), no_radix.resolve_all(k), "resolve_all mismatch for {k}");
    }
    assert_eq!(loaded.resolve(Some(la), "shared-dup-key"), Some(100));
    assert_eq!(loaded.resolve(Some(lb), "shared-dup-key"), Some(1500));
    assert_eq!(loaded.resolve_all("shared-dup-key").len(), 2);
    for missing in ["", "000000", "zzzzzz", "node-key-000511x", "not-in-graph"] {
        assert_eq!(loaded.resolve(None, missing), None);
        assert_eq!(loaded.resolve_all(missing), Vec::new());
    }

    // Corrupt a fence value -> Full verify must catch it.
    let mut bad_radix = raw;
    patch_section_and_rechecksum(&mut bad_radix, SectionKind::KeyRadixIndex, |sec| {
        sec[0..8].copy_from_slice(&0xDEAD_BEEF_CAFE_BABEu64.to_le_bytes());
    });
    assert!(open_snapshot_from_bytes(Arc::from(bad_radix), true).is_err());
}

#[test]
fn compress_decompress_roundtrip_unsorted_and_no_csr_off_mode() {
    let dir = std::env::temp_dir();
    let pid = std::process::id();
    let flat_path = dir.join(format!("rgraph_m1a_flat_{pid}.rgraph"));
    let comp_path = dir.join(format!("rgraph_m1a_comp_{pid}.rgraph"));
    let resave_path = dir.join(format!("rgraph_m1a_resave_{pid}.rgraph"));
    let decomp_path = dir.join(format!("rgraph_m1a_decomp_{pid}.rgraph"));

    let snap = sample_snapshot();
    write_snapshot(&snap, &flat_path).expect("write flat");
    compress_snapshot_file(&flat_path, &comp_path).expect("compress");

    let info_c = inspect_snapshot(&comp_path, true).expect("inspect compressed");
    assert!(info_c.compressed_csr);
    assert!(info_c.sorted_csr);
    assert!(crate::report::render_snapshot_info(&info_c).contains("Compressed CSR  : true"));
    assert!(crate::report::snapshot_info_to_json(&info_c, true).contains("\"compressedCsr\":true"));

    let loaded_c = open_snapshot_verified(&comp_path, true).expect("open compressed full");
    assert!(loaded_c.graph.is_compressed_csr());
    loaded_c.warm_hybrid();
    loaded_c.warm_hybrid_with_options(true);
    assert_eq!(loaded_c.graph.arc_count(), snap.graph.arc_count());
    assert_eq!(loaded_c.resolve_ref("Person:p-1"), Some(0));
    assert_eq!(loaded_c.edge_attrs.get(1, 2, 1, "role"), Some(AttrValue::String("Engineer".into())));

    // Re-save compressed snapshot directly without decompressing.
    write_snapshot(&loaded_c, &resave_path).expect("resave compressed");
    let info_r = inspect_snapshot(&resave_path, true).expect("inspect resaved");
    assert!(info_r.compressed_csr);

    // Decompress back to flat.
    decompress_snapshot_file(&resave_path, &decomp_path).expect("decompress");
    let info_d = inspect_snapshot(&decomp_path, true).expect("inspect decompressed");
    assert!(!info_d.compressed_csr);
    let loaded_d = open_snapshot_verified(&decomp_path, true).expect("open decompressed");
    assert!(!loaded_d.graph.is_compressed_csr());
    assert_eq!(loaded_d.graph.arc_count(), snap.graph.arc_count());
    assert_eq!(loaded_d.graph.arc_explicit_weight(0), Some(0.75));
    drop(loaded_c);
    drop(loaded_d);
    crate::region::evict_file_cache(&comp_path);

    // Unsorted legacy snapshot WITHOUT per-arc columns compresses cleanly; WITH per-arc columns is rejected.
    let mut unsorted_weighted = fs::read(&flat_path).expect("read flat");
    let f0 = u32::from_le_bytes(unsorted_weighted[12..16].try_into().unwrap());
    unsorted_weighted[12..16].copy_from_slice(&(f0 & !COMPAT_FLAG_SORTED_CSR).to_le_bytes());
    recompute_header_checksum(&mut unsorted_weighted);
    let unsorted_w_path = dir.join(format!("rgraph_m1a_unsorted_w_{pid}.rgraph"));
    let unsorted_out_path = dir.join(format!("rgraph_m1a_unsorted_out_{pid}.rgraph"));
    fs::write(&unsorted_w_path, &unsorted_weighted).expect("write unsorted weighted");
    assert!(compress_snapshot_file(&unsorted_w_path, &unsorted_out_path).is_err());

    // Unweighted compressed snapshot with CsrOff omitted (NodeDegree only) opens & queries cleanly!
    let mut s_unw = Schema::new(0.0);
    let l = s_unw.add_label("N", false).unwrap();
    let e = s_unw.add_edge_type("E", 1.0, false).unwrap();
    let g_unw =
        build_csr(&s_unw, 4, vec![l; 4], &[(0, 1, e, None), (1, 2, e, None), (2, 3, e, None)], Some(vec![1, 2, 2, 1]));
    let snap_unw = Snapshot::from_parts(
        s_unw,
        Provenance { node_count: 4, edge_count: 3, created_at: 0, dataset: "no-off".into() },
        g_unw,
        NodeAttrs::default(),
        EdgeAttrs::default(),
        &["0".into(), "1".into(), "2".into(), "3".into()],
        &[],
    );
    let unw_flat_path = dir.join(format!("rgraph_m1a_unw_flat_{pid}.rgraph"));
    let unw_comp_path = dir.join(format!("rgraph_m1a_unw_comp_{pid}.rgraph"));
    write_snapshot(&snap_unw, &unw_flat_path).expect("write unw flat");
    compress_snapshot_file(&unw_flat_path, &unw_comp_path).expect("compress unw");
    let mut no_off_bytes = fs::read(&unw_comp_path).expect("read unw comp");
    clear_section_len_in_dir(&mut no_off_bytes, SectionKind::CsrOff);
    for mode in [VerifyMode::Full, VerifyMode::Structural, VerifyMode::HeaderOnly] {
        let loaded_no_off =
            open_snapshot_from_bytes_with_options(Arc::from(no_off_bytes.clone()), OpenOptions { verify: mode })
                .expect("open compressed without csr.off");
        assert!(loaded_no_off.graph.is_compressed_csr());
        assert_eq!(loaded_no_off.graph.degree(1), 2);
        assert_eq!(loaded_no_off.graph.row_arc_count(1), 2);
        let view =
            loaded_no_off.graph.view(loaded_no_off.schema.all_edge_types_mask(), 100, crate::Direction::Undirected);
        let mut sc = crate::Searcher::new(4);
        let (p, _) = crate::PairQuery::new(0, 3).max_hops(5).cost_cap(10.0).run(&mut sc, view);
        assert_eq!(p.unwrap().nodes, vec![0, 1, 2, 3]);
    }

    for p in [
        flat_path,
        comp_path,
        resave_path,
        decomp_path,
        unsorted_w_path,
        unsorted_out_path,
        unw_flat_path,
        unw_comp_path,
    ] {
        let _ = fs::remove_file(p);
    }
}

#[test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn compress_decompress_edge_cases_inplace_and_corrupt_rejection() {
    let dir = std::env::temp_dir();
    let pid = std::process::id();

    // 1. Empty graph (0 nodes, 0 arcs) & single isolated node (1 node, 0 arcs) round-trip + in-place src == dst.
    for (tag, n) in [("empty", 0usize), ("singleton", 1usize)] {
        let mut s = Schema::new(0.0);
        let l = s.add_label("N", false).unwrap();
        let _ = s.add_edge_type("E", 1.0, false).unwrap();
        let g = build_csr(&s, n, vec![l; n], &[], None);
        let keys: Vec<String> = (0..n).map(|i| format!("k{i}")).collect();
        let snap = Snapshot::from_parts(
            s,
            Provenance { node_count: u32::try_from(n).unwrap(), edge_count: 0, created_at: 0, dataset: tag.into() },
            g,
            NodeAttrs::default(),
            EdgeAttrs::default(),
            &keys,
            &[],
        );
        let p = dir.join(format!("rgraph_m1a_edge_{tag}_{pid}.rgraph"));
        write_snapshot(&snap, &p).expect("write");
        // In-place compress (`src == dst`).
        compress_snapshot_file(&p, &p).expect("in-place compress");
        for mode in [VerifyMode::Full, VerifyMode::Structural, VerifyMode::HeaderOnly] {
            let loaded = open_snapshot_with_options(&p, OpenOptions { verify: mode }).expect("open compressed");
            assert!(loaded.graph.is_compressed_csr());
            assert_eq!(loaded.graph.node_count(), n);
            assert_eq!(loaded.graph.arc_count(), 0);
        }
        // Idempotent compress of already-compressed file in-place.
        compress_snapshot_file(&p, &p).expect("idempotent compress");
        // In-place decompress (`src == dst`).
        decompress_snapshot_file(&p, &p).expect("in-place decompress");
        let flat = open_snapshot_verified(&p, true).expect("open decompressed");
        assert!(!flat.graph.is_compressed_csr());
        assert_eq!(flat.graph.node_count(), n);
        drop(flat);
        let _ = fs::remove_file(&p);
    }

    // 2. Corrupt flat CSR marked COMPAT_FLAG_SORTED_CSR with unsorted row or bit-6 etype must return Err (no panic!).
    let mut schema_bad = Schema::new(0.0);
    let lbl_bad = schema_bad.add_label("N", false).unwrap();
    let et_bad = schema_bad.add_edge_type("E", 1.0, false).unwrap();
    let g_bad = build_csr(
        &schema_bad,
        4,
        vec![lbl_bad; 4],
        &[(0, 1, et_bad, None), (0, 2, et_bad, None), (0, 3, et_bad, None)],
        None,
    );
    let snap = Snapshot::from_parts(
        schema_bad,
        Provenance { node_count: 4, edge_count: 3, created_at: 0, dataset: "corrupt".into() },
        g_bad,
        NodeAttrs::default(),
        EdgeAttrs::default(),
        &["0".into(), "1".into(), "2".into(), "3".into()],
        &[],
    );
    let raw = write_snapshot_to_vec(&snap).expect("write");

    let mut unsorted_claimed = raw.clone();
    patch_section_and_rechecksum(&mut unsorted_claimed, SectionKind::CsrAdj, |sec| {
        // Node 0's row has [1, 2, 3]; swap [0] and [1] -> [2, 1, 3] (unsorted!).
        let a = u32::from_le_bytes(sec[0..4].try_into().unwrap());
        let b = u32::from_le_bytes(sec[4..8].try_into().unwrap());
        sec[0..4].copy_from_slice(&b.to_le_bytes());
        sec[4..8].copy_from_slice(&a.to_le_bytes());
    });
    let p_unsorted = dir.join(format!("rgraph_m1a_bad_unsorted_{pid}.rgraph"));
    let p_out = dir.join(format!("rgraph_m1a_bad_out_{pid}.rgraph"));
    fs::write(&p_unsorted, &unsorted_claimed).expect("write unsorted");
    let err = compress_snapshot_file(&p_unsorted, &p_out).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);

    let mut bad_etype_bit6 = raw;
    patch_section_and_rechecksum(&mut bad_etype_bit6, SectionKind::CsrEtype, |sec| {
        sec[0] |= csr_codec::RUN_FLAG_SKIP_TABLE;
    });
    let p_bit6 = dir.join(format!("rgraph_m1a_bad_bit6_{pid}.rgraph"));
    fs::write(&p_bit6, &bad_etype_bit6).expect("write bit6");
    let err = compress_snapshot_file(&p_bit6, &p_out).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);

    // 3. Corrupt compressed skip table rejected in Structural mode AND corrupt CsrOff rejected by decompress.
    let mut s_hub = Schema::new(0.0);
    let lh = s_hub.add_label("N", false).unwrap();
    let eh = s_hub.add_edge_type("E", 1.0, true).unwrap();
    let n_hub = 1050u32;
    let hub_edges: Vec<_> = (1..n_hub).map(|v| (0, v, eh, None)).collect();
    let g_hub = build_csr(&s_hub, n_hub as usize, vec![lh; n_hub as usize], &hub_edges, None);
    let hub_keys: Vec<String> = (0..n_hub).map(|i| format!("h{i}")).collect();
    let snap_hub = Snapshot::from_parts(
        s_hub,
        Provenance { node_count: n_hub, edge_count: hub_edges.len() as u64, created_at: 0, dataset: "hub".into() },
        g_hub,
        NodeAttrs::default(),
        EdgeAttrs::default(),
        &hub_keys,
        &[],
    );
    let p_hub_flat = dir.join(format!("rgraph_m1a_hub_flat_{pid}.rgraph"));
    let p_hub_comp = dir.join(format!("rgraph_m1a_hub_comp_{pid}.rgraph"));
    write_snapshot(&snap_hub, &p_hub_flat).expect("write hub");
    compress_snapshot_file(&p_hub_flat, &p_hub_comp).expect("compress hub");

    let mut bad_skip_bytes = fs::read(&p_hub_comp).expect("read hub comp");
    patch_section_and_rechecksum(&mut bad_skip_bytes, SectionKind::CsrCompData, |sec| {
        // Node 0's run starts with 1B raw_code + 2B run_len (1049) + 2B payload_bytes, then skip table!
        // Flip the first skip-table entry's `last_target`.
        sec[5] ^= 0xFF;
    });
    assert!(
        open_snapshot_from_bytes_with_options(
            Arc::from(bad_skip_bytes.clone()),
            OpenOptions { verify: VerifyMode::Structural },
        )
        .is_err(),
        "corrupt skip table MUST be rejected in Structural mode"
    );
    let p_bad_comp = dir.join(format!("rgraph_m1a_bad_comp_{pid}.rgraph"));
    fs::write(&p_bad_comp, &bad_skip_bytes).expect("write bad comp");
    assert!(decompress_snapshot_file(&p_bad_comp, &p_out).is_err());

    for p in [p_unsorted, p_bit6, p_hub_flat, p_hub_comp, p_bad_comp, p_out] {
        let _ = fs::remove_file(p);
    }
}

#[test]
fn header_only_and_full_reject_malformed_graph_stats_and_label_index() {
    let snap = sample_snapshot();
    let raw = write_snapshot_to_vec(&snap).expect("serialize");

    // 1. Wrong version in GraphStats rejected in HeaderOnly and Full.
    let mut bad_ver = raw.clone();
    patch_section_and_rechecksum(&mut bad_ver, SectionKind::GraphStats, |sec| {
        sec[0..4].copy_from_slice(&99u32.to_le_bytes());
    });
    for mode in [VerifyMode::HeaderOnly, VerifyMode::Structural, VerifyMode::Full] {
        assert!(
            open_snapshot_from_bytes_with_options(Arc::from(bad_ver.clone()), OpenOptions { verify: mode }).is_err()
        );
    }

    // 2. Non-positive (0.0, -1.0) or infinite min_explicit_weight rejected in all modes.
    for bad_val in [0.0f64, -1.0f64, f64::INFINITY, f64::NEG_INFINITY] {
        let mut bad_w = raw.clone();
        patch_section_and_rechecksum(&mut bad_w, SectionKind::GraphStats, |sec| {
            sec[8..16].copy_from_slice(&bad_val.to_le_bytes());
        });
        assert!(
            open_snapshot_from_bytes_with_options(Arc::from(bad_w), OpenOptions { verify: VerifyMode::HeaderOnly })
                .is_err(),
            "GraphStats weight {bad_val} must be rejected"
        );
    }

    // 3. Mismatched GraphStats (valid positive f64 9.5 vs actual 0.75) caught in VerifyMode::Full.
    let mut mismatched_w = raw.clone();
    patch_section_and_rechecksum(&mut mismatched_w, SectionKind::GraphStats, |sec| {
        sec[8..16].copy_from_slice(&9.5f64.to_le_bytes());
    });
    assert!(
        open_snapshot_from_bytes_with_options(Arc::from(mismatched_w), OpenOptions { verify: VerifyMode::Full },)
            .is_err(),
        "Full verify must detect GraphStats mismatch against csr.arc_weights"
    );

    // 4. Corrupted LabelIndex header version rejected even in HeaderOnly mode.
    let mut bad_lidx = raw;
    patch_section_and_rechecksum(&mut bad_lidx, SectionKind::LabelIndex, |sec| {
        sec[0..4].copy_from_slice(&999u32.to_le_bytes());
    });
    assert!(
        open_snapshot_from_bytes_with_options(Arc::from(bad_lidx), OpenOptions { verify: VerifyMode::HeaderOnly })
            .is_err(),
        "HeaderOnly must reject corrupt LabelIndex header"
    );
}
