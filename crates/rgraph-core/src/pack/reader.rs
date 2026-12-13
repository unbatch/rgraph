#[cfg(not(feature = "mmap"))]
use std::fs;
#[cfg(feature = "mmap")]
use std::fs::File;
use std::io::{self, ErrorKind};
use std::path::Path;
use std::sync::Arc;

#[cfg(feature = "mmap")]
use memmap2::Mmap;

use super::header::{decode_graph_stats, decode_hot_col_manifest, parse_header, section_slice};
use super::verify::{verify_dict_offsets, verify_sections_parallel};
use super::{
    COMPAT_FLAG_SORTED_CSR, ChecksumAlgo, FORMAT_VERSION, INCOMPAT_FLAG_COMPRESSED_CSR, OpenOptions, SectionEntry,
    SectionKind, VerifyMode,
};
use crate::attrs::{EdgeAttrs, NodeAttrs, StringDict, ValueTag};
use crate::csr_codec;
use crate::graph::{ArcId, CsrOff, CsrStorage, Graph, NodeId, TYPE_MASK};
use crate::hot_cols::{HotColData, HotColScope, HotColType, NamedHotCol};
use crate::label_index::LabelIndex;
use crate::region::{Pod, Region};
use crate::schema::Schema;
use crate::snapshot::{KEY_RADIX_STRIDE, Provenance, Snapshot};

#[derive(Clone, Copy)]
pub(super) enum Backing<'a> {
    #[cfg(feature = "mmap")]
    Map(&'a Arc<Mmap>),
    Shared(&'a Arc<[u8]>),
    SharedVec(&'a Arc<Vec<u8>>),
}

impl<'a> Backing<'a> {
    fn as_slice(self) -> &'a [u8] {
        match self {
            #[cfg(feature = "mmap")]
            Self::Map(m) => m,
            Self::Shared(b) => b,
            Self::SharedVec(b) => b.as_slice(),
        }
    }

    fn region_at_offset<T: Pod>(self, offset: u64, elem_len: u64) -> io::Result<Region<T>> {
        let offset = usize::try_from(offset)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "section offset exceeds usize"))?;
        let len = usize::try_from(elem_len)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "section length exceeds usize"))?;
        match self {
            #[cfg(feature = "mmap")]
            Self::Map(m) => Region::mapped(Arc::clone(m), offset, len),
            Self::Shared(b) => Region::from_shared_slice(Arc::clone(b), offset, len),
            Self::SharedVec(b) => Region::from_shared_vec(Arc::clone(b), offset, len),
        }
    }

    fn region<T: Pod>(self, entry: SectionEntry) -> io::Result<Region<T>> {
        if entry.elem_size as usize != std::mem::size_of::<T>() {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!(
                    "section {} element size mismatch: file has {}, expected {}",
                    entry.kind.name(),
                    entry.elem_size,
                    std::mem::size_of::<T>()
                ),
            ));
        }
        self.region_at_offset(entry.offset, entry.elem_len)
    }
}

/// Map an `RGRAPH01` snapshot file zero-copy from disk without verifying section checksums.
///
/// Uses [`VerifyMode::Structural`] (header+directory checksum plus structural safety invariants).
/// When compiled without the `mmap` feature, reads the file into a shared byte buffer instead.
///
/// # Errors
///
/// Returns an I/O error if the file cannot be read/mapped or fails header or structural validation.
pub fn open_snapshot(path: impl AsRef<Path>) -> io::Result<Snapshot> {
    open_snapshot_with_options(path, OpenOptions { verify: VerifyMode::Structural })
}

/// Map an `RGRAPH01` snapshot file zero-copy from disk, optionally verifying section
/// checksums (CRC32C or FNV-1a) and full CSR/index/attribute structural integrity.
///
/// # Errors
///
/// Returns an I/O error if the file cannot be read/mapped or fails verification.
pub fn open_snapshot_verified(path: impl AsRef<Path>, verify_checksums: bool) -> io::Result<Snapshot> {
    let verify = if verify_checksums { VerifyMode::Full } else { VerifyMode::Structural };
    open_snapshot_with_options(path, OpenOptions { verify })
}

/// Map an `RGRAPH01` snapshot file zero-copy from disk using custom [`OpenOptions`].
///
/// With [`VerifyMode::HeaderOnly`], skips all full-array scans so opening trusted immutable
/// snapshots completes in `< 1 ms` regardless of graph size.
///
/// # Errors
///
/// Returns an I/O error if the file cannot be read/mapped or fails the requested verification checks.
pub fn open_snapshot_with_options(path: impl AsRef<Path>, opts: OpenOptions) -> io::Result<Snapshot> {
    let path = path.as_ref();
    #[cfg(feature = "mmap")]
    {
        let file = File::open(path)?;
        // SAFETY: Snapshot files are immutable after atomic rename. Read-only mapping is standard
        // for zero-copy binary snapshots.
        let map = Arc::new(unsafe { Mmap::map(&file)? });
        let parsed = parse_header(&map)?;
        load_snapshot_from_backing(
            Backing::Map(&map),
            parsed.format_version,
            parsed.header_flags,
            parsed.provenance,
            &parsed.sections,
            opts.verify,
        )
    }
    #[cfg(not(feature = "mmap"))]
    {
        let bytes = fs::read(path)?;
        open_snapshot_from_vec_with_options(bytes, opts)
    }
}

/// Open an `RGRAPH01` snapshot directly from an in-memory shared byte buffer (`Arc<[u8]>`).
///
/// Zero-copy for naturally aligned sections and requires neither filesystem access nor `mmap`,
/// making it suitable for `wasm32-unknown-unknown`, embedded blobs, and FFI byte buffers.
///
/// # Errors
///
/// Returns `io::ErrorKind::InvalidData` if the snapshot bytes are malformed or fail verification.
pub fn open_snapshot_from_bytes(bytes: Arc<[u8]>, verify: bool) -> io::Result<Snapshot> {
    let mode = if verify { VerifyMode::Full } else { VerifyMode::Structural };
    open_snapshot_from_bytes_with_options(bytes, OpenOptions { verify: mode })
}

/// Open an `RGRAPH01` snapshot directly from an in-memory shared byte buffer (`Arc<[u8]>`)
/// using custom [`OpenOptions`].
///
/// # Errors
///
/// Returns `io::ErrorKind::InvalidData` if the snapshot bytes are malformed or fail the requested checks.
#[expect(
    clippy::needless_pass_by_value,
    reason = "public API accepts owned Arc<[u8]> to avoid forcing callers to borrow before transferring ownership"
)]
pub fn open_snapshot_from_bytes_with_options(bytes: Arc<[u8]>, opts: OpenOptions) -> io::Result<Snapshot> {
    let parsed = parse_header(&bytes)?;
    load_snapshot_from_backing(
        Backing::Shared(&bytes),
        parsed.format_version,
        parsed.header_flags,
        parsed.provenance,
        &parsed.sections,
        opts.verify,
    )
}

/// Open an `RGRAPH01` snapshot directly from an owned `Vec<u8>` without copying the underlying
/// buffer into an `Arc<[u8]>`, avoiding a 2x peak memory spike on memory-constrained targets
/// such as `wasm32-unknown-unknown`.
///
/// # Errors
///
/// Returns `io::ErrorKind::InvalidData` if the snapshot bytes are malformed or fail verification.
pub fn open_snapshot_from_vec(bytes: Vec<u8>, verify: bool) -> io::Result<Snapshot> {
    let mode = if verify { VerifyMode::Full } else { VerifyMode::Structural };
    open_snapshot_from_vec_with_options(bytes, OpenOptions { verify: mode })
}

/// Open an `RGRAPH01` snapshot directly from an owned `Vec<u8>` using custom [`OpenOptions`].
///
/// # Errors
///
/// Returns `io::ErrorKind::InvalidData` if the snapshot bytes are malformed or fail the requested checks.
pub fn open_snapshot_from_vec_with_options(bytes: Vec<u8>, opts: OpenOptions) -> io::Result<Snapshot> {
    let shared = Arc::new(bytes);
    let parsed = parse_header(&shared)?;
    load_snapshot_from_backing(
        Backing::SharedVec(&shared),
        parsed.format_version,
        parsed.header_flags,
        parsed.provenance,
        &parsed.sections,
        opts.verify,
    )
}

fn read_csr_off_region(backing: Backing<'_>, entry: SectionEntry) -> io::Result<CsrOff> {
    match entry.elem_size {
        4 => Ok(CsrOff::U32(backing.region::<u32>(entry)?)),
        8 => Ok(CsrOff::U64(backing.region::<ArcId>(entry)?)),
        other => Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("unsupported {} element size {other} (expected 4 or 8)", entry.kind.name()),
        )),
    }
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
pub(super) fn load_snapshot_from_backing(
    backing: Backing<'_>,
    format_version: u32,
    header_flags: u32,
    provenance: Provenance,
    entries: &[SectionEntry],
    verify_mode: VerifyMode,
) -> io::Result<Snapshot> {
    let raw = backing.as_slice();
    if format_version != FORMAT_VERSION {
        return Err(io::Error::new(ErrorKind::InvalidData, format!("unsupported snapshot version {format_version}")));
    }

    let full_verify = verify_mode == VerifyMode::Full;
    let structural_verify = verify_mode != VerifyMode::HeaderOnly;

    if full_verify {
        let checksum_algo = ChecksumAlgo::from_header_flags(header_flags);
        verify_sections_parallel(raw, entries, checksum_algo)?;
    }

    let find = |kind: SectionKind| -> io::Result<SectionEntry> {
        entries.iter().copied().find(|e| e.kind == kind).ok_or_else(|| {
            io::Error::new(ErrorKind::InvalidData, format!("missing required snapshot section {}", kind.name()))
        })
    };
    let find_opt = |kind: SectionKind| -> Option<SectionEntry> { entries.iter().copied().find(|e| e.kind == kind) };

    let schema_entry = find(SectionKind::SchemaBlob)?;
    let schema = Schema::from_bytes(section_slice(raw, schema_entry)?)?;

    let graph_stats_min_weight: Option<Option<f64>> = match find_opt(SectionKind::GraphStats) {
        Some(e) if e.elem_len > 0 => {
            if e.elem_size != 1 {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("graph.stats element size mismatch: file has {}, expected 1", e.elem_size),
                ));
            }
            Some(decode_graph_stats(section_slice(raw, e)?)?)
        }
        _ => None,
    };

    let compressed_csr = (header_flags & INCOMPAT_FLAG_COMPRESSED_CSR) != 0;
    let sorted_csr = (header_flags & COMPAT_FLAG_SORTED_CSR) != 0 || compressed_csr;

    let arc_weights = if compressed_csr {
        match find_opt(SectionKind::CsrArcWeights) {
            Some(e) => backing.region::<f32>(e)?,
            None => Region::default(),
        }
    } else {
        backing.region::<f32>(find(SectionKind::CsrArcWeights)?)?
    };
    let arc_timestamps = match find_opt(SectionKind::CsrArcTimestamps) {
        Some(e) => backing.region::<i64>(e)?,
        None => Region::default(),
    };
    let arc_amounts = match find_opt(SectionKind::CsrArcAmounts) {
        Some(e) => backing.region::<f64>(e)?,
        None => Region::default(),
    };
    let degree = match find_opt(SectionKind::NodeDegree) {
        Some(e) => backing.region::<u32>(e)?,
        None => Region::default(),
    };
    let label = backing.region::<u8>(find(SectionKind::NodeLabel)?)?;
    let penalty = match find_opt(SectionKind::NodePenalty) {
        Some(e) => backing.region::<f32>(e)?,
        None => Region::default(),
    };
    let node_hot_codes = match find_opt(SectionKind::NodeHotCodes) {
        Some(e) => backing.region::<u32>(e)?,
        None => Region::default(),
    };
    let node_hot_scores = match find_opt(SectionKind::NodeHotScores) {
        Some(e) => backing.region::<f32>(e)?,
        None => Region::default(),
    };

    let expected_nodes = provenance.node_count as usize;
    let Some(expected_off_len) = expected_nodes.checked_add(1) else {
        return Err(io::Error::new(ErrorKind::InvalidData, "snapshot node_count overflows address space"));
    };

    if (!degree.is_empty() && degree.len() != expected_nodes)
        || label.len() != expected_nodes
        || (!penalty.is_empty() && penalty.len() != expected_nodes)
        || (!node_hot_codes.is_empty() && node_hot_codes.len() != expected_nodes)
        || (!node_hot_scores.is_empty() && node_hot_scores.len() != expected_nodes)
    {
        return Err(io::Error::new(ErrorKind::InvalidData, "corrupted node array dimensions in snapshot"));
    }

    let max_et = u8::try_from(schema.edge_types.len()).unwrap_or(64);
    let (csr, arc_count, has_arc_off) = if compressed_csr {
        let byte_off = read_csr_off_region(backing, find(SectionKind::CsrCompOff)?)?;
        let comp_data = backing.region::<u8>(find(SectionKind::CsrCompData)?)?;
        let arc_off = match find_opt(SectionKind::CsrOff) {
            Some(e) if e.elem_len > 0 => Some(read_csr_off_region(backing, e)?),
            _ => None,
        };
        if byte_off.len() != expected_off_len
            || byte_off.get(0) != 0
            || byte_off.get(expected_nodes) != comp_data.len() as u64
        {
            return Err(io::Error::new(ErrorKind::InvalidData, "corrupted compressed CSR dimensions in snapshot"));
        }
        if let Some(ref ao) = arc_off
            && (ao.len() != expected_off_len || ao.get(0) != 0)
        {
            return Err(io::Error::new(ErrorKind::InvalidData, "corrupted compressed CSR arc offsets in snapshot"));
        }
        let has_per_arc = !arc_weights.is_empty() || !arc_timestamps.is_empty() || !arc_amounts.is_empty();
        if arc_off.is_none() && has_per_arc {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "compressed CSR with per-arc columns requires csr.off section",
            ));
        }
        if arc_off.is_none() && degree.is_empty() && expected_nodes > 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "compressed CSR without csr.off requires node.degree section",
            ));
        }
        let mut arc_count = if let Some(ref ao) = arc_off {
            usize::try_from(ao.get(expected_nodes))
                .map_err(|_| io::Error::new(ErrorKind::InvalidData, "arc count exceeds usize"))?
        } else {
            let est = provenance
                .edge_count
                .checked_mul(2)
                .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "edge_count overflow"))?;
            usize::try_from(est).map_err(|_| io::Error::new(ErrorKind::InvalidData, "arc count exceeds usize"))?
        };
        if (!arc_weights.is_empty() && arc_weights.len() != arc_count)
            || (!arc_timestamps.is_empty() && arc_timestamps.len() != arc_count)
            || (!arc_amounts.is_empty() && arc_amounts.len() != arc_count)
        {
            return Err(io::Error::new(ErrorKind::InvalidData, "corrupted per-arc column lengths in snapshot"));
        }
        if structural_verify {
            if !byte_off.is_monotonic() {
                return Err(io::Error::new(ErrorKind::InvalidData, "non-monotonic compressed CSR byte offsets"));
            }
            if let Some(ref ao) = arc_off
                && !ao.is_monotonic()
            {
                return Err(io::Error::new(ErrorKind::InvalidData, "non-monotonic compressed CSR arc offsets"));
            }
            let mut decoded_total = 0usize;
            for u in 0..provenance.node_count {
                let b_range = byte_off.arcs(u);
                let expected_row = arc_off.as_ref().map(|ao| ao.arcs(u).len());
                let row_arcs = csr_codec::validate_row(&comp_data[b_range], expected_nodes, max_et, expected_row)?;
                decoded_total = decoded_total
                    .checked_add(row_arcs)
                    .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "decoded arc count overflow"))?;
            }
            if arc_off.is_none() {
                arc_count = decoded_total;
            }
        }
        let has_ao = arc_off.is_some();
        (CsrStorage::Compressed { byte_off, data: comp_data, arc_off, arc_count }, arc_count, has_ao)
    } else {
        let off = read_csr_off_region(backing, find(SectionKind::CsrOff)?)?;
        let adj = backing.region::<NodeId>(find(SectionKind::CsrAdj)?)?;
        let etype = backing.region::<u8>(find(SectionKind::CsrEtype)?)?;
        if off.len() != expected_off_len
            || adj.len() != etype.len()
            || (!arc_weights.is_empty() && arc_weights.len() != adj.len())
            || (!arc_timestamps.is_empty() && arc_timestamps.len() != adj.len())
            || (!arc_amounts.is_empty() && arc_amounts.len() != adj.len())
            || off.get(0) != 0
            || off.get(expected_nodes) != adj.len() as u64
        {
            return Err(io::Error::new(ErrorKind::InvalidData, "corrupted CSR dimensions in snapshot"));
        }
        if structural_verify {
            if !off.is_monotonic() {
                return Err(io::Error::new(ErrorKind::InvalidData, "non-monotonic CSR offsets in snapshot"));
            }
            for (&v, &code) in adj.iter().zip(etype.iter()) {
                if (v as usize) >= expected_nodes {
                    return Err(io::Error::new(ErrorKind::InvalidData, "out-of-bounds node id in CSR adjacency"));
                }
                if (code & TYPE_MASK) >= max_et {
                    return Err(io::Error::new(ErrorKind::InvalidData, "out-of-bounds edge type id in CSR etype"));
                }
            }
        }
        if full_verify && sorted_csr {
            for u in 0..provenance.node_count {
                let range = off.arcs(u);
                for a in range.start..range.end.saturating_sub(1) {
                    if (etype[a], adj[a]) > (etype[a + 1], adj[a + 1]) {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            "unsorted CSR adjacency row in snapshot marked sorted",
                        ));
                    }
                }
            }
        }
        let ac = adj.len();
        (CsrStorage::Flat { off, adj, etype }, ac, true)
    };

    let precomputed_min_explicit_weight = if arc_weights.is_empty() {
        if full_verify && let Some(Some(_)) = graph_stats_min_weight {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "graph.stats reports explicit min weight for unweighted snapshot",
            ));
        }
        Some(f64::INFINITY)
    } else if structural_verify {
        let mut min_w = f64::INFINITY;
        for &w in arc_weights.iter() {
            if !w.is_nan() {
                if !w.is_finite() || w <= 0.0 {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("invalid explicit arc weight {w} in snapshot"),
                    ));
                }
                let wf = f64::from(w);
                if wf < min_w {
                    min_w = wf;
                }
            }
        }
        if full_verify && let Some(stats_opt) = graph_stats_min_weight {
            let expected_opt = min_w.is_finite().then_some(min_w);
            let matches = match (stats_opt, expected_opt) {
                (None, None) => true,
                (Some(a), Some(b)) => a.to_bits() == b.to_bits(),
                _ => false,
            };
            if !matches {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "graph.stats min_explicit_weight does not match csr.arc_weights",
                ));
            }
        }
        Some(min_w)
    } else if let Some(stats_w) = graph_stats_min_weight {
        Some(stats_w.unwrap_or(f64::INFINITY))
    } else {
        // Legacy weighted snapshot opened in `HeaderOnly` without `GraphStats`:
        // fall back to `f64::MIN_POSITIVE` (NEVER `0.0`, which breaks `OrientedThresholds::mask_for`
        // pruning at `rem == 0.0`).
        Some(f64::MIN_POSITIVE)
    };

    if structural_verify {
        let max_lbl = schema.labels.len();
        for &l in label.iter() {
            // `LabelId` is 0 for Unknown, or 1..=schema.labels.len().
            if (l as usize) > max_lbl {
                return Err(io::Error::new(ErrorKind::InvalidData, "out-of-bounds node label id in snapshot"));
            }
        }
        for &p in penalty.iter() {
            if !p.is_finite() || p < 0.0 {
                return Err(io::Error::new(ErrorKind::InvalidData, format!("invalid node penalty {p} in snapshot")));
            }
        }
    }

    if full_verify {
        for &a in arc_amounts.iter() {
            if !a.is_nan() && !a.is_finite() {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("invalid non-finite arc amount {a} in snapshot"),
                ));
            }
        }
        for &sc in node_hot_scores.iter() {
            if !sc.is_nan() && !sc.is_finite() {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("invalid non-finite node hot score {sc} in snapshot"),
                ));
            }
        }
    }

    let mut graph = Graph::from_storage_parts(
        &schema,
        csr,
        arc_weights,
        arc_timestamps,
        arc_amounts,
        degree,
        label,
        penalty,
        node_hot_codes,
        node_hot_scores,
        sorted_csr,
        precomputed_min_explicit_weight,
    );

    if let Some(manifest_entry) = find_opt(SectionKind::HotColManifest)
        && manifest_entry.elem_len > 0
    {
        let data_entry = find(SectionKind::HotColData)?;
        if data_entry.elem_size != 1 {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("hot_cols.data element size mismatch: file has {}, expected 1", data_entry.elem_size),
            ));
        }
        let data_bytes_len = data_entry
            .checked_byte_len()
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "hot_cols.data length overflow"))?;
        let decoded = decode_hot_col_manifest(section_slice(raw, manifest_entry)?)?;
        let mut named_cols = Vec::with_capacity(decoded.len());
        let mut non_empty_ranges: Vec<(u64, u64)> = Vec::with_capacity(decoded.len());
        for entry in decoded {
            if entry.meta.scope == HotColScope::Arc && !has_arc_off && entry.meta.elem_len > 0 {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("arc-scoped hot column '{}' requires csr.off in compressed CSR snapshot", entry.meta.name),
                ));
            }
            let expected_len = match entry.meta.scope {
                HotColScope::Node => expected_nodes as u64,
                HotColScope::Arc => arc_count as u64,
            };
            if entry.meta.elem_len != expected_len {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!(
                        "hot column '{}' length {} does not match expected {expected_len}",
                        entry.meta.name, entry.meta.elem_len
                    ),
                ));
            }
            let elem_align = entry.meta.col_type.elem_size() as u64;
            if entry.rel_offset % elem_align != 0 {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!(
                        "hot column '{}' relative offset {} is not {elem_align}-byte aligned",
                        entry.meta.name, entry.rel_offset
                    ),
                ));
            }
            let elem_bytes = entry
                .meta
                .elem_len
                .checked_mul(elem_align)
                .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "hot column byte length overflow"))?;
            let rel_end = entry
                .rel_offset
                .checked_add(elem_bytes)
                .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "hot column offset overflow"))?;
            if rel_end > data_bytes_len {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("hot column '{}' extends past hot_cols.data section", entry.meta.name),
                ));
            }
            if elem_bytes > 0 {
                non_empty_ranges.push((entry.rel_offset, rel_end));
            }
            let abs_off = data_entry
                .offset
                .checked_add(entry.rel_offset)
                .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "hot column file offset overflow"))?;
            let data = match entry.meta.col_type {
                HotColType::I64 => HotColData::I64(backing.region_at_offset::<i64>(abs_off, entry.meta.elem_len)?),
                HotColType::U32 => HotColData::U32(backing.region_at_offset::<u32>(abs_off, entry.meta.elem_len)?),
                HotColType::F32 => {
                    let r = backing.region_at_offset::<f32>(abs_off, entry.meta.elem_len)?;
                    if full_verify {
                        for &v in r.iter() {
                            if !v.is_nan() && !v.is_finite() {
                                return Err(io::Error::new(
                                    ErrorKind::InvalidData,
                                    format!("invalid non-finite f32 value {v} in hot column '{}'", entry.meta.name),
                                ));
                            }
                        }
                    }
                    HotColData::F32(r)
                }
                HotColType::F64 => {
                    let r = backing.region_at_offset::<f64>(abs_off, entry.meta.elem_len)?;
                    if full_verify {
                        for &v in r.iter() {
                            if !v.is_nan() && !v.is_finite() {
                                return Err(io::Error::new(
                                    ErrorKind::InvalidData,
                                    format!("invalid non-finite f64 value {v} in hot column '{}'", entry.meta.name),
                                ));
                            }
                        }
                    }
                    HotColData::F64(r)
                }
            };
            named_cols.push(NamedHotCol { name: entry.meta.name, scope: entry.meta.scope, data });
        }
        non_empty_ranges.sort_unstable_by_key(|&(start, _)| start);
        for win in non_empty_ranges.windows(2) {
            if win[0].1 > win[1].0 {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "overlapping named hot column ranges in hot_cols.data",
                ));
            }
        }
        graph.set_named_hot_cols(named_cols);
    }

    let label_index = match find_opt(SectionKind::LabelIndex) {
        Some(e) if e.elem_len > 0 => {
            let region = backing.region::<u8>(e)?;
            if verify_mode == VerifyMode::HeaderOnly {
                LabelIndex::from_region_header_only(region, expected_nodes)?
            } else {
                LabelIndex::from_region(region, expected_nodes, full_verify)?
            }
        }
        _ => LabelIndex::default(),
    };

    let key_blob = backing.region::<u8>(find(SectionKind::KeyBlob)?)?;
    let key_off = backing.region::<u64>(find(SectionKind::KeyOff)?)?;
    let key_hashes = backing.region::<u64>(find(SectionKind::KeyHashes)?)?;
    let key_nodes = backing.region::<NodeId>(find(SectionKind::KeyNodes)?)?;
    let name_blob = backing.region::<u8>(find(SectionKind::NameBlob)?)?;
    let name_off = backing.region::<u64>(find(SectionKind::NameOff)?)?;

    if key_hashes.len() != key_nodes.len()
        || (!key_off.is_empty() && key_off.len() != expected_off_len)
        || (!name_off.is_empty() && name_off.len() != expected_off_len)
    {
        return Err(io::Error::new(ErrorKind::InvalidData, "corrupted key/name index lengths"));
    }
    if (!key_off.is_empty() && (key_off[0] != 0 || key_off[expected_nodes] > key_blob.len() as u64))
        || (!name_off.is_empty() && (name_off[0] != 0 || name_off[expected_nodes] > name_blob.len() as u64))
    {
        return Err(io::Error::new(ErrorKind::InvalidData, "key/name offset bounds exceed blob length"));
    }

    if structural_verify {
        for &n in key_nodes.iter() {
            if (n as usize) >= expected_nodes {
                return Err(io::Error::new(ErrorKind::InvalidData, "out-of-bounds node id in key_nodes"));
            }
        }
    }

    if full_verify {
        for win in key_off.windows(2) {
            if win[0] > win[1] {
                return Err(io::Error::new(ErrorKind::InvalidData, "non-monotonic key offsets in snapshot"));
            }
        }
        for win in name_off.windows(2) {
            if win[0] > win[1] {
                return Err(io::Error::new(ErrorKind::InvalidData, "non-monotonic name offsets in snapshot"));
            }
        }
        for win in key_hashes.windows(2) {
            if win[0] > win[1] {
                return Err(io::Error::new(ErrorKind::InvalidData, "unsorted key_hashes in snapshot"));
            }
        }
    }

    let key_radix = match find_opt(SectionKind::KeyRadixIndex) {
        Some(e) if e.elem_len > 0 => {
            let r = backing.region::<u64>(e)?;
            let expected_fences = key_hashes.len().div_ceil(KEY_RADIX_STRIDE);
            if r.len() != expected_fences {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("keys.radix length {} does not match expected {expected_fences}", r.len()),
                ));
            }
            if full_verify {
                for (i, &fence) in r.iter().enumerate() {
                    if fence != key_hashes[i * KEY_RADIX_STRIDE] {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            "keys.radix fence value does not match key_hashes",
                        ));
                    }
                }
            }
            r
        }
        _ => Region::default(),
    };

    let na_dict_blob = backing.region::<u8>(find(SectionKind::NodeAttrDictBlob)?)?;
    let na_dict_off = backing.region::<u64>(find(SectionKind::NodeAttrDictOff)?)?;
    let na_nodes = backing.region::<NodeId>(find(SectionKind::NodeAttrNodes)?)?;
    let na_names = backing.region::<u32>(find(SectionKind::NodeAttrNames)?)?;
    let na_tags = backing.region::<u8>(find(SectionKind::NodeAttrTags)?)?;
    let na_values = backing.region::<u64>(find(SectionKind::NodeAttrValues)?)?;
    if na_nodes.len() != na_names.len() || na_nodes.len() != na_tags.len() || na_nodes.len() != na_values.len() {
        return Err(io::Error::new(ErrorKind::InvalidData, "corrupted node attribute column lengths"));
    }
    if full_verify {
        verify_dict_offsets(&na_dict_off, na_dict_blob.len(), "node_attrs.dict")?;
        let na_dict_len = na_dict_off.len().saturating_sub(1);
        for win in na_nodes.windows(2) {
            if win[0] > win[1] {
                return Err(io::Error::new(ErrorKind::InvalidData, "unsorted node_attrs.nodes in snapshot"));
            }
        }
        for i in 0..na_nodes.len() {
            if (na_nodes[i] as usize) >= expected_nodes || (na_names[i] as usize) >= na_dict_len {
                return Err(io::Error::new(ErrorKind::InvalidData, "out-of-bounds node attribute index"));
            }
            let Some(tag) = ValueTag::from_u8(na_tags[i]) else {
                return Err(io::Error::new(ErrorKind::InvalidData, "invalid node attribute value tag"));
            };
            if tag == ValueTag::String && !u32::try_from(na_values[i]).is_ok_and(|id| (id as usize) < na_dict_len) {
                return Err(io::Error::new(ErrorKind::InvalidData, "out-of-bounds node attribute string value id"));
            }
        }
    }
    let na_dict = StringDict::from_regions(na_dict_blob, na_dict_off);
    let node_attrs = NodeAttrs::from_regions(na_dict, na_nodes, na_names, na_tags, na_values);

    let ea_dict_blob = backing.region::<u8>(find(SectionKind::EdgeAttrDictBlob)?)?;
    let ea_dict_off = backing.region::<u64>(find(SectionKind::EdgeAttrDictOff)?)?;
    let ea_pairs = backing.region::<u64>(find(SectionKind::EdgeAttrPairs)?)?;
    let ea_etypes = backing.region::<u8>(find(SectionKind::EdgeAttrEtypes)?)?;
    let ea_names = backing.region::<u32>(find(SectionKind::EdgeAttrNames)?)?;
    let ea_tags = backing.region::<u8>(find(SectionKind::EdgeAttrTags)?)?;
    let ea_values = backing.region::<u64>(find(SectionKind::EdgeAttrValues)?)?;
    if ea_pairs.len() != ea_etypes.len()
        || ea_pairs.len() != ea_names.len()
        || ea_pairs.len() != ea_tags.len()
        || ea_pairs.len() != ea_values.len()
    {
        return Err(io::Error::new(ErrorKind::InvalidData, "corrupted edge attribute column lengths"));
    }
    if full_verify {
        verify_dict_offsets(&ea_dict_off, ea_dict_blob.len(), "edge_attrs.dict")?;
        let ea_dict_len = ea_dict_off.len().saturating_sub(1);
        for win in ea_pairs.windows(2) {
            if win[0] > win[1] {
                return Err(io::Error::new(ErrorKind::InvalidData, "unsorted edge_attrs.pairs in snapshot"));
            }
        }
        for i in 0..ea_pairs.len() {
            let pair = ea_pairs[i];
            let src = (pair >> 32) as usize;
            #[expect(
                clippy::cast_possible_truncation,
                reason = "low 32 bits of packed (src, dst) edge pair hold target NodeId"
            )]
            let dst = (pair as u32) as usize;
            if src >= expected_nodes
                || dst >= expected_nodes
                || ea_etypes[i] >= max_et
                || (ea_names[i] as usize) >= ea_dict_len
            {
                return Err(io::Error::new(ErrorKind::InvalidData, "out-of-bounds edge attribute index"));
            }
            let Some(tag) = ValueTag::from_u8(ea_tags[i]) else {
                return Err(io::Error::new(ErrorKind::InvalidData, "invalid edge attribute value tag"));
            };
            if tag == ValueTag::String && !u32::try_from(ea_values[i]).is_ok_and(|id| (id as usize) < ea_dict_len) {
                return Err(io::Error::new(ErrorKind::InvalidData, "out-of-bounds edge attribute string value id"));
            }
        }
        if let Some(meta_entry) = entries.iter().copied().find(|e| e.kind == SectionKind::MetadataJson) {
            let meta_bytes = section_slice(raw, meta_entry)?;
            std::str::from_utf8(meta_bytes)
                .map_err(|_| io::Error::new(ErrorKind::InvalidData, "invalid UTF-8 in metadata.json section"))?;
        }
    }
    let ea_dict = StringDict::from_regions(ea_dict_blob, ea_dict_off);
    let edge_attrs = EdgeAttrs::from_regions(ea_dict, ea_pairs, ea_etypes, ea_names, ea_tags, ea_values);

    let mapped_bytes = raw.len();
    Ok(Snapshot::from_regions(
        schema,
        provenance,
        graph,
        node_attrs,
        edge_attrs,
        key_blob,
        key_off,
        key_hashes,
        key_nodes,
        name_blob,
        name_off,
        mapped_bytes,
    )
    .with_label_index(label_index)
    .with_key_radix(key_radix))
}
