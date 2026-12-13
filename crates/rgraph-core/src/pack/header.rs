use std::collections::HashSet;
#[cfg(not(feature = "mmap"))]
use std::fs;
use std::fs::File;
use std::io::{self, ErrorKind, Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;

#[cfg(feature = "mmap")]
use memmap2::Mmap;

use super::reader::{Backing, load_snapshot_from_backing};
use super::{
    COMPAT_FLAG_SORTED_CSR, ChecksumAlgo, DIR_ENTRY_BYTES, FORMAT_VERSION, GRAPH_STATS_BYTES, GRAPH_STATS_VERSION,
    HEADER_FIXED_BYTES, HOT_COL_MANIFEST_VERSION, INCOMPAT_FLAG_COMPRESSED_CSR, INCOMPAT_FLAGS_MASK,
    KNOWN_INCOMPAT_FLAGS, MAGIC, MAX_SECTION_COUNT, SECTION_OPTIONAL, SectionEntry, SectionKind, SnapshotInfo,
    VerifyMode, align_up,
};
use crate::bin_read::{read_f64_le, read_i64_le, read_u32_le, read_u64_le};
use crate::hot_cols::{HotColMeta, HotColScope, HotColType, NamedHotCol};
use crate::schema::Schema;
use crate::snapshot::Provenance;

pub(crate) fn encode_graph_stats(min_explicit_weight: f64) -> [u8; GRAPH_STATS_BYTES] {
    let mut out = [0u8; GRAPH_STATS_BYTES];
    out[0..4].copy_from_slice(&GRAPH_STATS_VERSION.to_le_bytes());
    out[4..8].copy_from_slice(&0u32.to_le_bytes());
    let stored =
        if min_explicit_weight.is_finite() && min_explicit_weight > 0.0 { min_explicit_weight } else { f64::NAN };
    out[8..16].copy_from_slice(&stored.to_le_bytes());
    out
}

pub(super) fn decode_graph_stats(bytes: &[u8]) -> io::Result<Option<f64>> {
    let bad = |msg: &str| io::Error::new(ErrorKind::InvalidData, format!("graph.stats: {msg}"));
    if bytes.len() != GRAPH_STATS_BYTES {
        return Err(bad("invalid payload length (expected 16 bytes)"));
    }
    let version = read_u32_le(bytes, 0).ok_or_else(|| bad("truncated graph stats header"))?;
    if version != GRAPH_STATS_VERSION {
        return Err(io::Error::new(ErrorKind::InvalidData, format!("graph.stats: unsupported version {version}")));
    }
    let w = read_f64_le(bytes, 8).ok_or_else(|| bad("truncated graph stats payload"))?;
    if w.is_nan() {
        Ok(None)
    } else if w.is_finite() && w > 0.0 {
        Ok(Some(w))
    } else {
        Err(bad("invalid non-positive or infinite min_explicit_weight"))
    }
}

#[expect(clippy::cast_possible_truncation, reason = "named hot column counts and names fit in u32 wire prefixes")]
pub(super) fn encode_named_hot_cols(cols: &[NamedHotCol]) -> (Vec<u8>, Vec<u8>) {
    let mut manifest = Vec::new();
    let mut data = Vec::new();
    manifest.extend_from_slice(&HOT_COL_MANIFEST_VERSION.to_le_bytes());
    manifest.extend_from_slice(&(cols.len() as u32).to_le_bytes());
    for col in cols {
        let pad = (8 - (data.len() % 8)) % 8;
        data.resize(data.len() + pad, 0);
        let rel_offset = data.len() as u64;
        let name_bytes = col.name.as_bytes();
        manifest.push(col.scope as u8);
        manifest.push(col.data.col_type() as u8);
        manifest.extend_from_slice(&0u16.to_le_bytes());
        manifest.extend_from_slice(&(name_bytes.len() as u32).to_le_bytes());
        manifest.extend_from_slice(name_bytes);
        manifest.extend_from_slice(&rel_offset.to_le_bytes());
        manifest.extend_from_slice(&(col.data.len() as u64).to_le_bytes());
        data.extend_from_slice(col.data.raw_bytes());
    }
    (manifest, data)
}

#[derive(Debug)]
pub(super) struct DecodedHotColEntry {
    pub(super) meta: HotColMeta,
    pub(super) rel_offset: u64,
}

pub(super) fn decode_hot_col_manifest(bytes: &[u8]) -> io::Result<Vec<DecodedHotColEntry>> {
    let bad = |msg: &str| io::Error::new(ErrorKind::InvalidData, format!("hot_cols.manifest: {msg}"));
    if bytes.len() < 8 {
        return Err(bad("truncated manifest header"));
    }
    let version = read_u32_le(bytes, 0).ok_or_else(|| bad("truncated manifest header"))?;
    if version != HOT_COL_MANIFEST_VERSION {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("hot_cols.manifest: unsupported version {version}"),
        ));
    }
    let count = read_u32_le(bytes, 4).ok_or_else(|| bad("truncated manifest header"))? as usize;
    if count > 256 {
        return Err(bad("column count exceeds 256"));
    }
    let mut pos = 8usize;
    let mut out = Vec::with_capacity(count);
    let mut seen: HashSet<(u8, String)> = HashSet::with_capacity(count);
    for _ in 0..count {
        if pos + 8 > bytes.len() {
            return Err(bad("truncated column header"));
        }
        let scope_raw = bytes[pos];
        let type_raw = bytes[pos + 1];
        let scope = HotColScope::from_u8(scope_raw).ok_or_else(|| bad("invalid column scope"))?;
        let col_type = HotColType::from_u8(type_raw).ok_or_else(|| bad("invalid column type"))?;
        let name_len = read_u32_le(bytes, pos + 4).ok_or_else(|| bad("truncated column header"))? as usize;
        pos += 8;
        if name_len == 0 || name_len > 256 || pos + name_len + 16 > bytes.len() {
            return Err(bad("invalid or truncated column name"));
        }
        let name = std::str::from_utf8(&bytes[pos..pos + name_len])
            .map_err(|_| bad("invalid UTF-8 in column name"))?
            .to_string();
        if name.trim().is_empty() {
            return Err(bad("blank column name"));
        }
        pos += name_len;
        let rel_offset = read_u64_le(bytes, pos).ok_or_else(|| bad("truncated column offset"))?;
        let elem_len = read_u64_le(bytes, pos + 8).ok_or_else(|| bad("truncated column length"))?;
        pos += 16;
        if !seen.insert((scope_raw, name.clone())) {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("hot_cols.manifest: duplicate column '{name}'"),
            ));
        }
        out.push(DecodedHotColEntry { meta: HotColMeta { name, scope, col_type, elem_len }, rel_offset });
    }
    if pos != bytes.len() {
        return Err(bad("trailing bytes in manifest"));
    }
    Ok(out)
}

/// Build the serialized `RGRAPH01` header + section directory bytes plus the 8-byte integrity
/// checksum appended immediately after `dir_end`.
#[expect(
    clippy::cast_possible_truncation,
    reason = "RGRAPH01 header sizes, section counts, and dataset names fit in u32/usize"
)]
pub(crate) fn encode_header_and_directory(
    header_flags: u32,
    provenance: &Provenance,
    entries: &[SectionEntry],
    algo: ChecksumAlgo,
) -> (Vec<u8>, u64) {
    let dataset_bytes = provenance.dataset.as_bytes();
    let header_end = align_up((HEADER_FIXED_BYTES + dataset_bytes.len()) as u64, 8) as usize;
    let dir_end = header_end + entries.len() * DIR_ENTRY_BYTES;
    let total_meta = dir_end + 8;
    let mut buf = Vec::with_capacity(total_meta);

    buf.extend_from_slice(MAGIC);
    buf.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
    buf.extend_from_slice(&header_flags.to_le_bytes());
    buf.extend_from_slice(&provenance.node_count.to_le_bytes());
    buf.extend_from_slice(&provenance.edge_count.to_le_bytes());
    buf.extend_from_slice(&provenance.created_at.to_le_bytes());
    buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    buf.extend_from_slice(&(dataset_bytes.len() as u32).to_le_bytes());
    buf.extend_from_slice(dataset_bytes);
    buf.resize(header_end, 0);

    for e in entries {
        buf.extend_from_slice(&(e.kind as u32).to_le_bytes());
        buf.extend_from_slice(&e.elem_size.to_le_bytes());
        buf.extend_from_slice(&e.offset.to_le_bytes());
        buf.extend_from_slice(&e.elem_len.to_le_bytes());
        buf.extend_from_slice(&e.checksum.to_le_bytes());
        buf.extend_from_slice(&e.flags.to_le_bytes());
    }
    debug_assert_eq!(buf.len(), dir_end);

    let hdr_cksum = algo.hash(&buf);
    buf.extend_from_slice(&hdr_cksum.to_le_bytes());
    let meta_end = buf.len() as u64;
    (buf, meta_end)
}

/// Inspect an `RGRAPH01` snapshot from an in-memory byte slice.
///
/// # Errors
///
/// Returns `io::ErrorKind::InvalidData` if the snapshot header, directory, schema, or
/// (when `verify_checksums` is true) section checksums/structure are invalid.
pub fn inspect_snapshot_bytes(bytes: &[u8], verify_checksums: bool) -> io::Result<SnapshotInfo> {
    let file_bytes = bytes.len() as u64;
    if verify_checksums {
        let shared: Arc<[u8]> = Arc::from(bytes);
        let parsed = parse_header(&shared)?;
        let sorted_csr = (parsed.header_flags & COMPAT_FLAG_SORTED_CSR) != 0;
        let compressed_csr = (parsed.header_flags & INCOMPAT_FLAG_COMPRESSED_CSR) != 0;
        let checksum_algo = ChecksumAlgo::from_header_flags(parsed.header_flags);
        let snap = load_snapshot_from_backing(
            Backing::Shared(&shared),
            parsed.format_version,
            parsed.header_flags,
            parsed.provenance.clone(),
            &parsed.sections,
            VerifyMode::Full,
        )?;
        let has_label_index = snap.has_label_index();
        let named_hot_cols = snap.graph.named_hot_cols().iter().map(NamedHotCol::meta).collect();
        return Ok(SnapshotInfo {
            format_version: parsed.format_version,
            file_bytes,
            provenance: parsed.provenance,
            schema: snap.schema,
            sections: parsed.sections,
            sorted_csr,
            compressed_csr,
            checksum_algo,
            header_checksum: parsed.header_checksum,
            has_label_index,
            named_hot_cols,
        });
    }
    let parsed = parse_header(bytes)?;
    let sorted_csr = (parsed.header_flags & COMPAT_FLAG_SORTED_CSR) != 0;
    let compressed_csr = (parsed.header_flags & INCOMPAT_FLAG_COMPRESSED_CSR) != 0;
    let checksum_algo = ChecksumAlgo::from_header_flags(parsed.header_flags);
    let schema_entry = parsed
        .sections
        .iter()
        .copied()
        .find(|e| e.kind == SectionKind::SchemaBlob)
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "missing schema section"))?;
    let schema = Schema::from_bytes(section_slice(bytes, schema_entry)?)?;
    let has_label_index = parsed.sections.iter().any(|e| e.kind == SectionKind::LabelIndex && e.elem_len > 0);
    let named_hot_cols = match parsed.sections.iter().copied().find(|e| e.kind == SectionKind::HotColManifest) {
        Some(me) if me.elem_len > 0 => {
            decode_hot_col_manifest(section_slice(bytes, me)?)?.into_iter().map(|d| d.meta).collect()
        }
        _ => Vec::new(),
    };
    Ok(SnapshotInfo {
        format_version: parsed.format_version,
        file_bytes,
        provenance: parsed.provenance,
        schema,
        sections: parsed.sections,
        sorted_csr,
        compressed_csr,
        checksum_algo,
        header_checksum: parsed.header_checksum,
        has_label_index,
        named_hot_cols,
    })
}

/// Inspect snapshot header, provenance, embedded schema, and section table without faulting
/// the full graph into memory.
///
/// When `verify_checksums` is `true`, verifies both section checksums (CRC32C or legacy FNV-1a)
/// and full structural CSR, key/name index, label index, named hot column, and attribute integrity.
///
/// # Errors
///
/// Returns an I/O error if the file cannot be opened/mapped or fails header/checksum/structural validation.
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
pub fn inspect_snapshot(path: impl AsRef<Path>, verify_checksums: bool) -> io::Result<SnapshotInfo> {
    let path = path.as_ref();
    let mut file = File::open(path)?;
    let file_bytes = file.metadata()?.len();
    if verify_checksums {
        #[cfg(feature = "mmap")]
        {
            // SAFETY: read-only mapping for checksum + structural verification pass.
            let map = Arc::new(unsafe { Mmap::map(&file)? });
            let parsed = parse_header(&map)?;
            let sorted_csr = (parsed.header_flags & COMPAT_FLAG_SORTED_CSR) != 0;
            let compressed_csr = (parsed.header_flags & INCOMPAT_FLAG_COMPRESSED_CSR) != 0;
            let checksum_algo = ChecksumAlgo::from_header_flags(parsed.header_flags);
            let snap = load_snapshot_from_backing(
                Backing::Map(&map),
                parsed.format_version,
                parsed.header_flags,
                parsed.provenance.clone(),
                &parsed.sections,
                VerifyMode::Full,
            )?;
            let has_label_index = snap.has_label_index();
            let named_hot_cols = snap.graph.named_hot_cols().iter().map(NamedHotCol::meta).collect();
            return Ok(SnapshotInfo {
                format_version: parsed.format_version,
                file_bytes,
                provenance: parsed.provenance,
                schema: snap.schema,
                sections: parsed.sections,
                sorted_csr,
                compressed_csr,
                checksum_algo,
                header_checksum: parsed.header_checksum,
                has_label_index,
                named_hot_cols,
            });
        }
        #[cfg(not(feature = "mmap"))]
        {
            let bytes = fs::read(path)?;
            return inspect_snapshot_bytes(&bytes, true);
        }
    }

    if file_bytes < HEADER_FIXED_BYTES as u64 {
        return Err(io::Error::new(ErrorKind::InvalidData, "snapshot file is too small for header"));
    }
    let mut prefix = [0u8; HEADER_FIXED_BYTES];
    file.read_exact(&mut prefix)?;
    let section_count =
        read_u32_le(&prefix, 36).ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "truncated header"))? as usize;
    if section_count > MAX_SECTION_COUNT {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("snapshot section count {section_count} exceeds maximum {MAX_SECTION_COUNT}"),
        ));
    }
    let dataset_len =
        u64::from(read_u32_le(&prefix, 40).ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "truncated header"))?);
    let ds_end = (HEADER_FIXED_BYTES as u64)
        .checked_add(dataset_len)
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "dataset length overflow"))?;
    let dir_start = align_up(ds_end, 8);
    let dir_bytes = (section_count as u64)
        .checked_mul(DIR_ENTRY_BYTES as u64)
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "section count overflow"))?;
    let meta_end = dir_start
        .checked_add(dir_bytes)
        .and_then(|v| v.checked_add(8))
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "header directory length overflow"))?;
    if meta_end > file_bytes {
        return Err(io::Error::new(ErrorKind::InvalidData, "truncated RGRAPH01 header/directory"));
    }
    let meta_len = usize::try_from(meta_end)
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "header size exceeds address space"))?;
    let mut buf = vec![0u8; meta_len];
    buf[..HEADER_FIXED_BYTES].copy_from_slice(&prefix);
    file.read_exact(&mut buf[HEADER_FIXED_BYTES..])?;

    let parsed = parse_header(&buf)?;
    let sorted_csr = (parsed.header_flags & COMPAT_FLAG_SORTED_CSR) != 0;
    let compressed_csr = (parsed.header_flags & INCOMPAT_FLAG_COMPRESSED_CSR) != 0;
    let checksum_algo = ChecksumAlgo::from_header_flags(parsed.header_flags);
    let schema_entry = parsed
        .sections
        .iter()
        .copied()
        .find(|e| e.kind == SectionKind::SchemaBlob)
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "missing schema section"))?;
    let mut read_entry = |entry: SectionEntry| -> io::Result<Vec<u8>> {
        let len = entry
            .checked_byte_len()
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "section length overflow"))?;
        let end = entry
            .offset
            .checked_add(len)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "section offset overflow"))?;
        if end > file_bytes {
            return Err(io::Error::new(ErrorKind::InvalidData, "section extends past end of file"));
        }
        let len_usize = usize::try_from(len)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "section length exceeds address space"))?;
        let mut out = vec![0u8; len_usize];
        file.seek(SeekFrom::Start(entry.offset))?;
        file.read_exact(&mut out)?;
        Ok(out)
    };
    let schema = Schema::from_bytes(&read_entry(schema_entry)?)?;
    let has_label_index = parsed.sections.iter().any(|e| e.kind == SectionKind::LabelIndex && e.elem_len > 0);
    let named_hot_cols = match parsed.sections.iter().copied().find(|e| e.kind == SectionKind::HotColManifest) {
        Some(me) if me.elem_len > 0 => decode_hot_col_manifest(&read_entry(me)?)?.into_iter().map(|d| d.meta).collect(),
        _ => Vec::new(),
    };

    Ok(SnapshotInfo {
        format_version: parsed.format_version,
        file_bytes,
        provenance: parsed.provenance,
        schema,
        sections: parsed.sections,
        sorted_csr,
        compressed_csr,
        checksum_algo,
        header_checksum: parsed.header_checksum,
        has_label_index,
        named_hot_cols,
    })
}

pub(super) fn read_snapshot_header_from_file(file: &mut File) -> io::Result<(ParsedHeader, u64)> {
    let file_bytes = file.metadata()?.len();
    if file_bytes < HEADER_FIXED_BYTES as u64 {
        return Err(io::Error::new(ErrorKind::InvalidData, "snapshot file is too small for header"));
    }
    file.seek(SeekFrom::Start(0))?;
    let mut prefix = [0u8; HEADER_FIXED_BYTES];
    file.read_exact(&mut prefix)?;
    let section_count =
        read_u32_le(&prefix, 36).ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "truncated header"))? as usize;
    if section_count > MAX_SECTION_COUNT {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("snapshot section count {section_count} exceeds maximum {MAX_SECTION_COUNT}"),
        ));
    }
    let dataset_len =
        u64::from(read_u32_le(&prefix, 40).ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "truncated header"))?);
    let ds_end = (HEADER_FIXED_BYTES as u64)
        .checked_add(dataset_len)
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "dataset length overflow"))?;
    let dir_start = align_up(ds_end, 8);
    let dir_bytes = (section_count as u64)
        .checked_mul(DIR_ENTRY_BYTES as u64)
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "section count overflow"))?;
    let meta_end = dir_start
        .checked_add(dir_bytes)
        .and_then(|v| v.checked_add(8))
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "header directory length overflow"))?;
    if meta_end > file_bytes {
        return Err(io::Error::new(ErrorKind::InvalidData, "truncated RGRAPH01 header/directory"));
    }
    let meta_len = usize::try_from(meta_end)
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "header size exceeds address space"))?;
    let mut buf = vec![0u8; meta_len];
    buf[..HEADER_FIXED_BYTES].copy_from_slice(&prefix);
    file.read_exact(&mut buf[HEADER_FIXED_BYTES..])?;
    let parsed = parse_header(&buf)?;
    Ok((parsed, file_bytes))
}

pub(super) fn check_entry_file_bounds(entry: SectionEntry, file_bytes: u64) -> io::Result<u64> {
    let len = entry
        .checked_byte_len()
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, format!("{} length overflow", entry.kind.name())))?;
    let end = entry
        .offset
        .checked_add(len)
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, format!("{} offset overflow", entry.kind.name())))?;
    if end > file_bytes {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("section {} extends past end of file", entry.kind.name()),
        ));
    }
    Ok(len)
}

pub(super) fn read_entry_bytes_from_file(file: &mut File, file_bytes: u64, entry: SectionEntry) -> io::Result<Vec<u8>> {
    let len = check_entry_file_bounds(entry, file_bytes)?;
    let len_usize = usize::try_from(len)
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "section length exceeds address space"))?;
    let mut out = vec![0u8; len_usize];
    if len_usize > 0 {
        file.seek(SeekFrom::Start(entry.offset))?;
        file.read_exact(&mut out)?;
    }
    Ok(out)
}

#[derive(Debug)]
pub(super) struct ParsedHeader {
    pub(super) format_version: u32,
    pub(super) header_flags: u32,
    pub(super) provenance: Provenance,
    pub(super) sections: Vec<SectionEntry>,
    pub(super) header_checksum: Option<u64>,
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
pub(super) fn parse_header(buf: &[u8]) -> io::Result<ParsedHeader> {
    let bad = |msg: &str| io::Error::new(ErrorKind::InvalidData, msg.to_string());
    if buf.len() < HEADER_FIXED_BYTES {
        return Err(bad("snapshot file is too small for header"));
    }
    let magic = &buf[0..8];
    if magic != MAGIC {
        return Err(bad("invalid snapshot magic (expected RGRAPH01)"));
    }
    let format_version = read_u32_le(buf, 8).ok_or_else(|| bad("truncated header"))?;
    if format_version != FORMAT_VERSION {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("unsupported snapshot version {format_version} (expected {FORMAT_VERSION})"),
        ));
    }
    let flags = read_u32_le(buf, 12).ok_or_else(|| bad("truncated header"))?;
    if (flags & INCOMPAT_FLAGS_MASK & !KNOWN_INCOMPAT_FLAGS) != 0 {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("unsupported incompatible snapshot header flags {flags:#010x}"),
        ));
    }
    let node_count = read_u32_le(buf, 16).ok_or_else(|| bad("truncated header"))?;
    let edge_count = read_u64_le(buf, 20).ok_or_else(|| bad("truncated header"))?;
    let created_at = read_i64_le(buf, 28).ok_or_else(|| bad("truncated header"))?;
    let section_count = read_u32_le(buf, 36).ok_or_else(|| bad("truncated header"))? as usize;
    if section_count > MAX_SECTION_COUNT {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("snapshot section count {section_count} exceeds maximum {MAX_SECTION_COUNT}"),
        ));
    }
    let dataset_len = read_u32_le(buf, 40).ok_or_else(|| bad("truncated header"))? as usize;

    let ds_end = HEADER_FIXED_BYTES.checked_add(dataset_len).ok_or_else(|| bad("dataset length overflow"))?;
    if ds_end > buf.len() {
        return Err(bad("truncated dataset string in header"));
    }
    let dataset = std::str::from_utf8(&buf[HEADER_FIXED_BYTES..ds_end])
        .map_err(|_| bad("invalid UTF-8 in dataset header"))?
        .to_string();

    let dir_start = usize::try_from(align_up(ds_end as u64, 8)).map_err(|_| bad("header alignment overflow"))?;
    let dir_bytes = section_count.checked_mul(DIR_ENTRY_BYTES).ok_or_else(|| bad("section count overflow"))?;
    let dir_end = dir_start.checked_add(dir_bytes).ok_or_else(|| bad("section directory overflow"))?;
    let meta_end = dir_end.checked_add(8).ok_or_else(|| bad("header checksum offset overflow"))?;
    if meta_end > buf.len() {
        return Err(bad("truncated RGRAPH01 header/directory checksum"));
    }
    let stored = read_u64_le(buf, dir_end).ok_or_else(|| bad("truncated RGRAPH01 header/directory checksum"))?;
    let algo = ChecksumAlgo::from_header_flags(flags);
    let actual = algo.hash(&buf[..dir_end]);
    if actual != stored {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!(
                "RGRAPH01 {} header/directory integrity checksum mismatch: expected {stored:#018x}, got {actual:#018x}",
                algo.name()
            ),
        ));
    }
    let header_checksum = Some(stored);

    let mut sections = Vec::with_capacity(section_count);
    let mut seen_kinds: HashSet<u32> = HashSet::with_capacity(section_count);
    let mut non_empty_ranges: Vec<(u64, u64)> = Vec::with_capacity(section_count);
    for i in 0..section_count {
        let base = dir_start + i * DIR_ENTRY_BYTES;
        let raw_kind = read_u32_le(buf, base).ok_or_else(|| bad("truncated section directory"))?;
        let elem_size = read_u32_le(buf, base + 4).ok_or_else(|| bad("truncated section directory"))?;
        let offset = read_u64_le(buf, base + 8).ok_or_else(|| bad("truncated section directory"))?;
        let elem_len = read_u64_le(buf, base + 16).ok_or_else(|| bad("truncated section directory"))?;
        let checksum = read_u64_le(buf, base + 24).ok_or_else(|| bad("truncated section directory"))?;
        let section_flags = read_u64_le(buf, base + 32).ok_or_else(|| bad("truncated section directory"))?;

        if !seen_kinds.insert(raw_kind) {
            return Err(io::Error::new(ErrorKind::InvalidData, format!("duplicate snapshot section kind {raw_kind}")));
        }
        let byte_len = u64::from(elem_size)
            .checked_mul(elem_len)
            .ok_or_else(|| bad("section byte length overflow in directory"))?;
        let end = offset.checked_add(byte_len).ok_or_else(|| bad("section offset overflow in directory"))?;
        if byte_len > 0 {
            if offset < meta_end as u64 {
                return Err(bad("section payload overlaps snapshot header or directory"));
            }
            non_empty_ranges.push((offset, end));
        }
        let Some(kind) = SectionKind::from_u32(raw_kind) else {
            if (section_flags & SECTION_OPTIONAL) != 0 {
                continue;
            }
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("unknown required snapshot section kind {raw_kind}"),
            ));
        };
        sections.push(SectionEntry { kind, elem_size, offset, elem_len, checksum, flags: section_flags });
    }
    non_empty_ranges.sort_unstable_by_key(|&(start, _)| start);
    for win in non_empty_ranges.windows(2) {
        if win[0].1 > win[1].0 {
            return Err(bad("overlapping non-empty snapshot sections"));
        }
    }

    Ok(ParsedHeader {
        format_version,
        header_flags: flags,
        provenance: Provenance { node_count, edge_count, created_at, dataset },
        sections,
        header_checksum,
    })
}

pub(super) fn section_slice(map: &[u8], entry: SectionEntry) -> io::Result<&[u8]> {
    let start = usize::try_from(entry.offset)
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "section offset exceeds usize"))?;
    let byte_len = entry
        .checked_byte_len()
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "section byte length overflow"))?;
    let len =
        usize::try_from(byte_len).map_err(|_| io::Error::new(ErrorKind::InvalidData, "section size exceeds usize"))?;
    let end = start.checked_add(len).ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "section range overflow"))?;
    if end > map.len() {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("section {} extends past end of file", entry.kind.name()),
        ));
    }
    Ok(&map[start..end])
}
