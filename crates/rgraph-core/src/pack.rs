//! Single-file zero-copy binary snapshot format (`RGRAPH01`).
//!
//! # Layout
//!
//! ```text
//! [0..8]      magic = b"RGRAPH01"
//! [8..12]     format_version = 1u32 (LE)
//! [12..16]    flags: u32 (LE; low 16 bits = incompatible flags, high 16 bits = compatible flags)
//! [16..20]    node_count: u32 (LE)
//! [20..28]    edge_count: u64 (LE)
//! [28..36]    created_at: i64 (LE, Unix seconds)
//! [36..40]    section_count: u32 (LE)
//! [40..44]    dataset_len: u32 (LE)
//! [44..44+d]  dataset UTF-8 bytes
//! [pad to 8]
//! [dir]       section_count * 40-byte entries:
//!               kind: u32, elem_size: u32, offset: u64, elem_len: u64, checksum: u64, section_flags: u64
//! [checksum]  header_dir_checksum: u64 (LE; hash of [0..dir_end] using the header ChecksumAlgo)
//! [pad to 64]
//! [sections]  each payload starts at a 64-byte aligned file offset
//! ```
//!
//! Loading maps the file once via `mmap` and constructs zero-copy slice views directly over
//! the mapped bytes — zero parsing, zero heap copies for CSR arrays, keys, names, attributes,
//! extensible named hot columns, and compressed Roaring/bitpacked label indices.

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, BufWriter, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(feature = "mmap")]
use memmap2::Mmap;

use crate::attrs::{EdgeAttrs, NodeAttrs, StringDict, ValueTag};
use crate::graph::{ArcId, Graph, NodeId};
use crate::hash::{crc32c, fnv1a_64};
use crate::hot_cols::{HotColData, HotColMeta, HotColScope, HotColType, NamedHotCol};
use crate::label_index::LabelIndex;
use crate::region::{Pod, Region, as_bytes};
use crate::schema::Schema;
use crate::snapshot::{Provenance, Snapshot};

/// File magic identifying an `RGRAPH01` binary snapshot.
pub const MAGIC: &[u8; 8] = b"RGRAPH01";

/// Current `RGRAPH01` binary format version.
pub const FORMAT_VERSION: u32 = 1;

/// Options controlling `RGRAPH01` binary snapshot serialization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackOptions {
    pub checksum: ChecksumAlgo,
    /// Emit a compressed Roaring/bitpacked [`LabelIndex`] section.
    pub write_label_index: bool,
}

impl Default for PackOptions {
    fn default() -> Self {
        Self { checksum: ChecksumAlgo::Crc32c, write_label_index: true }
    }
}

/// Low 16 bits of header `flags`: readers MUST reject unknown bits set in this mask.
pub const INCOMPAT_FLAGS_MASK: u32 = 0x0000_FFFF;

/// High 16 bits of header `flags`: older readers MAY safely ignore unknown bits in this mask.
pub const COMPAT_FLAGS_MASK: u32 = 0xFFFF_0000;

/// Compatible header flag (`1 << 16`): every node's CSR adjacency row `(etype, adj)` is sorted
/// in ascending order, enabling `O(log deg)` binary search in `Graph::arcs_of_code`,
/// `Graph::find_arc_exact`, and `expand::neighbourhood`.
pub const COMPAT_FLAG_SORTED_CSR: u32 = 1 << 16;

/// Compatible header flag (`1 << 17`): section checksums use hardware-accelerated CRC32C
/// (zero-extended `u32` stored in the 64-bit directory checksum field) instead of legacy
/// 64-bit FNV-1a.
pub const COMPAT_FLAG_CHECKSUM_CRC32C: u32 = 1 << 17;

/// Section checksum algorithm stored in an `RGRAPH01` snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ChecksumAlgo {
    /// 64-bit FNV-1a checksum.
    Fnv1a64,
    /// Hardware-accelerated CRC32C / Castagnoli (default).
    #[default]
    Crc32c,
}

impl ChecksumAlgo {
    /// Human-readable algorithm label for `rgraph inspect` and JSON reports.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Fnv1a64 => "FNV-1a-64",
            Self::Crc32c => "CRC32C",
        }
    }

    /// Compute the 64-bit directory checksum value for `bytes`.
    #[must_use]
    #[inline]
    pub fn hash(self, bytes: &[u8]) -> u64 {
        match self {
            Self::Fnv1a64 => fnv1a_64(bytes),
            Self::Crc32c => u64::from(crc32c(bytes)),
        }
    }

    /// Decode the checksum algorithm from header `flags`.
    #[must_use]
    #[inline]
    pub const fn from_header_flags(flags: u32) -> Self {
        if (flags & COMPAT_FLAG_CHECKSUM_CRC32C) != 0 { Self::Crc32c } else { Self::Fnv1a64 }
    }
}

/// Directory `section_flags` bit indicating that an unknown `SectionKind` may be safely skipped.
pub const SECTION_OPTIONAL: u64 = 1 << 0;

/// Minimum section payload size before spawning a parallel checksum thread.
#[cfg(not(target_family = "wasm"))]
const PARALLEL_CHECKSUM_MIN_BYTES: usize = 1 << 20;

/// All section payloads are aligned to 64 bytes (cache-line & max POD alignment).
const SECTION_ALIGN: u64 = 64;

const DIR_ENTRY_BYTES: usize = 40;
const HEADER_FIXED_BYTES: usize = 44;
/// Maximum number of sections allowed in an `RGRAPH01` directory (prevents header `DoS`).
const MAX_SECTION_COUNT: usize = 256;

/// Section identifiers stored in the binary directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
#[repr(u32)]
pub enum SectionKind {
    SchemaBlob = 1,
    CsrOff = 2,
    CsrAdj = 3,
    CsrEtype = 4,
    CsrArcWeights = 5,
    NodeDegree = 6,
    NodeLabel = 7,
    NodePenalty = 8,
    KeyBlob = 9,
    KeyOff = 10,
    KeyHashes = 11,
    KeyNodes = 12,
    NameBlob = 13,
    NameOff = 14,
    NodeAttrDictBlob = 15,
    NodeAttrDictOff = 16,
    NodeAttrNodes = 17,
    NodeAttrNames = 18,
    NodeAttrTags = 19,
    NodeAttrValues = 20,
    EdgeAttrDictBlob = 21,
    EdgeAttrDictOff = 22,
    EdgeAttrPairs = 23,
    EdgeAttrEtypes = 24,
    EdgeAttrNames = 25,
    EdgeAttrTags = 26,
    EdgeAttrValues = 27,
    /// Optional UTF-8 JSON metadata (dataset provenance, license, sample queries).
    MetadataJson = 28,
    /// Optional CSR-aligned per-arc Unix timestamps (`i64`, `i64::MIN` sentinel when missing).
    CsrArcTimestamps = 29,
    /// Optional CSR-aligned per-arc amounts (`f64`, `f64::NAN` sentinel when missing).
    CsrArcAmounts = 30,
    /// Optional node-aligned hot category/jurisdiction codes (`u32`, `0` = unset).
    NodeHotCodes = 31,
    /// Optional node-aligned hot risk/relevance scores (`f32`, `f32::NAN` = unset).
    NodeHotScores = 32,
    /// Optional manifest describing extensible named typed hot columns.
    HotColManifest = 33,
    /// Optional 64-byte aligned payload blob backing extensible named typed hot columns.
    HotColData = 34,
    /// Optional compressed Roaring/bitpacked per-label node index.
    LabelIndex = 35,
}

impl SectionKind {
    #[must_use]
    pub const fn from_u32(v: u32) -> Option<Self> {
        match v {
            1 => Some(Self::SchemaBlob),
            2 => Some(Self::CsrOff),
            3 => Some(Self::CsrAdj),
            4 => Some(Self::CsrEtype),
            5 => Some(Self::CsrArcWeights),
            6 => Some(Self::NodeDegree),
            7 => Some(Self::NodeLabel),
            8 => Some(Self::NodePenalty),
            9 => Some(Self::KeyBlob),
            10 => Some(Self::KeyOff),
            11 => Some(Self::KeyHashes),
            12 => Some(Self::KeyNodes),
            13 => Some(Self::NameBlob),
            14 => Some(Self::NameOff),
            15 => Some(Self::NodeAttrDictBlob),
            16 => Some(Self::NodeAttrDictOff),
            17 => Some(Self::NodeAttrNodes),
            18 => Some(Self::NodeAttrNames),
            19 => Some(Self::NodeAttrTags),
            20 => Some(Self::NodeAttrValues),
            21 => Some(Self::EdgeAttrDictBlob),
            22 => Some(Self::EdgeAttrDictOff),
            23 => Some(Self::EdgeAttrPairs),
            24 => Some(Self::EdgeAttrEtypes),
            25 => Some(Self::EdgeAttrNames),
            26 => Some(Self::EdgeAttrTags),
            27 => Some(Self::EdgeAttrValues),
            28 => Some(Self::MetadataJson),
            29 => Some(Self::CsrArcTimestamps),
            30 => Some(Self::CsrArcAmounts),
            31 => Some(Self::NodeHotCodes),
            32 => Some(Self::NodeHotScores),
            33 => Some(Self::HotColManifest),
            34 => Some(Self::HotColData),
            35 => Some(Self::LabelIndex),
            _ => None,
        }
    }

    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::SchemaBlob => "schema",
            Self::CsrOff => "csr.off",
            Self::CsrAdj => "csr.adj",
            Self::CsrEtype => "csr.etype",
            Self::CsrArcWeights => "csr.arc_weights",
            Self::NodeDegree => "node.degree",
            Self::NodeLabel => "node.label",
            Self::NodePenalty => "node.penalty",
            Self::KeyBlob => "keys.blob",
            Self::KeyOff => "keys.off",
            Self::KeyHashes => "keys.hashes",
            Self::KeyNodes => "keys.nodes",
            Self::NameBlob => "names.blob",
            Self::NameOff => "names.off",
            Self::NodeAttrDictBlob => "node_attrs.dict.blob",
            Self::NodeAttrDictOff => "node_attrs.dict.off",
            Self::NodeAttrNodes => "node_attrs.nodes",
            Self::NodeAttrNames => "node_attrs.names",
            Self::NodeAttrTags => "node_attrs.tags",
            Self::NodeAttrValues => "node_attrs.values",
            Self::EdgeAttrDictBlob => "edge_attrs.dict.blob",
            Self::EdgeAttrDictOff => "edge_attrs.dict.off",
            Self::EdgeAttrPairs => "edge_attrs.pairs",
            Self::EdgeAttrEtypes => "edge_attrs.etypes",
            Self::EdgeAttrNames => "edge_attrs.names",
            Self::EdgeAttrTags => "edge_attrs.tags",
            Self::EdgeAttrValues => "edge_attrs.values",
            Self::MetadataJson => "metadata.json",
            Self::CsrArcTimestamps => "csr.arc_timestamps",
            Self::CsrArcAmounts => "csr.arc_amounts",
            Self::NodeHotCodes => "node.hot_codes",
            Self::NodeHotScores => "node.hot_scores",
            Self::HotColManifest => "hot_cols.manifest",
            Self::HotColData => "hot_cols.data",
            Self::LabelIndex => "node.label_index",
        }
    }

    #[must_use]
    pub const fn is_optional(self) -> bool {
        matches!(
            self,
            Self::MetadataJson
                | Self::CsrArcTimestamps
                | Self::CsrArcAmounts
                | Self::NodeHotCodes
                | Self::NodeHotScores
                | Self::HotColManifest
                | Self::HotColData
                | Self::LabelIndex
        )
    }
}

/// Metadata for one section in the binary directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct SectionEntry {
    pub kind: SectionKind,
    pub elem_size: u32,
    pub offset: u64,
    pub elem_len: u64,
    pub checksum: u64,
    pub flags: u64,
}

impl SectionEntry {
    #[must_use]
    pub const fn byte_len(&self) -> u64 {
        self.elem_len.saturating_mul(self.elem_size as u64)
    }

    #[must_use]
    pub const fn checked_byte_len(&self) -> Option<u64> {
        self.elem_len.checked_mul(self.elem_size as u64)
    }
}

/// Decoded snapshot header + directory returned by [`inspect_snapshot`].
#[derive(Debug, Clone)]
pub struct SnapshotInfo {
    pub format_version: u32,
    pub file_bytes: u64,
    pub provenance: Provenance,
    pub schema: Schema,
    pub sections: Vec<SectionEntry>,
    /// Whether the snapshot header advertises [`COMPAT_FLAG_SORTED_CSR`].
    pub sorted_csr: bool,
    /// Checksum algorithm used by section directory entries and the header/directory integrity checksum.
    pub checksum_algo: ChecksumAlgo,
    /// Verified header+directory integrity checksum.
    pub header_checksum: Option<u64>,
    /// Whether the snapshot includes a compressed Roaring/bitpacked `LabelIndex` section.
    pub has_label_index: bool,
    /// Metadata for any extensible named typed hot columns.
    pub named_hot_cols: Vec<HotColMeta>,
}

struct PendingSection<'a> {
    kind: SectionKind,
    elem_size: u32,
    elem_len: u64,
    bytes: &'a [u8],
}

impl<'a> PendingSection<'a> {
    fn from_slice<T: Pod>(kind: SectionKind, data: &'a [T]) -> Self {
        Self { kind, elem_size: std::mem::size_of::<T>() as u32, elem_len: data.len() as u64, bytes: as_bytes(data) }
    }
}

const fn align_up(value: u64, align: u64) -> u64 {
    let rem = value % align;
    if rem == 0 { value } else { value + (align - rem) }
}

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

/// Atomically serialize `snapshot` into an `RGRAPH01` binary file at `path` using the default
/// options ([`ChecksumAlgo::Crc32c`], compressed label index).
///
/// Writes to a sibling temporary file, flushes and fsyncs, then renames into place.
pub fn write_snapshot(snapshot: &Snapshot, path: &Path) -> io::Result<u64> {
    write_snapshot_with_options(snapshot, path, PackOptions::default())
}

/// Atomically serialize `snapshot` into an `RGRAPH01` binary file at `path` using the requested
/// section [`ChecksumAlgo`].
pub fn write_snapshot_with_checksum(snapshot: &Snapshot, path: &Path, algo: ChecksumAlgo) -> io::Result<u64> {
    write_snapshot_with_options(snapshot, path, PackOptions { checksum: algo, ..PackOptions::default() })
}

/// Atomically serialize `snapshot` into a binary file at `path` using custom [`PackOptions`].
///
/// Writes to a sibling temporary file, flushes and fsyncs, then renames into place.
pub fn write_snapshot_with_options(snapshot: &Snapshot, path: &Path, opts: PackOptions) -> io::Result<u64> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(
        ".{}.{}.{seq}.tmp",
        path.file_name().and_then(|s| s.to_str()).unwrap_or("snapshot"),
        std::process::id()
    );
    let tmp_path = path.with_file_name(tmp_name);

    let result = (|| -> io::Result<u64> {
        let file = File::create(&tmp_path)?;
        let mut w = BufWriter::with_capacity(1 << 20, file);
        let written = write_snapshot_to_writer(snapshot, &mut w, opts)?;
        w.flush()?;
        w.into_inner().map_err(io::IntoInnerError::into_error)?.sync_all()?;
        Ok(written)
    })();

    match result {
        Ok(total_bytes) => {
            if let Err(e) = fs::rename(&tmp_path, path) {
                let _ = fs::remove_file(&tmp_path);
                return Err(e);
            }
            Ok(total_bytes)
        }
        Err(e) => {
            let _ = fs::remove_file(&tmp_path);
            Err(e)
        }
    }
}

/// Serialize `snapshot` into an in-memory `RGRAPH01` byte vector using [`PackOptions::default`].
pub fn write_snapshot_to_vec(snapshot: &Snapshot) -> io::Result<Vec<u8>> {
    write_snapshot_to_vec_with_options(snapshot, PackOptions::default())
}

/// Serialize `snapshot` into an in-memory `RGRAPH01` byte vector using `algo`.
pub fn write_snapshot_to_vec_with_checksum(snapshot: &Snapshot, algo: ChecksumAlgo) -> io::Result<Vec<u8>> {
    write_snapshot_to_vec_with_options(snapshot, PackOptions { checksum: algo, ..PackOptions::default() })
}

/// Serialize `snapshot` into an in-memory byte vector using custom [`PackOptions`].
pub fn write_snapshot_to_vec_with_options(snapshot: &Snapshot, opts: PackOptions) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let _ = write_snapshot_to_writer(snapshot, &mut out, opts)?;
    Ok(out)
}

const HOT_COL_MANIFEST_VERSION: u32 = 1;

fn encode_named_hot_cols(cols: &[NamedHotCol]) -> (Vec<u8>, Vec<u8>) {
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
struct DecodedHotColEntry {
    meta: HotColMeta,
    rel_offset: u64,
}

fn decode_hot_col_manifest(bytes: &[u8]) -> io::Result<Vec<DecodedHotColEntry>> {
    let bad = |msg: &str| io::Error::new(ErrorKind::InvalidData, format!("hot_cols.manifest: {msg}"));
    if bytes.len() < 8 {
        return Err(bad("truncated manifest header"));
    }
    let version = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
    if version != HOT_COL_MANIFEST_VERSION {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("hot_cols.manifest: unsupported version {version}"),
        ));
    }
    let count = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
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
        let name_len = u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().unwrap()) as usize;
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
        let rel_offset = u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
        let elem_len = u64::from_le_bytes(bytes[pos + 8..pos + 16].try_into().unwrap());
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

/// Describe one section whose payload is either an in-memory slice or a temporary file on disk,
/// used by the disk-spilling external CSR builder to stream finalized snapshots with O(1) RAM.
pub(crate) enum StreamingSectionSource<'a> {
    Bytes(&'a [u8]),
    File(&'a Path),
}

pub(crate) struct StreamingSectionSpec<'a> {
    pub kind: SectionKind,
    pub elem_size: u32,
    pub elem_len: u64,
    pub byte_len: u64,
    pub checksum: u64,
    pub source: StreamingSectionSource<'a>,
}

/// Atomically stream a complete `RGRAPH01` snapshot from pre-checksummed section sources
/// (in-memory slices and/or spilled files on disk) to `out_path` using a bounded copy buffer.
#[allow(clippy::too_many_lines)]
pub(crate) fn write_streaming_snapshot(
    out_path: &Path,
    provenance: &Provenance,
    sorted_csr: bool,
    opts: PackOptions,
    sections: &[StreamingSectionSpec<'_>],
) -> io::Result<u64> {
    if let Some(parent) = out_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(
        ".{}.{}.{seq}.tmp",
        out_path.file_name().and_then(|s| s.to_str()).unwrap_or("snapshot"),
        std::process::id()
    );
    let tmp_path = out_path.with_file_name(tmp_name);

    let result = (|| -> io::Result<u64> {
        let dataset_bytes = provenance.dataset.as_bytes();
        let header_end = align_up((HEADER_FIXED_BYTES + dataset_bytes.len()) as u64, 8);
        let dir_end = header_end + (sections.len() * DIR_ENTRY_BYTES) as u64;
        let meta_end = dir_end + 8;
        let mut cursor = align_up(meta_end, SECTION_ALIGN);
        let mut entries = Vec::with_capacity(sections.len());
        for sec in sections {
            let offset = cursor;
            let flags = if sec.kind.is_optional() { SECTION_OPTIONAL } else { 0 };
            entries.push(SectionEntry {
                kind: sec.kind,
                elem_size: sec.elem_size,
                offset,
                elem_len: sec.elem_len,
                checksum: sec.checksum,
                flags,
            });
            cursor = align_up(offset + sec.byte_len, SECTION_ALIGN);
        }

        let mut header_flags = if sorted_csr { COMPAT_FLAG_SORTED_CSR } else { 0u32 };
        if opts.checksum == ChecksumAlgo::Crc32c {
            header_flags |= COMPAT_FLAG_CHECKSUM_CRC32C;
        }
        let (hdr_buf, mut written) = encode_header_and_directory(header_flags, provenance, &entries, opts.checksum);

        let file = File::create(&tmp_path)?;
        let mut w = BufWriter::with_capacity(1 << 20, file);
        w.write_all(&hdr_buf)?;

        let mut copy_buf = vec![0u8; 1 << 20];
        for (sec, entry) in sections.iter().zip(&entries) {
            if entry.offset > written {
                write_zeros(&mut w, (entry.offset - written) as usize)?;
                written = entry.offset;
            }
            match sec.source {
                StreamingSectionSource::Bytes(slice) => {
                    if slice.len() as u64 != sec.byte_len {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!(
                                "streaming section {} size mismatch: expected {}, got {}",
                                sec.kind.name(),
                                sec.byte_len,
                                slice.len()
                            ),
                        ));
                    }
                    w.write_all(slice)?;
                    written += slice.len() as u64;
                }
                StreamingSectionSource::File(path) => {
                    let mut src = File::open(path)?;
                    let mut copied = 0u64;
                    loop {
                        let n = src.read(&mut copy_buf)?;
                        if n == 0 {
                            break;
                        }
                        w.write_all(&copy_buf[..n])?;
                        copied += n as u64;
                    }
                    if copied != sec.byte_len {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!(
                                "streaming section {} size mismatch: expected {}, copied {}",
                                sec.kind.name(),
                                sec.byte_len,
                                copied
                            ),
                        ));
                    }
                    written += copied;
                }
            }
        }
        if cursor > written {
            write_zeros(&mut w, (cursor - written) as usize)?;
            written = cursor;
        }
        w.flush()?;
        w.into_inner().map_err(io::IntoInnerError::into_error)?.sync_all()?;
        Ok(written)
    })();

    match result {
        Ok(total_bytes) => {
            if let Err(e) = fs::rename(&tmp_path, out_path) {
                let _ = fs::remove_file(&tmp_path);
                return Err(e);
            }
            Ok(total_bytes)
        }
        Err(e) => {
            let _ = fs::remove_file(&tmp_path);
            Err(e)
        }
    }
}

#[allow(clippy::too_many_lines)]
fn write_snapshot_to_writer<W: Write>(snapshot: &Snapshot, w: &mut W, opts: PackOptions) -> io::Result<u64> {
    snapshot.schema.validate()?;
    let schema_bytes = snapshot.schema.to_bytes();
    let algo = opts.checksum;

    let (off, adj, etype, arc_weights, degree, label, penalty) = snapshot.graph.raw_parts();
    let (arc_timestamps, arc_amounts, node_hot_codes, node_hot_scores) = snapshot.graph.raw_hot_parts();
    let (off_bytes, off_elem_size, off_elem_len) = off.as_section_bytes();
    let (key_blob, key_off, key_hashes, key_nodes, name_blob, name_off) = snapshot.raw_key_and_name_parts();
    let (na_dict, na_nodes, na_names, na_tags, na_values) = snapshot.node_attrs.raw_parts();
    let (na_dict_blob, na_dict_off) = na_dict.raw_parts();
    let (ea_dict, ea_pairs, ea_etypes, ea_names, ea_tags, ea_values) = snapshot.edge_attrs.raw_parts();
    let (ea_dict_blob, ea_dict_off) = ea_dict.raw_parts();

    let (hot_manifest_bytes, hot_data_bytes) = if snapshot.graph.named_hot_cols().is_empty() {
        (Vec::new(), Vec::new())
    } else {
        encode_named_hot_cols(snapshot.graph.named_hot_cols())
    };
    let built_label_index: Option<LabelIndex> =
        if opts.write_label_index && !label.is_empty() && !snapshot.has_label_index() {
            Some(LabelIndex::build(label))
        } else {
            None
        };
    let label_index_bytes: &[u8] = if opts.write_label_index {
        if let Some(ref built) = built_label_index { built.as_bytes() } else { snapshot.label_index().as_bytes() }
    } else {
        &[]
    };

    let mut sections = vec![
        PendingSection::from_slice(SectionKind::SchemaBlob, &schema_bytes),
        PendingSection {
            kind: SectionKind::CsrOff,
            elem_size: off_elem_size,
            elem_len: off_elem_len,
            bytes: off_bytes,
        },
        PendingSection::from_slice(SectionKind::CsrAdj, adj),
        PendingSection::from_slice(SectionKind::CsrEtype, etype),
        PendingSection::from_slice(SectionKind::CsrArcWeights, arc_weights),
        PendingSection::from_slice(SectionKind::NodeDegree, degree),
        PendingSection::from_slice(SectionKind::NodeLabel, label),
        PendingSection::from_slice(SectionKind::NodePenalty, penalty),
        PendingSection::from_slice(SectionKind::KeyBlob, key_blob),
        PendingSection::from_slice(SectionKind::KeyOff, key_off),
        PendingSection::from_slice(SectionKind::KeyHashes, key_hashes),
        PendingSection::from_slice(SectionKind::KeyNodes, key_nodes),
        PendingSection::from_slice(SectionKind::NameBlob, name_blob),
        PendingSection::from_slice(SectionKind::NameOff, name_off),
        PendingSection::from_slice(SectionKind::NodeAttrDictBlob, na_dict_blob),
        PendingSection::from_slice(SectionKind::NodeAttrDictOff, na_dict_off),
        PendingSection::from_slice(SectionKind::NodeAttrNodes, na_nodes),
        PendingSection::from_slice(SectionKind::NodeAttrNames, na_names),
        PendingSection::from_slice(SectionKind::NodeAttrTags, na_tags),
        PendingSection::from_slice(SectionKind::NodeAttrValues, na_values),
        PendingSection::from_slice(SectionKind::EdgeAttrDictBlob, ea_dict_blob),
        PendingSection::from_slice(SectionKind::EdgeAttrDictOff, ea_dict_off),
        PendingSection::from_slice(SectionKind::EdgeAttrPairs, ea_pairs),
        PendingSection::from_slice(SectionKind::EdgeAttrEtypes, ea_etypes),
        PendingSection::from_slice(SectionKind::EdgeAttrNames, ea_names),
        PendingSection::from_slice(SectionKind::EdgeAttrTags, ea_tags),
        PendingSection::from_slice(SectionKind::EdgeAttrValues, ea_values),
    ];
    if !arc_timestamps.is_empty() {
        sections.push(PendingSection::from_slice(SectionKind::CsrArcTimestamps, arc_timestamps));
    }
    if !arc_amounts.is_empty() {
        sections.push(PendingSection::from_slice(SectionKind::CsrArcAmounts, arc_amounts));
    }
    if !node_hot_codes.is_empty() {
        sections.push(PendingSection::from_slice(SectionKind::NodeHotCodes, node_hot_codes));
    }
    if !node_hot_scores.is_empty() {
        sections.push(PendingSection::from_slice(SectionKind::NodeHotScores, node_hot_scores));
    }
    if !hot_manifest_bytes.is_empty() {
        sections.push(PendingSection::from_slice(SectionKind::HotColManifest, &hot_manifest_bytes));
        sections.push(PendingSection::from_slice(SectionKind::HotColData, &hot_data_bytes));
    }
    if !label_index_bytes.is_empty() {
        sections.push(PendingSection::from_slice(SectionKind::LabelIndex, label_index_bytes));
    }

    let dataset_bytes = snapshot.provenance.dataset.as_bytes();
    let header_end = align_up((HEADER_FIXED_BYTES + dataset_bytes.len()) as u64, 8);
    let dir_end = header_end + (sections.len() * DIR_ENTRY_BYTES) as u64;
    let meta_end = dir_end + 8;

    let mut checksums = vec![0u64; sections.len()];
    #[cfg(target_family = "wasm")]
    {
        for (idx, sec) in sections.iter().enumerate() {
            checksums[idx] = algo.hash(sec.bytes);
        }
    }
    #[cfg(not(target_family = "wasm"))]
    {
        let mut large_indices = Vec::new();
        for (idx, sec) in sections.iter().enumerate() {
            if sec.bytes.len() >= PARALLEL_CHECKSUM_MIN_BYTES {
                large_indices.push(idx);
            } else {
                checksums[idx] = algo.hash(sec.bytes);
            }
        }
        match large_indices.as_slice() {
            [] => {}
            &[idx] => {
                checksums[idx] = algo.hash(sections[idx].bytes);
            }
            many => {
                std::thread::scope(|s| -> io::Result<()> {
                    let handles: Vec<_> = many
                        .iter()
                        .map(|&idx| {
                            let bytes = sections[idx].bytes;
                            (idx, s.spawn(move || algo.hash(bytes)))
                        })
                        .collect();
                    for (idx, h) in handles {
                        checksums[idx] = h.join().map_err(|_| io::Error::other("checksum worker panicked"))?;
                    }
                    Ok(())
                })?;
            }
        }
    }

    let mut cursor = align_up(meta_end, SECTION_ALIGN);
    let mut entries = Vec::with_capacity(sections.len());
    for (sec, checksum) in sections.iter().zip(checksums) {
        let offset = cursor;
        let flags = if sec.kind.is_optional() { SECTION_OPTIONAL } else { 0 };
        entries.push(SectionEntry {
            kind: sec.kind,
            elem_size: sec.elem_size,
            offset,
            elem_len: sec.elem_len,
            checksum,
            flags,
        });
        cursor = align_up(offset + sec.bytes.len() as u64, SECTION_ALIGN);
    }

    let mut header_flags = if snapshot.graph.is_sorted_csr() { COMPAT_FLAG_SORTED_CSR } else { 0u32 };
    if algo == ChecksumAlgo::Crc32c {
        header_flags |= COMPAT_FLAG_CHECKSUM_CRC32C;
    }

    let (hdr_buf, mut written) = encode_header_and_directory(header_flags, &snapshot.provenance, &entries, algo);
    w.write_all(&hdr_buf)?;

    for (sec, entry) in sections.iter().zip(&entries) {
        if entry.offset > written {
            write_zeros(w, (entry.offset - written) as usize)?;
            written = entry.offset;
        }
        w.write_all(sec.bytes)?;
        written += sec.bytes.len() as u64;
    }
    if cursor > written {
        write_zeros(w, (cursor - written) as usize)?;
        written = cursor;
    }

    Ok(written)
}

fn write_zeros<W: Write>(w: &mut W, mut count: usize) -> io::Result<()> {
    const ZEROS: [u8; 64] = [0u8; 64];
    while count > 0 {
        let n = count.min(ZEROS.len());
        w.write_all(&ZEROS[..n])?;
        count -= n;
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Backing<'a> {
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
/// The header + section directory integrity checksum is always verified.
/// When compiled without the `mmap` feature, reads the file into a shared byte buffer instead.
pub fn open_snapshot(path: impl AsRef<Path>) -> io::Result<Snapshot> {
    open_snapshot_verified(path, false)
}

/// Map an `RGRAPH01` snapshot file zero-copy from disk, optionally verifying section
/// checksums (CRC32C or FNV-1a) and full CSR/index/attribute structural integrity.
pub fn open_snapshot_verified(path: impl AsRef<Path>, verify_checksums: bool) -> io::Result<Snapshot> {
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
            verify_checksums,
        )
    }
    #[cfg(not(feature = "mmap"))]
    {
        let bytes = fs::read(path)?;
        open_snapshot_from_vec(bytes, verify_checksums)
    }
}

/// Open an `RGRAPH01` snapshot directly from an in-memory shared byte buffer (`Arc<[u8]>`).
///
/// Zero-copy for naturally aligned sections and requires neither filesystem access nor `mmap`,
/// making it suitable for `wasm32-unknown-unknown`, embedded blobs, and FFI byte buffers.
#[allow(clippy::needless_pass_by_value)]
pub fn open_snapshot_from_bytes(bytes: Arc<[u8]>, verify: bool) -> io::Result<Snapshot> {
    let parsed = parse_header(&bytes)?;
    load_snapshot_from_backing(
        Backing::Shared(&bytes),
        parsed.format_version,
        parsed.header_flags,
        parsed.provenance,
        &parsed.sections,
        verify,
    )
}

/// Open an `RGRAPH01` snapshot directly from an owned `Vec<u8>` without copying the underlying
/// buffer into an `Arc<[u8]>`, avoiding a 2x peak memory spike on memory-constrained targets
/// such as `wasm32-unknown-unknown`.
pub fn open_snapshot_from_vec(bytes: Vec<u8>, verify: bool) -> io::Result<Snapshot> {
    let shared = Arc::new(bytes);
    let parsed = parse_header(&shared)?;
    load_snapshot_from_backing(
        Backing::SharedVec(&shared),
        parsed.format_version,
        parsed.header_flags,
        parsed.provenance,
        &parsed.sections,
        verify,
    )
}

/// Inspect an `RGRAPH01` snapshot from an in-memory byte slice.
pub fn inspect_snapshot_bytes(bytes: &[u8], verify_checksums: bool) -> io::Result<SnapshotInfo> {
    let file_bytes = bytes.len() as u64;
    if verify_checksums {
        let shared: Arc<[u8]> = Arc::from(bytes);
        let parsed = parse_header(&shared)?;
        let sorted_csr = (parsed.header_flags & COMPAT_FLAG_SORTED_CSR) != 0;
        let checksum_algo = ChecksumAlgo::from_header_flags(parsed.header_flags);
        let snap = load_snapshot_from_backing(
            Backing::Shared(&shared),
            parsed.format_version,
            parsed.header_flags,
            parsed.provenance.clone(),
            &parsed.sections,
            true,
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
            checksum_algo,
            header_checksum: parsed.header_checksum,
            has_label_index,
            named_hot_cols,
        });
    }
    let parsed = parse_header(bytes)?;
    let sorted_csr = (parsed.header_flags & COMPAT_FLAG_SORTED_CSR) != 0;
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
        checksum_algo,
        header_checksum: parsed.header_checksum,
        has_label_index,
        named_hot_cols,
    })
}

#[allow(clippy::too_many_lines)]
fn load_snapshot_from_backing(
    backing: Backing<'_>,
    format_version: u32,
    header_flags: u32,
    provenance: Provenance,
    entries: &[SectionEntry],
    verify: bool,
) -> io::Result<Snapshot> {
    let raw = backing.as_slice();
    if format_version != FORMAT_VERSION {
        return Err(io::Error::new(ErrorKind::InvalidData, format!("unsupported snapshot version {format_version}")));
    }

    if verify {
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

    let off_entry = find(SectionKind::CsrOff)?;
    let off = match off_entry.elem_size {
        4 => crate::graph::CsrOff::U32(backing.region::<u32>(off_entry)?),
        8 => crate::graph::CsrOff::U64(backing.region::<ArcId>(off_entry)?),
        other => {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("unsupported csr.off element size {other} (expected 4 or 8)"),
            ));
        }
    };
    let adj = backing.region::<NodeId>(find(SectionKind::CsrAdj)?)?;
    let etype = backing.region::<u8>(find(SectionKind::CsrEtype)?)?;
    let arc_weights = backing.region::<f32>(find(SectionKind::CsrArcWeights)?)?;
    let arc_timestamps = match find_opt(SectionKind::CsrArcTimestamps) {
        Some(e) => backing.region::<i64>(e)?,
        None => Region::default(),
    };
    let arc_amounts = match find_opt(SectionKind::CsrArcAmounts) {
        Some(e) => backing.region::<f64>(e)?,
        None => Region::default(),
    };
    let degree = backing.region::<u32>(find(SectionKind::NodeDegree)?)?;
    let label = backing.region::<u8>(find(SectionKind::NodeLabel)?)?;
    let penalty = backing.region::<f32>(find(SectionKind::NodePenalty)?)?;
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
    if off.len() != expected_off_len
        || (!degree.is_empty() && degree.len() != expected_nodes)
        || label.len() != expected_nodes
        || penalty.len() != expected_nodes
        || adj.len() != etype.len()
        || (!arc_weights.is_empty() && arc_weights.len() != adj.len())
        || (!arc_timestamps.is_empty() && arc_timestamps.len() != adj.len())
        || (!arc_amounts.is_empty() && arc_amounts.len() != adj.len())
        || (!node_hot_codes.is_empty() && node_hot_codes.len() != expected_nodes)
        || (!node_hot_scores.is_empty() && node_hot_scores.len() != expected_nodes)
        || off.get(0) != 0
        || off.get(expected_nodes) != adj.len() as u64
    {
        return Err(io::Error::new(ErrorKind::InvalidData, "corrupted CSR dimensions in snapshot"));
    }

    let sorted_csr = (header_flags & COMPAT_FLAG_SORTED_CSR) != 0;

    // Always validate structural safety invariants that would otherwise panic during query
    // execution, even when `verify == false` skips section checksums.
    if !off.is_monotonic() {
        return Err(io::Error::new(ErrorKind::InvalidData, "non-monotonic CSR offsets in snapshot"));
    }
    let max_et = schema.edge_types.len() as u8;
    for (&v, &code) in adj.iter().zip(etype.iter()) {
        if (v as usize) >= expected_nodes {
            return Err(io::Error::new(ErrorKind::InvalidData, "out-of-bounds node id in CSR adjacency"));
        }
        if (code & crate::graph::TYPE_MASK) >= max_et {
            return Err(io::Error::new(ErrorKind::InvalidData, "out-of-bounds edge type id in CSR etype"));
        }
    }
    for &w in arc_weights.iter() {
        if !w.is_nan() && (!w.is_finite() || w <= 0.0) {
            return Err(io::Error::new(ErrorKind::InvalidData, format!("invalid explicit arc weight {w} in snapshot")));
        }
    }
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

    if verify {
        if sorted_csr {
            for u in 0..expected_nodes {
                let range = off.arcs(u as NodeId);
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

    let mut graph = Graph::from_csr_parts_with_hot_cols(
        &schema,
        off,
        adj,
        etype,
        arc_weights,
        arc_timestamps,
        arc_amounts,
        degree,
        label,
        penalty,
        node_hot_codes,
        node_hot_scores,
        sorted_csr,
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
            let expected_len = match entry.meta.scope {
                HotColScope::Node => expected_nodes as u64,
                HotColScope::Arc => graph.arc_count() as u64,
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
                    if verify {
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
                    if verify {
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
        Some(e) if e.elem_len > 0 => LabelIndex::from_region(backing.region::<u8>(e)?, expected_nodes, verify)?,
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

    for &n in key_nodes.iter() {
        if (n as usize) >= expected_nodes {
            return Err(io::Error::new(ErrorKind::InvalidData, "out-of-bounds node id in key_nodes"));
        }
    }

    if verify {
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

    let na_dict_blob = backing.region::<u8>(find(SectionKind::NodeAttrDictBlob)?)?;
    let na_dict_off = backing.region::<u64>(find(SectionKind::NodeAttrDictOff)?)?;
    let na_nodes = backing.region::<NodeId>(find(SectionKind::NodeAttrNodes)?)?;
    let na_names = backing.region::<u32>(find(SectionKind::NodeAttrNames)?)?;
    let na_tags = backing.region::<u8>(find(SectionKind::NodeAttrTags)?)?;
    let na_values = backing.region::<u64>(find(SectionKind::NodeAttrValues)?)?;
    if na_nodes.len() != na_names.len() || na_nodes.len() != na_tags.len() || na_nodes.len() != na_values.len() {
        return Err(io::Error::new(ErrorKind::InvalidData, "corrupted node attribute column lengths"));
    }
    if verify {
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
            if tag == ValueTag::String && (na_values[i] > u64::from(u32::MAX) || (na_values[i] as usize) >= na_dict_len)
            {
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
    if verify {
        verify_dict_offsets(&ea_dict_off, ea_dict_blob.len(), "edge_attrs.dict")?;
        let ea_dict_len = ea_dict_off.len().saturating_sub(1);
        let max_et = schema.edge_types.len() as u8;
        for win in ea_pairs.windows(2) {
            if win[0] > win[1] {
                return Err(io::Error::new(ErrorKind::InvalidData, "unsorted edge_attrs.pairs in snapshot"));
            }
        }
        for i in 0..ea_pairs.len() {
            let pair = ea_pairs[i];
            let src = (pair >> 32) as usize;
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
            if tag == ValueTag::String && (ea_values[i] > u64::from(u32::MAX) || (ea_values[i] as usize) >= ea_dict_len)
            {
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
    .with_label_index(label_index))
}

/// Inspect snapshot header, provenance, embedded schema, and section table without faulting
/// the full graph into memory.
///
/// When `verify_checksums` is `true`, verifies both section checksums (CRC32C or legacy FNV-1a)
/// and full structural CSR, key/name index, label index, named hot column, and attribute integrity.
#[allow(clippy::too_many_lines)]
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
            let checksum_algo = ChecksumAlgo::from_header_flags(parsed.header_flags);
            let snap = load_snapshot_from_backing(
                Backing::Map(&map),
                parsed.format_version,
                parsed.header_flags,
                parsed.provenance.clone(),
                &parsed.sections,
                true,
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
    let section_count = u32::from_le_bytes(prefix[36..40].try_into().unwrap()) as usize;
    if section_count > MAX_SECTION_COUNT {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("snapshot section count {section_count} exceeds maximum {MAX_SECTION_COUNT}"),
        ));
    }
    let dataset_len = u64::from(u32::from_le_bytes(prefix[40..44].try_into().unwrap()));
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
        checksum_algo,
        header_checksum: parsed.header_checksum,
        has_label_index,
        named_hot_cols,
    })
}

fn verify_one_section(e: SectionEntry, slice: &[u8], algo: ChecksumAlgo) -> io::Result<()> {
    let actual = algo.hash(slice);
    if actual != e.checksum {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!(
                "{} checksum mismatch in section {}: expected {:#018x}, got {:#018x}",
                algo.name(),
                e.kind.name(),
                e.checksum,
                actual
            ),
        ));
    }
    Ok(())
}

fn verify_sections_parallel(map: &[u8], entries: &[SectionEntry], algo: ChecksumAlgo) -> io::Result<()> {
    #[cfg(target_family = "wasm")]
    {
        for &e in entries {
            let slice = section_slice(map, e)?;
            verify_one_section(e, slice, algo)?;
        }
        Ok(())
    }
    #[cfg(not(target_family = "wasm"))]
    {
        let mut large: Vec<(SectionEntry, &[u8])> = Vec::new();
        for &e in entries {
            let slice = section_slice(map, e)?;
            if slice.len() >= PARALLEL_CHECKSUM_MIN_BYTES {
                large.push((e, slice));
            } else {
                verify_one_section(e, slice, algo)?;
            }
        }
        match large.len() {
            0 => {}
            1 => {
                let (e, slice) = large[0];
                verify_one_section(e, slice, algo)?;
            }
            _ => {
                std::thread::scope(|scope| -> io::Result<()> {
                    let handles: Vec<_> = large
                        .into_iter()
                        .map(|(e, slice)| scope.spawn(move || verify_one_section(e, slice, algo)))
                        .collect();
                    for h in handles {
                        h.join().map_err(|_| io::Error::other("checksum verification worker panicked"))??;
                    }
                    Ok(())
                })?;
            }
        }
        Ok(())
    }
}

fn verify_dict_offsets(off: &[u64], blob_len: usize, label: &str) -> io::Result<()> {
    if off.is_empty() {
        return Ok(());
    }
    if off[0] != 0 || *off.last().unwrap() > blob_len as u64 {
        return Err(io::Error::new(ErrorKind::InvalidData, format!("{label}: offset bounds exceed blob length")));
    }
    for win in off.windows(2) {
        if win[0] > win[1] {
            return Err(io::Error::new(ErrorKind::InvalidData, format!("{label}: non-monotonic offsets")));
        }
    }
    Ok(())
}

/// Incrementally replace edges of the edge types specified in `refresh_mask` while preserving
/// the exact node set, node keys, display names, node attributes, and all untouched edge types.
#[must_use]
#[allow(clippy::too_many_lines)]
pub fn refresh_snapshot_edges(
    base: &Snapshot,
    refresh_mask: u64,
    new_edges: &[(NodeId, NodeId, crate::schema::EdgeTypeId, Option<f32>)],
    new_edge_attrs: crate::attrs::EdgeAttrsBuilder,
) -> Snapshot {
    let n = base.graph.node_count();
    let keep_ts = base.graph.has_arc_timestamps();
    let keep_amt = base.graph.has_arc_amounts();
    let (_, _, _, _, base_degree, _, _) = base.graph.raw_parts();
    let has_base_degree = !base_degree.is_empty();
    let cap = base.graph.arc_count() / 2 + new_edges.len();
    let mut combined: Vec<(NodeId, NodeId, crate::schema::EdgeTypeId, Option<f32>)> = Vec::with_capacity(cap);
    let mut combined_ts: Vec<i64> = if keep_ts { Vec::with_capacity(cap) } else { Vec::new() };
    let mut combined_amt: Vec<f64> = if keep_amt { Vec::with_capacity(cap) } else { Vec::new() };
    let base_arc_named: Vec<&NamedHotCol> =
        base.graph.named_hot_cols().iter().filter(|c| c.scope == HotColScope::Arc).collect();
    let mut combined_arc_named: Vec<crate::hot_cols::NamedEdgeHotInput> = base_arc_named
        .iter()
        .map(|col| match &col.data {
            HotColData::I64(_) => {
                crate::hot_cols::NamedEdgeHotInput::I64 { name: col.name.clone(), values: Vec::with_capacity(cap) }
            }
            HotColData::U32(_) => {
                crate::hot_cols::NamedEdgeHotInput::U32 { name: col.name.clone(), values: Vec::with_capacity(cap) }
            }
            HotColData::F32(_) => {
                crate::hot_cols::NamedEdgeHotInput::F32 { name: col.name.clone(), values: Vec::with_capacity(cap) }
            }
            HotColData::F64(_) => {
                crate::hot_cols::NamedEdgeHotInput::F64 { name: col.name.clone(), values: Vec::with_capacity(cap) }
            }
        })
        .collect();
    let mut removed_arcs: Vec<u32> = if has_base_degree { vec![0; n] } else { Vec::new() };
    let mut kept_arcs: Vec<u32> = if has_base_degree { vec![0; n] } else { Vec::new() };

    // Keep all forward stored edges from untouched edge types.
    for u in 0..n as NodeId {
        for arc in base.graph.arcs(u) {
            if !base.graph.arc_forward(arc) {
                continue;
            }
            let et = base.graph.arc_type(arc);
            let v = base.graph.arc_target(arc);
            if et < 64 && (refresh_mask & (1u64 << et)) != 0 {
                if has_base_degree && u != v {
                    removed_arcs[u as usize] = removed_arcs[u as usize].saturating_add(1);
                    removed_arcs[v as usize] = removed_arcs[v as usize].saturating_add(1);
                }
                continue;
            }
            if has_base_degree && u != v {
                kept_arcs[u as usize] = kept_arcs[u as usize].saturating_add(1);
                kept_arcs[v as usize] = kept_arcs[v as usize].saturating_add(1);
            }
            combined.push((u, v, et, base.graph.arc_explicit_weight(arc)));
            if keep_ts {
                combined_ts.push(base.graph.arc_timestamp(arc).unwrap_or(crate::hot_cols::MISSING_TIMESTAMP));
            }
            if keep_amt {
                combined_amt.push(base.graph.arc_amount(arc).unwrap_or(crate::hot_cols::MISSING_AMOUNT));
            }
            for (src_col, dst_col) in base_arc_named.iter().zip(&mut combined_arc_named) {
                match (&src_col.data, dst_col) {
                    (HotColData::I64(r), crate::hot_cols::NamedEdgeHotInput::I64 { values, .. }) => {
                        values.push(r.get(arc).copied().unwrap_or(crate::hot_cols::MISSING_TIMESTAMP));
                    }
                    (HotColData::U32(r), crate::hot_cols::NamedEdgeHotInput::U32 { values, .. }) => {
                        values.push(r.get(arc).copied().unwrap_or(crate::hot_cols::UNSET_NODE_CODE));
                    }
                    (HotColData::F32(r), crate::hot_cols::NamedEdgeHotInput::F32 { values, .. }) => {
                        values.push(r.get(arc).copied().unwrap_or(crate::hot_cols::UNSET_NODE_SCORE));
                    }
                    (HotColData::F64(r), crate::hot_cols::NamedEdgeHotInput::F64 { values, .. }) => {
                        values.push(r.get(arc).copied().unwrap_or(crate::hot_cols::MISSING_AMOUNT));
                    }
                    _ => {}
                }
            }
        }
    }
    combined.extend_from_slice(new_edges);
    if keep_ts {
        combined_ts.resize(combined.len(), crate::hot_cols::MISSING_TIMESTAMP);
    }
    if keep_amt {
        combined_amt.resize(combined.len(), crate::hot_cols::MISSING_AMOUNT);
    }
    for dst_col in &mut combined_arc_named {
        match dst_col {
            crate::hot_cols::NamedEdgeHotInput::I64 { values, .. } => {
                values.resize(combined.len(), crate::hot_cols::MISSING_TIMESTAMP);
            }
            crate::hot_cols::NamedEdgeHotInput::U32 { values, .. } => {
                values.resize(combined.len(), crate::hot_cols::UNSET_NODE_CODE);
            }
            crate::hot_cols::NamedEdgeHotInput::F32 { values, .. } => {
                values.resize(combined.len(), crate::hot_cols::UNSET_NODE_SCORE);
            }
            crate::hot_cols::NamedEdgeHotInput::F64 { values, .. } => {
                values.resize(combined.len(), crate::hot_cols::MISSING_AMOUNT);
            }
        }
    }

    let explicit_degrees = if has_base_degree {
        let mut added_arcs = vec![0u32; n];
        for &(u, v, _, _) in new_edges {
            if u != v && (u as usize) < n && (v as usize) < n {
                added_arcs[u as usize] = added_arcs[u as usize].saturating_add(1);
                added_arcs[v as usize] = added_arcs[v as usize].saturating_add(1);
            }
        }
        let mut adjusted = Vec::with_capacity(n);
        let mut matches_csr = true;
        for i in 0..n {
            let deg = base_degree[i].saturating_sub(removed_arcs[i]).saturating_add(added_arcs[i]);
            if deg != kept_arcs[i].saturating_add(added_arcs[i]) {
                matches_csr = false;
            }
            adjusted.push(deg);
        }
        if matches_csr { None } else { Some(adjusted) }
    } else {
        None
    };

    let labels: Vec<u8> = (0..n as NodeId).map(|u| base.graph.label(u)).collect();
    let node_named = base.graph.clone_node_named_hot_cols();
    let mut new_graph = if combined_arc_named.is_empty() && node_named.is_empty() {
        crate::graph::build_csr_with_hot_cols(
            &base.schema,
            n,
            labels,
            &combined,
            explicit_degrees,
            keep_ts.then_some(combined_ts.as_slice()),
            keep_amt.then_some(combined_amt.as_slice()),
            None,
            None,
        )
    } else {
        crate::graph::build_csr_with_named_hot_cols(
            &base.schema,
            n,
            labels,
            &combined,
            explicit_degrees,
            keep_ts.then_some(combined_ts.as_slice()),
            keep_amt.then_some(combined_amt.as_slice()),
            None,
            None,
            &combined_arc_named,
            node_named,
        )
    };
    let (hot_codes, hot_scores) = base.graph.clone_node_hot_regions();
    new_graph.set_node_hot_regions(hot_codes, hot_scores);

    // Zero-copy O(1) `Arc::clone` for mmap-backed cold sections (deep copy when heap-owned).
    let cloned_node_attrs = base.node_attrs.clone();
    let edge_attrs = if !base.edge_attrs.is_empty() && !new_edge_attrs.has_types_outside(refresh_mask) {
        let mut merged = base.edge_attrs.builder_without(refresh_mask);
        new_edge_attrs.merge_into(&mut merged);
        merged.finish()
    } else {
        new_edge_attrs.finish()
    };
    let (kb, ko, kh, kn, nb, no) = base.clone_key_and_name_regions();
    let provenance = Provenance {
        node_count: n as u32,
        edge_count: (new_graph.arc_count() / 2) as u64,
        created_at: Provenance::now_unix(),
        dataset: base.provenance.dataset.clone(),
    };

    Snapshot::from_regions(
        base.schema.clone(),
        provenance,
        new_graph,
        cloned_node_attrs,
        edge_attrs,
        kb,
        ko,
        kh,
        kn,
        nb,
        no,
        0,
    )
    .with_label_index(base.label_index().clone())
}

#[derive(Debug)]
struct ParsedHeader {
    format_version: u32,
    header_flags: u32,
    provenance: Provenance,
    sections: Vec<SectionEntry>,
    header_checksum: Option<u64>,
}

#[allow(clippy::too_many_lines)]
fn parse_header(buf: &[u8]) -> io::Result<ParsedHeader> {
    let bad = |msg: &str| io::Error::new(ErrorKind::InvalidData, msg.to_string());
    if buf.len() < HEADER_FIXED_BYTES {
        return Err(bad("snapshot file is too small for header"));
    }
    let magic = &buf[0..8];
    if magic != MAGIC {
        return Err(bad("invalid snapshot magic (expected RGRAPH01)"));
    }
    let format_version = u32::from_le_bytes(buf[8..12].try_into().unwrap());
    if format_version != FORMAT_VERSION {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("unsupported snapshot version {format_version} (expected {FORMAT_VERSION})"),
        ));
    }
    let flags = u32::from_le_bytes(buf[12..16].try_into().unwrap());
    if (flags & INCOMPAT_FLAGS_MASK) != 0 {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("unsupported incompatible snapshot header flags {flags:#010x}"),
        ));
    }
    let node_count = u32::from_le_bytes(buf[16..20].try_into().unwrap());
    let edge_count = u64::from_le_bytes(buf[20..28].try_into().unwrap());
    let created_at = i64::from_le_bytes(buf[28..36].try_into().unwrap());
    let section_count = u32::from_le_bytes(buf[36..40].try_into().unwrap()) as usize;
    if section_count > MAX_SECTION_COUNT {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("snapshot section count {section_count} exceeds maximum {MAX_SECTION_COUNT}"),
        ));
    }
    let dataset_len = u32::from_le_bytes(buf[40..44].try_into().unwrap()) as usize;

    let ds_end = HEADER_FIXED_BYTES.checked_add(dataset_len).ok_or_else(|| bad("dataset length overflow"))?;
    if ds_end > buf.len() {
        return Err(bad("truncated dataset string in header"));
    }
    let dataset = std::str::from_utf8(&buf[HEADER_FIXED_BYTES..ds_end])
        .map_err(|_| bad("invalid UTF-8 in dataset header"))?
        .to_string();

    let dir_start = align_up(ds_end as u64, 8) as usize;
    let dir_bytes = section_count.checked_mul(DIR_ENTRY_BYTES).ok_or_else(|| bad("section count overflow"))?;
    let dir_end = dir_start.checked_add(dir_bytes).ok_or_else(|| bad("section directory overflow"))?;
    let meta_end = dir_end.checked_add(8).ok_or_else(|| bad("header checksum offset overflow"))?;
    if meta_end > buf.len() {
        return Err(bad("truncated RGRAPH01 header/directory checksum"));
    }
    let stored = u64::from_le_bytes(buf[dir_end..meta_end].try_into().unwrap());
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
        let raw_kind = u32::from_le_bytes(buf[base..base + 4].try_into().unwrap());
        let elem_size = u32::from_le_bytes(buf[base + 4..base + 8].try_into().unwrap());
        let offset = u64::from_le_bytes(buf[base + 8..base + 16].try_into().unwrap());
        let elem_len = u64::from_le_bytes(buf[base + 16..base + 24].try_into().unwrap());
        let checksum = u64::from_le_bytes(buf[base + 24..base + 32].try_into().unwrap());
        let section_flags = u64::from_le_bytes(buf[base + 32..base + 40].try_into().unwrap());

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

fn section_slice(map: &[u8], entry: SectionEntry) -> io::Result<&[u8]> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attrs::{AttrValue, EdgeAttrsBuilder, NodeAttrsBuilder};
    use crate::graph::build_csr;
    use crate::schema::Schema;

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
        align_up((HEADER_FIXED_BYTES + dataset_len) as u64, 8) as usize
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

        // Low-16-bit incompatible flag must be rejected.
        bytes[12..16].copy_from_slice(&1u32.to_le_bytes());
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
        let old_data_start = align_up(old_meta_end as u64, SECTION_ALIGN) as usize;
        let new_count = old_count + 1;
        let new_dir_end = dir_start + new_count * DIR_ENTRY_BYTES;
        let new_meta_end = new_dir_end + 8;
        let new_data_start = align_up(new_meta_end as u64, SECTION_ALIGN) as usize;
        let delta = (new_data_start - old_data_start) as u64;

        let build_with_unknown = |flags: u64| -> Vec<u8> {
            let mut out = Vec::new();
            out.extend_from_slice(&orig[..dir_start]);
            out[36..40].copy_from_slice(&(new_count as u32).to_le_bytes());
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
                let offset = u64::from_le_bytes(bytes[base + 8..base + 16].try_into().unwrap()) as usize;
                let elem_len = u64::from_le_bytes(bytes[base + 16..base + 24].try_into().unwrap()) as usize;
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

        let refreshed =
            refresh_snapshot_edges(&mapped, 1u64 << e_knows, &[(1, 2, e_knows, None)], EdgeAttrsBuilder::new());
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
                let offset = u64::from_le_bytes(bytes[base + 8..base + 16].try_into().unwrap()) as usize;
                let elem_len = u64::from_le_bytes(bytes[base + 16..base + 24].try_into().unwrap()) as usize;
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

    #[test]
    fn parallel_checksum_path_verifies_and_detects_corruption_for_large_sections() {
        // 140_000 nodes gives >= 2 sections >= 1 MiB (KeyOff/NameOff/KeyHashes are 140k * 8B > 1.1 MiB),
        // exercising the multi-threaded `large_indices.len() > 1` branch in both write and verify.
        let mut schema = Schema::new(0.0);
        let l = schema.add_label("N", false).unwrap();
        let e = schema.add_edge_type("E", 1.0, false).unwrap();
        let n = 140_000usize;
        let graph = build_csr(&schema, n, vec![l; n], &[(0, 1, e, None), (1, 2, e, None)], None);
        let prov = Provenance { node_count: n as u32, edge_count: 2, created_at: 1_700_000_000, dataset: "big".into() };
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
        let large_count = info.sections.iter().filter(|s| s.byte_len() as usize >= PARALLEL_CHECKSUM_MIN_BYTES).count();
        assert!(large_count >= 2, "expected >= 2 sections >= 1 MiB, got {large_count}");

        // Corrupt one byte inside a >= 1 MiB section without updating its checksum.
        let mut bytes = fs::read(&path).expect("read large snapshot");
        let big_sec =
            info.sections.iter().find(|s| s.byte_len() as usize >= PARALLEL_CHECKSUM_MIN_BYTES).expect("large section");
        bytes[big_sec.offset as usize] ^= 0x55;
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
        let first_off =
            u64::from_le_bytes(overlap[non_empty_bases[0] + 8..non_empty_bases[0] + 16].try_into().unwrap());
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
        let view = v2_loaded
            .graph
            .view(v2_loaded.schema.all_edge_types_mask(), 100, crate::Direction::Outgoing)
            .with_filter(pred);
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
}
