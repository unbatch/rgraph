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

mod header;
mod reader;
#[cfg(test)]
mod tests;
mod verify;
mod writer;

use crate::hash::{crc32c, fnv1a_64};
use crate::hot_cols::HotColMeta;
use crate::schema::Schema;
use crate::snapshot::Provenance;

pub(crate) use header::encode_graph_stats;
#[allow(unused_imports)]
pub(crate) use header::encode_header_and_directory;
pub use header::{inspect_snapshot, inspect_snapshot_bytes};
pub use reader::{
    open_snapshot, open_snapshot_from_bytes, open_snapshot_from_bytes_with_options, open_snapshot_from_vec,
    open_snapshot_from_vec_with_options, open_snapshot_verified, open_snapshot_with_options,
};
pub(crate) use writer::StreamingSnapshotWriter;
#[allow(unused_imports)]
pub(crate) use writer::{InlineSectionWriter, StreamingSectionSource, StreamingSectionSpec, write_streaming_snapshot};
pub use writer::{
    compress_snapshot_file, decompress_snapshot_file, refresh_snapshot_edges, write_snapshot, write_snapshot_to_vec,
    write_snapshot_to_vec_with_checksum, write_snapshot_to_vec_with_options, write_snapshot_with_checksum,
    write_snapshot_with_options,
};

/// File magic identifying an `RGRAPH01` binary snapshot.
pub const MAGIC: &[u8; 8] = b"RGRAPH01";

/// Current `RGRAPH01` binary format version.
pub const FORMAT_VERSION: u32 = 1;

/// Options controlling `RGRAPH01` binary snapshot serialization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackOptions {
    pub checksum: ChecksumAlgo,
    /// Emit a compressed Roaring/bitpacked [`LabelIndex`](crate::label_index::LabelIndex) section.
    pub write_label_index: bool,
}

impl Default for PackOptions {
    fn default() -> Self {
        Self { checksum: ChecksumAlgo::Crc32c, write_label_index: true }
    }
}

/// Integrity verification level applied when opening an `RGRAPH01` snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum VerifyMode {
    /// Verify all section checksums plus full structural, ordering, attribute, and index integrity.
    Full,
    /// Skip section checksums while validating structural safety invariants (offsets, bounds,
    /// edge types, labels, weights, penalties, key node IDs). Default for [`open_snapshot`].
    #[default]
    Structural,
    /// Validate only the header+directory checksum, section layout, schema, hot-column manifest,
    /// endpoint bounds, and `LabelIndex` header (`<1 ms` open for trusted immutable snapshots).
    HeaderOnly,
}

/// Options controlling [`open_snapshot_with_options`] and in-memory snapshot open functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OpenOptions {
    pub verify: VerifyMode,
}

/// Low 16 bits of header `flags`: readers MUST reject unknown bits set in this mask.
pub const INCOMPAT_FLAGS_MASK: u32 = 0x0000_FFFF;

/// Incompatible header flag (`1 << 0`): CSR adjacency topology is stored as StreamVByte-4
/// compressed runs (`SectionKind::CsrCompOff` + `SectionKind::CsrCompData`) instead of flat
/// `CsrAdj` / `CsrEtype` arrays.
pub const INCOMPAT_FLAG_COMPRESSED_CSR: u32 = 1 << 0;

/// Bitmask of all low-16-bit incompatible flags understood by this reader.
const KNOWN_INCOMPAT_FLAGS: u32 = INCOMPAT_FLAG_COMPRESSED_CSR;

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
    /// Compressed CSR per-node byte offsets (`u32` if compressed blob `<= u32::MAX`, else `u64`, len `N + 1`).
    CsrCompOff = 36,
    /// Compressed CSR StreamVByte-4 + LEB128 delta-encoded adjacency runs (`u8`).
    CsrCompData = 37,
    /// Optional 4 KiB page-fence index (`u64` every 512th `key_hashes` entry) for `<= 1` I/O resolution.
    KeyRadixIndex = 38,
    /// Optional fixed 16-byte LE graph statistics (`version: u32, flags: u32, min_explicit_weight: f64`).
    GraphStats = 41,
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
            36 => Some(Self::CsrCompOff),
            37 => Some(Self::CsrCompData),
            38 => Some(Self::KeyRadixIndex),
            41 => Some(Self::GraphStats),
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
            Self::CsrCompOff => "csr.comp_off",
            Self::CsrCompData => "csr.comp_data",
            Self::KeyRadixIndex => "keys.radix",
            Self::GraphStats => "graph.stats",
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
                | Self::KeyRadixIndex
                | Self::GraphStats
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
    /// Whether the snapshot stores StreamVByte-4 compressed CSR rows ([`INCOMPAT_FLAG_COMPRESSED_CSR`]).
    pub compressed_csr: bool,
    /// Checksum algorithm used by section directory entries and the header/directory integrity checksum.
    pub checksum_algo: ChecksumAlgo,
    /// Verified header+directory integrity checksum.
    pub header_checksum: Option<u64>,
    /// Whether the snapshot includes a compressed Roaring/bitpacked `LabelIndex` section.
    pub has_label_index: bool,
    /// Metadata for any extensible named typed hot columns.
    pub named_hot_cols: Vec<HotColMeta>,
}

const HOT_COL_MANIFEST_VERSION: u32 = 1;
const GRAPH_STATS_VERSION: u32 = 1;
const GRAPH_STATS_BYTES: usize = 16;

const fn align_up(value: u64, align: u64) -> u64 {
    let rem = value % align;
    if rem == 0 { value } else { value + (align - rem) }
}
