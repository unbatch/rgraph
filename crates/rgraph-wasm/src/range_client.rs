//! Streaming HTTP `Range` (`bytes=start-end`) partial reader for uncompressed `RGRAPH01` snapshots.
//!
//! Enables browsers (via [`crate::WasmRangeReader`]) and embedded callers (via [`RangeClient`]) to
//! inspect remote `RGRAPH01` headers, schemas, section metadata, node keys/names, and per-node CSR
//! adjacency slices from Cloudflare R2 / S3 / static HTTP servers using small `206 Partial Content`
//! byte-range requests without downloading multi-gigabyte `.rgraph.gz` archives.
//!
//! # Security & Anti-DoS Guarantees
//! - Every HTTP response MUST return status `206 Partial Content` (rejects `200 OK` full-file
//!   responses that would exhaust browser memory).
//! - Rejects non-identity `Content-Encoding` (e.g. `gzip`, `br`) and gzip magic bytes (`0x1f 0x8b`)
//!   at offset 0 so compressed objects are never mis-sliced.
//! - Strictly parses `Content-Range: bytes <start>-<end>/<total>`, verifying exact byte-range match,
//!   exact body length, and constant `total_size` across all requests in a session.
//! - Enforces [`MAX_RANGE_BYTES`] (`16 MiB` default, [`HARD_MAX_RANGE_BYTES`] = `64 MiB` ceiling)
//!   and [`MAX_HEADER_META_BYTES`] (`1 MiB`) before allocating buffers.
//! - Uses checked 64-bit arithmetic for all offset/length calculations (no integer overflow or
//!   32-bit `wasm32` `usize` truncation) and verifies the `RGRAPH01` header+directory integrity
//!   checksum unconditionally.

use std::collections::HashSet;
use std::fmt::{self, Write as _};

use rgraph_core::graph::{FORWARD, NodeId, TYPE_MASK};
use rgraph_core::pack::{
    COMPAT_FLAG_SORTED_CSR, ChecksumAlgo, FORMAT_VERSION, INCOMPAT_FLAG_COMPRESSED_CSR, INCOMPAT_FLAGS_MASK, MAGIC,
    SECTION_OPTIONAL, SectionKind,
};
use rgraph_core::report::schema_to_json;
use rgraph_core::schema::Schema;
use rgraph_core::snapshot::Provenance;

/// Default maximum number of bytes accepted in a single HTTP `Range` request or response (`16 MiB`).
pub const MAX_RANGE_BYTES: u64 = 16 * 1024 * 1024;

/// Absolute upper ceiling for caller-configured `max_range_bytes` (`64 MiB`).
pub const HARD_MAX_RANGE_BYTES: u64 = 64 * 1024 * 1024;

/// Default initial probe size (`16 KiB`) covering the 44-byte header, dataset name, and full
/// section directory (`<= 256 * 40` bytes + 8-byte checksum) in a single HTTP Range round-trip.
pub const INITIAL_HEADER_PROBE_BYTES: u64 = 16 * 1024;

/// Maximum permitted `RGRAPH01` header + dataset + section directory + checksum size (`1 MiB`).
pub const MAX_HEADER_META_BYTES: u64 = 1024 * 1024;

/// Maximum permitted `Content-Range` header string length (anti-DoS bound).
pub const MAX_CONTENT_RANGE_HEADER_BYTES: usize = 128;

/// Frozen `RGRAPH01` fixed header prefix size in bytes.
pub const HEADER_FIXED_BYTES: usize = 44;

/// Frozen `RGRAPH01` section directory entry size in bytes.
pub const DIR_ENTRY_BYTES: usize = 40;

/// Frozen maximum number of section directory entries permitted by `RGRAPH01`.
pub const MAX_SECTION_COUNT: usize = 256;

const KNOWN_INCOMPAT_FLAGS: u32 = INCOMPAT_FLAG_COMPRESSED_CSR;
const MAX_HEADER_CONTINUATION_STEPS: usize = 256;

/// Structured errors returned by the streaming HTTP `Range` parser, validator, and `RGRAPH01`
/// partial reader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RangeError {
    /// Invalid configuration or caller argument.
    InvalidConfig(String),
    /// Invalid HTTP `Range` bounds or arithmetic overflow.
    InvalidRange(String),
    /// Requested or returned slice exceeds `max_range_bytes` or `MAX_HEADER_META_BYTES`.
    RangeLimitExceeded { requested: u64, limit: u64 },
    /// Remote server returned an HTTP status other than `206 Partial Content`.
    UnexpectedStatus { status: u16, detail: String },
    /// Missing or malformed `Content-Range` header.
    InvalidContentRange(String),
    /// Response range, length, or total file size did not match expectations.
    RangeMismatch(String),
    /// Response carried compressed `Content-Encoding` or gzip magic bytes.
    CompressedResponse(String),
    /// Remote `RGRAPH01` header, directory, checksum, or section layout is invalid.
    InvalidSnapshot(String),
    /// Requested section or node is absent or unsupported in partial mode.
    NotAvailable(String),
    /// Underlying transport error from [`ByteRangeTransport`].
    Transport(String),
}

impl fmt::Display for RangeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(msg)
            | Self::InvalidRange(msg)
            | Self::InvalidContentRange(msg)
            | Self::RangeMismatch(msg)
            | Self::CompressedResponse(msg)
            | Self::InvalidSnapshot(msg)
            | Self::NotAvailable(msg)
            | Self::Transport(msg) => f.write_str(msg),
            Self::RangeLimitExceeded { requested, limit } => {
                write!(f, "byte range size {requested} exceeds maximum limit of {limit} bytes")
            }
            Self::UnexpectedStatus { status, detail } => {
                write!(f, "expected HTTP 206 Partial Content, got HTTP {status}: {detail}")
            }
        }
    }
}

impl std::error::Error for RangeError {}

/// Inclusive byte range `[start, end_inclusive]` corresponding to HTTP `Range: bytes=start-end`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    pub start: u64,
    pub end_inclusive: u64,
}

impl ByteRange {
    /// Construct a validated inclusive byte range bounded by `max_range_bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if `max_range_bytes` is out of bounds, `start > end_inclusive`,
    /// length calculation overflows `u64`, or the range length exceeds `max_range_bytes`.
    pub fn new(start: u64, end_inclusive: u64, max_range_bytes: u64) -> Result<Self, RangeError> {
        let cap = validate_max_range_bytes(max_range_bytes)?;
        if start > end_inclusive {
            return Err(RangeError::InvalidRange(format!(
                "invalid byte range: start {start} > end_inclusive {end_inclusive}"
            )));
        }
        let len = end_inclusive
            .checked_sub(start)
            .and_then(|d| d.checked_add(1))
            .ok_or_else(|| RangeError::InvalidRange("byte range length overflow".to_string()))?;
        if len > cap {
            return Err(RangeError::RangeLimitExceeded { requested: len, limit: cap });
        }
        Ok(Self { start, end_inclusive })
    }

    /// Construct a validated inclusive byte range from `(offset, len)` bounded by `max_range_bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if `len == 0`, `len > max_range_bytes`, or `offset + len - 1` overflows.
    pub fn from_offset_len(offset: u64, len: u64, max_range_bytes: u64) -> Result<Self, RangeError> {
        let cap = validate_max_range_bytes(max_range_bytes)?;
        if len == 0 {
            return Err(RangeError::InvalidRange("byte range length must be > 0".to_string()));
        }
        if len > cap {
            return Err(RangeError::RangeLimitExceeded { requested: len, limit: cap });
        }
        let end_inclusive = offset
            .checked_add(len - 1)
            .ok_or_else(|| RangeError::InvalidRange("byte range offset + length overflow".to_string()))?;
        Ok(Self { start: offset, end_inclusive })
    }

    /// Exact number of bytes covered by this inclusive range.
    #[must_use]
    pub const fn len(&self) -> u64 {
        (self.end_inclusive - self.start).saturating_add(1)
    }

    /// Always `false` for a valid inclusive [`ByteRange`] (`start <= end_inclusive`).
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        false
    }

    /// Format as an RFC 9110 `Range` request header value (`"bytes=<start>-<end>"`).
    #[must_use]
    pub fn to_header_value(&self) -> String {
        format!("bytes={}-{}", self.start, self.end_inclusive)
    }
}

/// Parsed RFC 9110 `Content-Range: bytes <start>-<end>/<total>` response header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContentRange {
    pub start: u64,
    pub end_inclusive: u64,
    pub total_size: u64,
}

impl ContentRange {
    /// Exact number of bytes declared in this `Content-Range` response.
    #[must_use]
    pub const fn len(&self) -> u64 {
        (self.end_inclusive - self.start).saturating_add(1)
    }

    /// Always `false` for a valid inclusive [`ContentRange`].
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        false
    }
}

/// Raw HTTP `Range` response metadata and payload passed to the validator or returned by a
/// [`ByteRangeTransport`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeResponse {
    pub status: u16,
    pub content_range: Option<String>,
    pub content_encoding: Option<String>,
    pub body: Vec<u8>,
}

/// Pluggable synchronous HTTP `Range` transport for [`RangeClient`].
pub trait ByteRangeTransport {
    /// Execute an HTTP `GET` request carrying `Range: <range.to_header_value()>` and return the
    /// status code, `Content-Range` header, optional `Content-Encoding` header, and response body.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError::Transport`] (or any [`RangeError`]) if the underlying fetch fails.
    fn fetch_range(&self, range: ByteRange) -> Result<RangeResponse, RangeError>;
}

/// Validate a caller-provided `max_range_bytes` cap against `1..=HARD_MAX_RANGE_BYTES`.
///
/// # Errors
///
/// Returns [`RangeError::InvalidConfig`] if `max_range_bytes` is `0` or exceeds
/// [`HARD_MAX_RANGE_BYTES`].
pub fn validate_max_range_bytes(max_range_bytes: u64) -> Result<u64, RangeError> {
    if max_range_bytes == 0 {
        return Err(RangeError::InvalidConfig("max_range_bytes must be > 0".to_string()));
    }
    if max_range_bytes > HARD_MAX_RANGE_BYTES {
        return Err(RangeError::InvalidConfig(format!(
            "max_range_bytes {max_range_bytes} exceeds hard ceiling {HARD_MAX_RANGE_BYTES}"
        )));
    }
    Ok(max_range_bytes)
}

fn parse_strict_u64(raw: &str, field: &str) -> Result<u64, RangeError> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(RangeError::InvalidContentRange(format!(
            "invalid Content-Range {field}: expected unsigned ASCII integer"
        )));
    }
    raw.parse::<u64>().map_err(|_| RangeError::InvalidContentRange(format!("Content-Range {field} overflows u64")))
}

/// Parse and validate an RFC 9110 `Content-Range: bytes <start>-<end>/<total>` header value.
///
/// Rejects unsatisfied (`bytes */N`), unknown-length (`bytes a-b/*`), non-`bytes` units,
/// control characters, oversized headers, inverted bounds, and `u64` overflows.
///
/// # Errors
///
/// Returns [`RangeError::InvalidContentRange`] if the header is syntactically or semantically invalid.
pub fn parse_content_range(header: &str) -> Result<ContentRange, RangeError> {
    if header.len() > MAX_CONTENT_RANGE_HEADER_BYTES {
        return Err(RangeError::InvalidContentRange(format!(
            "Content-Range header length {} exceeds limit {MAX_CONTENT_RANGE_HEADER_BYTES}",
            header.len()
        )));
    }
    if header.bytes().any(|b| (b < 0x20 && b != b'\t') || b == 0x7f) {
        return Err(RangeError::InvalidContentRange("Content-Range header contains control characters".to_string()));
    }
    let trimmed = header.trim_matches(|c| c == ' ' || c == '\t');
    if trimmed.contains('\t') {
        return Err(RangeError::InvalidContentRange(
            "Content-Range header contains interior tab character".to_string(),
        ));
    }
    let Some((unit, spec)) = trimmed.split_once(' ') else {
        return Err(RangeError::InvalidContentRange(
            "malformed Content-Range header (expected 'bytes <start>-<end>/<total>')".to_string(),
        ));
    };
    if !unit.eq_ignore_ascii_case("bytes") {
        return Err(RangeError::InvalidContentRange(format!("unsupported Content-Range unit '{unit}'")));
    }
    if spec.starts_with(' ') || spec.ends_with(' ') {
        return Err(RangeError::InvalidContentRange("unexpected extra whitespace in Content-Range".to_string()));
    }
    let Some((span, total_str)) = spec.split_once('/') else {
        return Err(RangeError::InvalidContentRange("Content-Range missing '/<total>'".to_string()));
    };
    if total_str == "*" {
        return Err(RangeError::InvalidContentRange(
            "Content-Range with unknown total size ('/*') is not supported for RGRAPH01".to_string(),
        ));
    }
    let Some((start_str, end_str)) = span.split_once('-') else {
        return Err(RangeError::InvalidContentRange("Content-Range missing '<start>-<end>'".to_string()));
    };
    let start = parse_strict_u64(start_str, "start")?;
    let end_inclusive = parse_strict_u64(end_str, "end")?;
    let total_size = parse_strict_u64(total_str, "total")?;

    if total_size == 0 {
        return Err(RangeError::InvalidContentRange("Content-Range total size must be > 0".to_string()));
    }
    if start > end_inclusive {
        return Err(RangeError::InvalidContentRange(format!("Content-Range start {start} > end {end_inclusive}")));
    }
    if end_inclusive >= total_size {
        return Err(RangeError::InvalidContentRange(format!(
            "Content-Range end {end_inclusive} >= total size {total_size}"
        )));
    }
    let _len = end_inclusive
        .checked_sub(start)
        .and_then(|d| d.checked_add(1))
        .ok_or_else(|| RangeError::InvalidContentRange("Content-Range span overflows u64".to_string()))?;

    Ok(ContentRange { start, end_inclusive, total_size })
}

/// Validate an HTTP `206 Partial Content` response against the requested [`ByteRange`],
/// `max_range_bytes` cap, optional `Content-Encoding`, and previously observed `total_size`.
///
/// # Errors
///
/// Returns [`RangeError`] if the HTTP status is not `206`, `Content-Encoding` is compressed,
/// `Content-Range` is missing/invalid/mismatched, `body.len()` exceeds `max_range_bytes` or
/// disagrees with `Content-Range`, `total_size` drifted, or gzip magic bytes appear at offset 0.
#[expect(clippy::too_many_arguments, reason = "explicit protocol validator avoids opaque option bags")]
pub fn validate_range_response(
    status: u16,
    content_range_header: Option<&str>,
    content_encoding: Option<&str>,
    expected_range: ByteRange,
    expected_total_size: Option<u64>,
    body: &[u8],
    max_range_bytes: u64,
    allow_eof_clamp: bool,
) -> Result<ContentRange, RangeError> {
    let cap = validate_max_range_bytes(max_range_bytes)?;
    if status != 206 {
        let detail = match status {
            200 => "server returned 200 OK instead of 206 Partial Content (Range requests not honoured)".to_string(),
            416 => "requested byte range is not satisfiable (HTTP 416)".to_string(),
            _ => "remote server did not return partial content".to_string(),
        };
        return Err(RangeError::UnexpectedStatus { status, detail });
    }
    if let Some(enc) = content_encoding {
        let trimmed = enc.trim();
        if !trimmed.is_empty() && !trimmed.eq_ignore_ascii_case("identity") {
            return Err(RangeError::CompressedResponse(format!(
                "HTTP Range inspection requires uncompressed Content-Encoding, got '{trimmed}'"
            )));
        }
    }
    let body_len = body.len() as u64;
    if body_len > cap {
        return Err(RangeError::RangeLimitExceeded { requested: body_len, limit: cap });
    }
    let raw_cr = content_range_header.ok_or_else(|| {
        RangeError::InvalidContentRange("HTTP 206 response is missing required Content-Range header".to_string())
    })?;
    let parsed = parse_content_range(raw_cr)?;
    if parsed.len() > cap {
        return Err(RangeError::RangeLimitExceeded { requested: parsed.len(), limit: cap });
    }
    if let Some(prev_total) = expected_total_size
        && parsed.total_size != prev_total
    {
        return Err(RangeError::RangeMismatch(format!(
            "remote file size changed during session: expected {prev_total} bytes, got {}",
            parsed.total_size
        )));
    }
    if parsed.start != expected_range.start {
        return Err(RangeError::RangeMismatch(format!(
            "Content-Range start {} does not match requested start {}",
            parsed.start, expected_range.start
        )));
    }
    let expected_end = if allow_eof_clamp {
        expected_range.end_inclusive.min(parsed.total_size - 1)
    } else {
        expected_range.end_inclusive
    };
    if parsed.end_inclusive != expected_end {
        return Err(RangeError::RangeMismatch(format!(
            "Content-Range end {} does not match expected end {expected_end}",
            parsed.end_inclusive
        )));
    }
    if body_len != parsed.len() {
        return Err(RangeError::RangeMismatch(format!(
            "response body length {body_len} does not match Content-Range span {}",
            parsed.len()
        )));
    }
    if expected_range.start == 0 && body.len() >= 2 && body[0] == 0x1f && body[1] == 0x8b {
        return Err(RangeError::CompressedResponse(
            "remote payload begins with gzip magic bytes (0x1f 0x8b); HTTP Range partial reading requires an uncompressed .rgraph file".to_string(),
        ));
    }
    Ok(parsed)
}

#[inline]
fn read_u32_le(bytes: &[u8], offset: usize) -> Option<u32> {
    let (&chunk, _) = bytes.get(offset..)?.split_first_chunk::<4>()?;
    Some(u32::from_le_bytes(chunk))
}

#[inline]
fn read_u64_le(bytes: &[u8], offset: usize) -> Option<u64> {
    let (&chunk, _) = bytes.get(offset..)?.split_first_chunk::<8>()?;
    Some(u64::from_le_bytes(chunk))
}

#[inline]
fn read_i64_le(bytes: &[u8], offset: usize) -> Option<i64> {
    let (&chunk, _) = bytes.get(offset..)?.split_first_chunk::<8>()?;
    Some(i64::from_le_bytes(chunk))
}

const fn checked_align_up(value: u64, align: u64) -> Option<u64> {
    let rem = value % align;
    if rem == 0 { Some(value) } else { value.checked_add(align - rem) }
}

/// Compute the exact byte length (`meta_end`) of an `RGRAPH01` header + dataset + section directory
/// + trailing 8-byte checksum from its first 44 bytes, validating anti-DoS caps and total file size.
///
/// # Errors
///
/// Returns [`RangeError`] if the prefix is truncated, has bad magic/version/incompatible flags,
/// exceeds `MAX_SECTION_COUNT` or `MAX_HEADER_META_BYTES`, overflows `u64`, or extends past
/// `total_file_bytes`.
pub fn required_header_bytes(prefix: &[u8], total_file_bytes: u64) -> Result<u64, RangeError> {
    if prefix.len() < HEADER_FIXED_BYTES {
        return Err(RangeError::InvalidSnapshot(format!(
            "RGRAPH01 header prefix truncated: got {} bytes, need at least {HEADER_FIXED_BYTES}",
            prefix.len()
        )));
    }
    if &prefix[0..8] != MAGIC {
        return Err(RangeError::InvalidSnapshot("invalid snapshot magic (expected RGRAPH01)".to_string()));
    }
    let format_version =
        read_u32_le(prefix, 8).ok_or_else(|| RangeError::InvalidSnapshot("truncated format version".to_string()))?;
    if format_version != FORMAT_VERSION {
        return Err(RangeError::InvalidSnapshot(format!(
            "unsupported snapshot version {format_version} (expected {FORMAT_VERSION})"
        )));
    }
    let flags =
        read_u32_le(prefix, 12).ok_or_else(|| RangeError::InvalidSnapshot("truncated header flags".to_string()))?;
    if (flags & INCOMPAT_FLAGS_MASK & !KNOWN_INCOMPAT_FLAGS) != 0 {
        return Err(RangeError::InvalidSnapshot(format!(
            "unsupported incompatible snapshot header flags {flags:#010x}"
        )));
    }
    let section_count = read_u32_le(prefix, 36)
        .ok_or_else(|| RangeError::InvalidSnapshot("truncated section count".to_string()))?
        as usize;
    if section_count > MAX_SECTION_COUNT {
        return Err(RangeError::InvalidSnapshot(format!(
            "snapshot section count {section_count} exceeds maximum {MAX_SECTION_COUNT}"
        )));
    }
    let dataset_len = u64::from(
        read_u32_le(prefix, 40).ok_or_else(|| RangeError::InvalidSnapshot("truncated dataset length".to_string()))?,
    );
    let ds_end = (HEADER_FIXED_BYTES as u64)
        .checked_add(dataset_len)
        .ok_or_else(|| RangeError::InvalidSnapshot("dataset length overflow".to_string()))?;
    let dir_start = checked_align_up(ds_end, 8)
        .ok_or_else(|| RangeError::InvalidSnapshot("header alignment overflow".to_string()))?;
    let dir_bytes = (section_count as u64)
        .checked_mul(DIR_ENTRY_BYTES as u64)
        .ok_or_else(|| RangeError::InvalidSnapshot("section directory size overflow".to_string()))?;
    let meta_end = dir_start
        .checked_add(dir_bytes)
        .and_then(|v| v.checked_add(8))
        .ok_or_else(|| RangeError::InvalidSnapshot("header directory length overflow".to_string()))?;
    if meta_end > MAX_HEADER_META_BYTES {
        return Err(RangeError::RangeLimitExceeded { requested: meta_end, limit: MAX_HEADER_META_BYTES });
    }
    if meta_end > total_file_bytes {
        return Err(RangeError::InvalidSnapshot(format!(
            "RGRAPH01 header/directory ({meta_end} bytes) exceeds total file size ({total_file_bytes} bytes)"
        )));
    }
    Ok(meta_end)
}

/// Decoded section directory entry for remote HTTP `Range` inspection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoteSectionEntry {
    pub kind: SectionKind,
    pub elem_size: u32,
    pub offset: u64,
    pub elem_len: u64,
    pub byte_len: u64,
    pub checksum: u64,
    pub flags: u64,
}

impl RemoteSectionEntry {
    /// Whether the directory entry carries `SECTION_OPTIONAL`.
    #[must_use]
    pub const fn is_optional(&self) -> bool {
        (self.flags & SECTION_OPTIONAL) != 0
    }
}

/// Verified `RGRAPH01` header and section directory decoded from an HTTP `Range` prefix.
#[derive(Debug, Clone)]
pub struct RemoteRgraphHeader {
    pub format_version: u32,
    pub header_flags: u32,
    pub provenance: Provenance,
    pub total_file_bytes: u64,
    pub meta_end: u64,
    pub sorted_csr: bool,
    pub compressed_csr: bool,
    pub checksum_algo: ChecksumAlgo,
    pub header_checksum: u64,
    pub sections: Vec<RemoteSectionEntry>,
}

/// Planned CSR adjacency slice ranges for a single node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeCsrArcPlan {
    pub node_id: NodeId,
    pub arc_start: u64,
    pub arc_end: u64,
    pub degree: u64,
    pub planned_arcs: u64,
    pub truncated: bool,
    pub adj_range: Option<ByteRange>,
    pub etype_range: Option<ByteRange>,
}

/// One decoded neighbor arc read via partial HTTP `Range` CSR slices.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeNeighbor {
    pub target: NodeId,
    pub edge_type_id: u8,
    pub edge_type: String,
    pub forward: bool,
}

/// Page of decoded neighbors returned by [`RangeClient::fetch_node_neighbors`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeNeighborsPage {
    pub node_id: NodeId,
    pub degree: u64,
    pub truncated: bool,
    pub neighbors: Vec<RangeNeighbor>,
}

/// Parse and integrity-verify an `RGRAPH01` header + section directory from a partial prefix buffer
/// (`[0..meta_end]`) given the authoritative `total_file_bytes` from `Content-Range`.
///
/// # Errors
///
/// Returns [`RangeError::InvalidSnapshot`] (or [`RangeError::RangeLimitExceeded`]) if the header,
/// UTF-8 dataset name, header+directory checksum, section bounds, or section overlap checks fail.
#[expect(clippy::too_many_lines, reason = "validates the complete RGRAPH01 wire envelope in one linear pass")]
pub fn parse_remote_header(buf: &[u8], total_file_bytes: u64) -> Result<RemoteRgraphHeader, RangeError> {
    let meta_end = required_header_bytes(buf, total_file_bytes)?;
    let meta_end_usize = usize::try_from(meta_end)
        .map_err(|_| RangeError::InvalidSnapshot("header size exceeds address space".to_string()))?;
    if buf.len() < meta_end_usize {
        return Err(RangeError::InvalidSnapshot(format!(
            "truncated RGRAPH01 header buffer: have {} bytes, need {meta_end_usize}",
            buf.len()
        )));
    }

    let format_version =
        read_u32_le(buf, 8).ok_or_else(|| RangeError::InvalidSnapshot("truncated format version".to_string()))?;
    let flags =
        read_u32_le(buf, 12).ok_or_else(|| RangeError::InvalidSnapshot("truncated header flags".to_string()))?;
    let node_count =
        read_u32_le(buf, 16).ok_or_else(|| RangeError::InvalidSnapshot("truncated node count".to_string()))?;
    let edge_count =
        read_u64_le(buf, 20).ok_or_else(|| RangeError::InvalidSnapshot("truncated edge count".to_string()))?;
    let created_at =
        read_i64_le(buf, 28).ok_or_else(|| RangeError::InvalidSnapshot("truncated created_at".to_string()))?;
    let section_count = read_u32_le(buf, 36)
        .ok_or_else(|| RangeError::InvalidSnapshot("truncated section count".to_string()))?
        as usize;
    let dataset_len = read_u32_le(buf, 40)
        .ok_or_else(|| RangeError::InvalidSnapshot("truncated dataset length".to_string()))?
        as usize;

    let ds_end = HEADER_FIXED_BYTES
        .checked_add(dataset_len)
        .ok_or_else(|| RangeError::InvalidSnapshot("dataset length overflow".to_string()))?;
    let dataset_slice = buf
        .get(HEADER_FIXED_BYTES..ds_end)
        .ok_or_else(|| RangeError::InvalidSnapshot("truncated dataset string in header".to_string()))?;
    let dataset = std::str::from_utf8(dataset_slice)
        .map_err(|_| RangeError::InvalidSnapshot("invalid UTF-8 in dataset header".to_string()))?
        .to_string();

    let dir_start_u64 = checked_align_up(ds_end as u64, 8)
        .ok_or_else(|| RangeError::InvalidSnapshot("header alignment overflow".to_string()))?;
    let dir_start = usize::try_from(dir_start_u64)
        .map_err(|_| RangeError::InvalidSnapshot("directory start exceeds address space".to_string()))?;
    let dir_end = meta_end_usize
        .checked_sub(8)
        .ok_or_else(|| RangeError::InvalidSnapshot("header checksum offset underflow".to_string()))?;

    let stored_checksum = read_u64_le(buf, dir_end)
        .ok_or_else(|| RangeError::InvalidSnapshot("truncated RGRAPH01 header/directory checksum".to_string()))?;
    let checksum_algo = ChecksumAlgo::from_header_flags(flags);
    let actual_checksum = checksum_algo.hash(&buf[..dir_end]);
    if actual_checksum != stored_checksum {
        return Err(RangeError::InvalidSnapshot(format!(
            "RGRAPH01 {} header/directory checksum mismatch: expected {stored_checksum:#018x}, got {actual_checksum:#018x}",
            checksum_algo.name()
        )));
    }

    let mut sections = Vec::with_capacity(section_count);
    let mut seen_kinds: HashSet<u32> = HashSet::with_capacity(section_count);
    let mut non_empty_ranges: Vec<(u64, u64)> = Vec::with_capacity(section_count);

    for i in 0..section_count {
        let base = dir_start + i * DIR_ENTRY_BYTES;
        let raw_kind =
            read_u32_le(buf, base).ok_or_else(|| RangeError::InvalidSnapshot("truncated section kind".to_string()))?;
        let elem_size = read_u32_le(buf, base + 4)
            .ok_or_else(|| RangeError::InvalidSnapshot("truncated section elem_size".to_string()))?;
        let offset = read_u64_le(buf, base + 8)
            .ok_or_else(|| RangeError::InvalidSnapshot("truncated section offset".to_string()))?;
        let elem_len = read_u64_le(buf, base + 16)
            .ok_or_else(|| RangeError::InvalidSnapshot("truncated section elem_len".to_string()))?;
        let checksum = read_u64_le(buf, base + 24)
            .ok_or_else(|| RangeError::InvalidSnapshot("truncated section checksum".to_string()))?;
        let section_flags = read_u64_le(buf, base + 32)
            .ok_or_else(|| RangeError::InvalidSnapshot("truncated section flags".to_string()))?;

        if !seen_kinds.insert(raw_kind) {
            return Err(RangeError::InvalidSnapshot(format!("duplicate snapshot section kind {raw_kind}")));
        }
        if elem_size == 0 && elem_len > 0 {
            return Err(RangeError::InvalidSnapshot(format!(
                "section kind {raw_kind} has zero elem_size with non-zero elem_len {elem_len}"
            )));
        }
        let byte_len = u64::from(elem_size)
            .checked_mul(elem_len)
            .ok_or_else(|| RangeError::InvalidSnapshot("section byte length overflow in directory".to_string()))?;
        let end = offset
            .checked_add(byte_len)
            .ok_or_else(|| RangeError::InvalidSnapshot("section offset overflow in directory".to_string()))?;
        if byte_len > 0 {
            if offset < meta_end {
                return Err(RangeError::InvalidSnapshot(
                    "section payload overlaps snapshot header or directory".to_string(),
                ));
            }
            if end > total_file_bytes {
                return Err(RangeError::InvalidSnapshot(format!(
                    "section kind {raw_kind} range [{offset}..{end}) extends past total file size {total_file_bytes}"
                )));
            }
            non_empty_ranges.push((offset, end));
        }
        let Some(kind) = SectionKind::from_u32(raw_kind) else {
            if (section_flags & SECTION_OPTIONAL) != 0 {
                continue;
            }
            return Err(RangeError::InvalidSnapshot(format!("unknown required snapshot section kind {raw_kind}")));
        };
        sections.push(RemoteSectionEntry {
            kind,
            elem_size,
            offset,
            elem_len,
            byte_len,
            checksum,
            flags: section_flags,
        });
    }

    non_empty_ranges.sort_unstable_by_key(|&(start, _)| start);
    for win in non_empty_ranges.windows(2) {
        if win[0].1 > win[1].0 {
            return Err(RangeError::InvalidSnapshot("overlapping non-empty snapshot sections".to_string()));
        }
    }

    Ok(RemoteRgraphHeader {
        format_version,
        header_flags: flags,
        provenance: Provenance { node_count, edge_count, created_at, dataset },
        total_file_bytes,
        meta_end,
        sorted_csr: (flags & COMPAT_FLAG_SORTED_CSR) != 0,
        compressed_csr: (flags & INCOMPAT_FLAG_COMPRESSED_CSR) != 0,
        checksum_algo,
        header_checksum: stored_checksum,
        sections,
    })
}

/// Resolve a canonical `RGRAPH01` section name (e.g. `"schema"`, `"csr.off"`, `"keys.blob"`) to
/// its [`SectionKind`].
#[must_use]
pub fn section_kind_by_name(name: &str) -> Option<SectionKind> {
    const ALL_KINDS: &[SectionKind] = &[
        SectionKind::SchemaBlob,
        SectionKind::CsrOff,
        SectionKind::CsrAdj,
        SectionKind::CsrEtype,
        SectionKind::CsrArcWeights,
        SectionKind::NodeDegree,
        SectionKind::NodeLabel,
        SectionKind::NodePenalty,
        SectionKind::KeyBlob,
        SectionKind::KeyOff,
        SectionKind::KeyHashes,
        SectionKind::KeyNodes,
        SectionKind::NameBlob,
        SectionKind::NameOff,
        SectionKind::NodeAttrDictBlob,
        SectionKind::NodeAttrDictOff,
        SectionKind::NodeAttrNodes,
        SectionKind::NodeAttrNames,
        SectionKind::NodeAttrTags,
        SectionKind::NodeAttrValues,
        SectionKind::EdgeAttrDictBlob,
        SectionKind::EdgeAttrDictOff,
        SectionKind::EdgeAttrPairs,
        SectionKind::EdgeAttrEtypes,
        SectionKind::EdgeAttrNames,
        SectionKind::EdgeAttrTags,
        SectionKind::EdgeAttrValues,
        SectionKind::MetadataJson,
        SectionKind::CsrArcTimestamps,
        SectionKind::CsrArcAmounts,
        SectionKind::NodeHotCodes,
        SectionKind::NodeHotScores,
        SectionKind::HotColManifest,
        SectionKind::HotColData,
        SectionKind::LabelIndex,
        SectionKind::CsrCompOff,
        SectionKind::CsrCompData,
        SectionKind::KeyRadixIndex,
        SectionKind::GraphStats,
    ];
    let trimmed = name.trim();
    ALL_KINDS.iter().copied().find(|k| k.name() == trimmed)
}

impl RemoteRgraphHeader {
    /// Look up a directory entry by [`SectionKind`].
    #[must_use]
    pub fn section(&self, kind: SectionKind) -> Option<RemoteSectionEntry> {
        self.sections.iter().copied().find(|e| e.kind == kind)
    }

    /// Look up a directory entry by canonical section name (e.g. `"schema"`, `"csr.off"`).
    #[must_use]
    pub fn section_by_name(&self, name: &str) -> Option<RemoteSectionEntry> {
        let kind = section_kind_by_name(name)?;
        self.section(kind)
    }

    /// Compute the HTTP [`ByteRange`] for an entire section, returning `Ok(None)` when the section
    /// is empty (`byte_len == 0`).
    ///
    /// # Errors
    ///
    /// Returns [`RangeError::NotAvailable`] if the section is absent,
    /// [`RangeError::RangeLimitExceeded`] if it exceeds `max_range_bytes`, or
    /// [`RangeError::InvalidSnapshot`] if its bounds exceed `total_file_bytes`.
    pub fn section_range(&self, kind: SectionKind, max_range_bytes: u64) -> Result<Option<ByteRange>, RangeError> {
        let entry = self
            .section(kind)
            .ok_or_else(|| RangeError::NotAvailable(format!("section '{}' is not present in snapshot", kind.name())))?;
        if entry.byte_len == 0 {
            return Ok(None);
        }
        let range = ByteRange::from_offset_len(entry.offset, entry.byte_len, max_range_bytes)?;
        if range.end_inclusive >= self.total_file_bytes {
            return Err(RangeError::InvalidSnapshot(format!(
                "section '{}' range [{}, {}] exceeds file size {}",
                kind.name(),
                range.start,
                range.end_inclusive,
                self.total_file_bytes
            )));
        }
        Ok(Some(range))
    }

    /// Compute the HTTP [`ByteRange`] for a sub-slice `[elem_start .. elem_start + elem_count)` of
    /// elements inside `kind` using checked 64-bit arithmetic.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if the section is absent, `elem_count == 0`, the slice is out of
    /// bounds or overflows `u64`, or its byte size exceeds `max_range_bytes`.
    pub fn section_slice_range(
        &self,
        kind: SectionKind,
        elem_start: u64,
        elem_count: u64,
        max_range_bytes: u64,
    ) -> Result<ByteRange, RangeError> {
        let entry = self
            .section(kind)
            .ok_or_else(|| RangeError::NotAvailable(format!("section '{}' is not present in snapshot", kind.name())))?;
        if elem_count == 0 {
            return Err(RangeError::InvalidRange("section slice elem_count must be > 0".to_string()));
        }
        if entry.elem_size == 0 {
            return Err(RangeError::InvalidSnapshot(format!("section '{}' has zero element size", kind.name())));
        }
        let elem_end = elem_start
            .checked_add(elem_count)
            .ok_or_else(|| RangeError::InvalidRange("section slice element end overflow".to_string()))?;
        if elem_end > entry.elem_len {
            return Err(RangeError::InvalidRange(format!(
                "section '{}' slice [{elem_start}..{elem_end}) exceeds element count {}",
                kind.name(),
                entry.elem_len
            )));
        }
        let byte_offset = elem_start
            .checked_mul(u64::from(entry.elem_size))
            .ok_or_else(|| RangeError::InvalidRange("section slice byte offset overflow".to_string()))?;
        let byte_len = elem_count
            .checked_mul(u64::from(entry.elem_size))
            .ok_or_else(|| RangeError::InvalidRange("section slice byte length overflow".to_string()))?;
        let abs_start = entry
            .offset
            .checked_add(byte_offset)
            .ok_or_else(|| RangeError::InvalidRange("section slice file offset overflow".to_string()))?;
        let range = ByteRange::from_offset_len(abs_start, byte_len, max_range_bytes)?;
        if range.end_inclusive >= self.total_file_bytes {
            return Err(RangeError::InvalidSnapshot(format!(
                "section '{}' slice [{}, {}] exceeds file size {}",
                kind.name(),
                range.start,
                range.end_inclusive,
                self.total_file_bytes
            )));
        }
        Ok(range)
    }

    /// Verify a fetched complete section buffer against the directory byte length and checksum.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError::InvalidSnapshot`] on length or checksum mismatch.
    pub fn verify_section_bytes(&self, kind: SectionKind, bytes: &[u8]) -> Result<(), RangeError> {
        let entry = self
            .section(kind)
            .ok_or_else(|| RangeError::NotAvailable(format!("section '{}' is not present in snapshot", kind.name())))?;
        let actual_len = bytes.len() as u64;
        if actual_len != entry.byte_len {
            return Err(RangeError::InvalidSnapshot(format!(
                "section '{}' length mismatch: expected {} bytes, got {actual_len}",
                kind.name(),
                entry.byte_len
            )));
        }
        let actual_checksum = self.checksum_algo.hash(bytes);
        if actual_checksum != entry.checksum {
            return Err(RangeError::InvalidSnapshot(format!(
                "{} checksum mismatch in section '{}': expected {:#018x}, got {actual_checksum:#018x}",
                self.checksum_algo.name(),
                kind.name(),
                entry.checksum
            )));
        }
        Ok(())
    }

    /// Compute the 2-element `csr.off` HTTP [`ByteRange`] (`8` or `16` bytes) for `node_id`.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if `compressed_csr` is enabled, `node_id >= node_count`, or `csr.off`
    /// is missing/malformed.
    pub fn node_csr_offset_range(&self, node_id: NodeId, max_range_bytes: u64) -> Result<ByteRange, RangeError> {
        if self.compressed_csr {
            return Err(RangeError::NotAvailable(
                "flat CSR neighbor slicing is unavailable for StreamVByte-compressed CSR snapshots".to_string(),
            ));
        }
        if node_id >= self.provenance.node_count {
            return Err(RangeError::InvalidRange(format!(
                "node_id {node_id} out of bounds for node_count {}",
                self.provenance.node_count
            )));
        }
        let off_entry = self
            .section(SectionKind::CsrOff)
            .ok_or_else(|| RangeError::NotAvailable("section 'csr.off' is not present in snapshot".to_string()))?;
        if off_entry.elem_size != 4 && off_entry.elem_size != 8 {
            return Err(RangeError::InvalidSnapshot(format!(
                "unsupported csr.off element size {} (expected 4 or 8)",
                off_entry.elem_size
            )));
        }
        self.section_slice_range(SectionKind::CsrOff, u64::from(node_id), 2, max_range_bytes)
    }

    /// Decode a 2-element `csr.off` slice for `node_id` and compute bounded HTTP [`ByteRange`]s for
    /// its `csr.adj` and `csr.etype` adjacency slices.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if `off_bytes` length is wrong, offsets are non-monotonic or exceed
    /// `csr.adj`/`csr.etype`, or range bounds overflow.
    pub fn decode_node_csr_arc_range(
        &self,
        node_id: NodeId,
        off_bytes: &[u8],
        max_arcs: Option<u32>,
        max_range_bytes: u64,
    ) -> Result<NodeCsrArcPlan, RangeError> {
        let cap = validate_max_range_bytes(max_range_bytes)?;
        if self.compressed_csr {
            return Err(RangeError::NotAvailable(
                "flat CSR neighbor slicing is unavailable for StreamVByte-compressed CSR snapshots".to_string(),
            ));
        }
        if node_id >= self.provenance.node_count {
            return Err(RangeError::InvalidRange(format!(
                "node_id {node_id} out of bounds for node_count {}",
                self.provenance.node_count
            )));
        }
        let off_entry = self
            .section(SectionKind::CsrOff)
            .ok_or_else(|| RangeError::NotAvailable("section 'csr.off' is not present in snapshot".to_string()))?;
        let adj_entry = self
            .section(SectionKind::CsrAdj)
            .ok_or_else(|| RangeError::NotAvailable("section 'csr.adj' is not present in snapshot".to_string()))?;
        let etype_entry = self
            .section(SectionKind::CsrEtype)
            .ok_or_else(|| RangeError::NotAvailable("section 'csr.etype' is not present in snapshot".to_string()))?;
        if adj_entry.elem_size != 4 || etype_entry.elem_size != 1 {
            return Err(RangeError::InvalidSnapshot(
                "invalid csr.adj or csr.etype element size (expected 4 and 1)".to_string(),
            ));
        }

        let (arc_start, arc_end) = match off_entry.elem_size {
            4 => {
                if off_bytes.len() != 8 {
                    return Err(RangeError::InvalidSnapshot(format!(
                        "expected 8 bytes for u32 csr.off pair, got {}",
                        off_bytes.len()
                    )));
                }
                let s = read_u32_le(off_bytes, 0)
                    .ok_or_else(|| RangeError::InvalidSnapshot("truncated u32 csr.off start".to_string()))?;
                let e = read_u32_le(off_bytes, 4)
                    .ok_or_else(|| RangeError::InvalidSnapshot("truncated u32 csr.off end".to_string()))?;
                (u64::from(s), u64::from(e))
            }
            8 => {
                if off_bytes.len() != 16 {
                    return Err(RangeError::InvalidSnapshot(format!(
                        "expected 16 bytes for u64 csr.off pair, got {}",
                        off_bytes.len()
                    )));
                }
                let s = read_u64_le(off_bytes, 0)
                    .ok_or_else(|| RangeError::InvalidSnapshot("truncated u64 csr.off start".to_string()))?;
                let e = read_u64_le(off_bytes, 8)
                    .ok_or_else(|| RangeError::InvalidSnapshot("truncated u64 csr.off end".to_string()))?;
                (s, e)
            }
            other => {
                return Err(RangeError::InvalidSnapshot(format!("unsupported csr.off element size {other}")));
            }
        };

        if arc_start > arc_end {
            return Err(RangeError::InvalidSnapshot(format!(
                "non-monotonic csr.off bounds for node {node_id}: start {arc_start} > end {arc_end}"
            )));
        }
        if arc_end > adj_entry.elem_len || arc_end > etype_entry.elem_len {
            return Err(RangeError::InvalidSnapshot(format!(
                "csr.off end {arc_end} exceeds csr.adj ({}) or csr.etype ({}) length",
                adj_entry.elem_len, etype_entry.elem_len
            )));
        }

        let degree = arc_end - arc_start;
        let max_arcs_by_bytes = cap / 4;
        let arc_cap = max_arcs.map_or(max_arcs_by_bytes, |limit| u64::from(limit).min(max_arcs_by_bytes));
        let planned_arcs = degree.min(arc_cap);
        let truncated = planned_arcs < degree;

        let (adj_range, etype_range) = if planned_arcs == 0 {
            (None, None)
        } else {
            let ar = self.section_slice_range(SectionKind::CsrAdj, arc_start, planned_arcs, cap)?;
            let er = self.section_slice_range(SectionKind::CsrEtype, arc_start, planned_arcs, cap)?;
            (Some(ar), Some(er))
        };

        Ok(NodeCsrArcPlan { node_id, arc_start, arc_end, degree, planned_arcs, truncated, adj_range, etype_range })
    }

    /// Decode fetched `csr.adj` and `csr.etype` slices into validated [`RangeNeighbor`] records.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError::InvalidSnapshot`] if slice sizes disagree with `expected_arcs` or any
    /// decoded target node id exceeds `node_count`.
    pub fn decode_neighbors(
        &self,
        schema: Option<&Schema>,
        adj_bytes: &[u8],
        etype_bytes: &[u8],
        expected_arcs: u64,
    ) -> Result<Vec<RangeNeighbor>, RangeError> {
        let count = usize::try_from(expected_arcs)
            .map_err(|_| RangeError::InvalidRange("arc count exceeds address space".to_string()))?;
        let expected_adj_len =
            count.checked_mul(4).ok_or_else(|| RangeError::InvalidRange("csr.adj byte size overflow".to_string()))?;
        if adj_bytes.len() != expected_adj_len {
            return Err(RangeError::InvalidSnapshot(format!(
                "csr.adj slice length mismatch: expected {expected_adj_len} bytes, got {}",
                adj_bytes.len()
            )));
        }
        if etype_bytes.len() != count {
            return Err(RangeError::InvalidSnapshot(format!(
                "csr.etype slice length mismatch: expected {count} bytes, got {}",
                etype_bytes.len()
            )));
        }

        let mut out = Vec::with_capacity(count);
        for (i, &raw_code) in etype_bytes.iter().enumerate() {
            let target = read_u32_le(adj_bytes, i * 4)
                .ok_or_else(|| RangeError::InvalidSnapshot("truncated csr.adj entry".to_string()))?;
            if target >= self.provenance.node_count {
                return Err(RangeError::InvalidSnapshot(format!(
                    "csr.adj target {target} exceeds node_count {}",
                    self.provenance.node_count
                )));
            }
            let edge_type_id = raw_code & TYPE_MASK;
            let forward = (raw_code & FORWARD) != 0;
            let edge_type =
                schema.map_or_else(|| format!("type_{edge_type_id}"), |s| s.edge_type_name(edge_type_id).to_string());
            out.push(RangeNeighbor { target, edge_type_id, edge_type, forward });
        }
        Ok(out)
    }

    /// Compute the 2-element `u64` offset-table [`ByteRange`] (`16` bytes) for `node_id` in
    /// `keys.off` or `names.off`.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if `node_id >= node_count` or the offset section is absent/invalid.
    pub fn node_string_offset_range(
        &self,
        off_kind: SectionKind,
        node_id: NodeId,
        max_range_bytes: u64,
    ) -> Result<ByteRange, RangeError> {
        if node_id >= self.provenance.node_count {
            return Err(RangeError::InvalidRange(format!(
                "node_id {node_id} out of bounds for node_count {}",
                self.provenance.node_count
            )));
        }
        let entry = self.section(off_kind).ok_or_else(|| {
            RangeError::NotAvailable(format!("section '{}' is not present in snapshot", off_kind.name()))
        })?;
        if entry.elem_size != 8 {
            return Err(RangeError::InvalidSnapshot(format!(
                "section '{}' has invalid elem_size {} (expected 8)",
                off_kind.name(),
                entry.elem_size
            )));
        }
        self.section_slice_range(off_kind, u64::from(node_id), 2, max_range_bytes)
    }

    /// Decode a 16-byte `[start, end]` `u64` offset pair for `keys.blob` or `names.blob` into the
    /// exact string payload [`ByteRange`] (`Ok(None)` when the string is empty).
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if offsets are truncated, non-monotonic, out of bounds, or exceed
    /// `max_range_bytes`.
    pub fn decode_string_slice_range(
        &self,
        blob_kind: SectionKind,
        off_bytes: &[u8],
        max_range_bytes: u64,
    ) -> Result<Option<ByteRange>, RangeError> {
        let blob_entry = self.section(blob_kind).ok_or_else(|| {
            RangeError::NotAvailable(format!("section '{}' is not present in snapshot", blob_kind.name()))
        })?;
        if blob_entry.elem_size != 1 {
            return Err(RangeError::InvalidSnapshot(format!(
                "section '{}' has invalid elem_size {} (expected 1)",
                blob_kind.name(),
                blob_entry.elem_size
            )));
        }
        if off_bytes.len() != 16 {
            return Err(RangeError::InvalidSnapshot(format!(
                "expected 16 bytes for string offset pair, got {}",
                off_bytes.len()
            )));
        }
        let s = read_u64_le(off_bytes, 0)
            .ok_or_else(|| RangeError::InvalidSnapshot("truncated string start offset".to_string()))?;
        let e = read_u64_le(off_bytes, 8)
            .ok_or_else(|| RangeError::InvalidSnapshot("truncated string end offset".to_string()))?;
        if s > e {
            return Err(RangeError::InvalidSnapshot(format!("non-monotonic string offsets: start {s} > end {e}")));
        }
        if e > blob_entry.byte_len {
            return Err(RangeError::InvalidSnapshot(format!(
                "string slice [{s}..{e}) exceeds '{}' byte length {}",
                blob_kind.name(),
                blob_entry.byte_len
            )));
        }
        let len = e - s;
        if len == 0 {
            return Ok(None);
        }
        self.section_slice_range(blob_kind, s, len, max_range_bytes).map(Some)
    }

    /// Serialize the verified remote header (plus optional decoded [`Schema`]) as JSON.
    #[must_use]
    pub fn to_json(&self, schema: Option<&Schema>) -> String {
        let mut out = String::new();
        out.push_str("{\"formatVersion\":");
        let _ = write!(out, "{}", self.format_version);
        out.push_str(",\"dataset\":");
        push_json_str(&mut out, &self.provenance.dataset);
        let _ = write!(
            out,
            ",\"nodeCount\":{},\"edgeCount\":{},\"createdAt\":{},\"fileBytes\":{},\"metaEnd\":{},\"sortedCsr\":{},\"compressedCsr\":{},\"checksumAlgo\":",
            self.provenance.node_count,
            self.provenance.edge_count,
            self.provenance.created_at,
            self.total_file_bytes,
            self.meta_end,
            self.sorted_csr,
            self.compressed_csr,
        );
        push_json_str(&mut out, self.checksum_algo.name());
        let _ = write!(out, ",\"headerChecksum\":\"{:#018x}\",\"sections\":[", self.header_checksum);
        for (i, sec) in self.sections.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let _ = write!(out, "{{\"kind\":{},\"name\":", sec.kind as u32);
            push_json_str(&mut out, sec.kind.name());
            let _ = write!(
                out,
                ",\"elemSize\":{},\"offset\":{},\"elemLen\":{},\"byteLen\":{},\"checksum\":\"{:#018x}\",\"optional\":{}}}",
                sec.elem_size,
                sec.offset,
                sec.elem_len,
                sec.byte_len,
                sec.checksum,
                sec.is_optional()
            );
        }
        out.push(']');
        if let Some(s) = schema {
            out.push_str(",\"schema\":");
            out.push_str(&schema_to_json(s));
        }
        out.push('}');
        out
    }
}

/// Next step returned by [`RangeReaderState::ingest_header_probe`] and
/// [`RangeReaderState::ingest_header_continuation`].
#[derive(Debug, Clone)]
pub enum HeaderProbeOutcome {
    /// Additional header/directory bytes are required; fetch this exact [`ByteRange`] and call
    /// [`RangeReaderState::ingest_header_continuation`].
    NeedMore(ByteRange),
    /// Header and section directory are complete and integrity-verified.
    Ready,
}

/// Incremental Sans-I/O state machine driving browser `fetch()` HTTP `Range` inspection over a
/// remote uncompressed `RGRAPH01` file.
#[derive(Debug)]
pub struct RangeReaderState {
    max_range_bytes: u64,
    total_file_bytes: Option<u64>,
    header_buf: Vec<u8>,
    expected_meta_end: Option<u64>,
    next_header_range: Option<ByteRange>,
    continuation_steps: usize,
    header: Option<RemoteRgraphHeader>,
    schema: Option<Schema>,
}

impl RangeReaderState {
    /// Create a new partial reader capped at `max_range_bytes` (`HEADER_FIXED_BYTES..=HARD_MAX_RANGE_BYTES`).
    ///
    /// # Errors
    ///
    /// Returns [`RangeError::InvalidConfig`] if `max_range_bytes` is below `HEADER_FIXED_BYTES`
    /// or above [`HARD_MAX_RANGE_BYTES`].
    pub fn new(max_range_bytes: u64) -> Result<Self, RangeError> {
        let cap = validate_max_range_bytes(max_range_bytes)?;
        if cap < HEADER_FIXED_BYTES as u64 {
            return Err(RangeError::InvalidConfig(format!(
                "max_range_bytes must be at least {HEADER_FIXED_BYTES} bytes to read RGRAPH01 header prefix"
            )));
        }
        Ok(Self {
            max_range_bytes: cap,
            total_file_bytes: None,
            header_buf: Vec::new(),
            expected_meta_end: None,
            next_header_range: None,
            continuation_steps: 0,
            header: None,
            schema: None,
        })
    }

    /// Configured per-request byte limit.
    #[must_use]
    pub const fn max_range_bytes(&self) -> u64 {
        self.max_range_bytes
    }

    /// Whether the remote header and section directory have been verified.
    #[must_use]
    pub const fn is_ready(&self) -> bool {
        self.header.is_some()
    }

    /// Verified total remote file size in bytes (available once the initial probe succeeds).
    #[must_use]
    pub const fn total_file_bytes(&self) -> Option<u64> {
        self.total_file_bytes
    }

    /// Borrow the verified [`RemoteRgraphHeader`], if ready.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError::InvalidConfig`] if the header has not been ingested yet.
    pub fn header(&self) -> Result<&RemoteRgraphHeader, RangeError> {
        self.header
            .as_ref()
            .ok_or_else(|| RangeError::InvalidConfig("remote RGRAPH01 header has not been loaded yet".to_string()))
    }

    /// Borrow the verified decoded [`Schema`], if loaded.
    #[must_use]
    pub const fn schema(&self) -> Option<&Schema> {
        self.schema.as_ref()
    }

    /// Compute the initial offset-0 header probe [`ByteRange`].
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if range construction fails.
    pub fn initial_header_probe_range(&self) -> Result<ByteRange, RangeError> {
        let probe_len = INITIAL_HEADER_PROBE_BYTES.min(self.max_range_bytes);
        ByteRange::from_offset_len(0, probe_len, self.max_range_bytes)
    }

    /// Validate and ingest the initial offset-0 HTTP `206` probe response.
    ///
    /// Performs all validation and parsing before mutating internal state so a failed re-probe
    /// never leaves behind a hybrid of old and new session fields.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if the HTTP response fails validation, carries gzip data, or has a
    /// malformed/tampered `RGRAPH01` header.
    pub fn ingest_header_probe(
        &mut self,
        status: u16,
        content_range: Option<&str>,
        content_encoding: Option<&str>,
        body: &[u8],
    ) -> Result<HeaderProbeOutcome, RangeError> {
        let probe_range = self.initial_header_probe_range()?;
        let cr = validate_range_response(
            status,
            content_range,
            content_encoding,
            probe_range,
            None,
            body,
            self.max_range_bytes,
            true,
        )?;
        let meta_end = required_header_bytes(body, cr.total_size)?;

        if (body.len() as u64) >= meta_end {
            let parsed = parse_remote_header(body, cr.total_size)?;
            self.reset_pending_header();
            self.total_file_bytes = Some(cr.total_size);
            self.header = Some(parsed);
            self.schema = None;
            return Ok(HeaderProbeOutcome::Ready);
        }

        let meta_end_usize = usize::try_from(meta_end)
            .map_err(|_| RangeError::InvalidSnapshot("header size exceeds address space".to_string()))?;
        let next = Self::plan_next_header_chunk_for(body.len() as u64, meta_end, self.max_range_bytes)?;
        let mut next_buf = Vec::with_capacity(meta_end_usize);
        next_buf.extend_from_slice(body);

        self.total_file_bytes = Some(cr.total_size);
        self.header_buf = next_buf;
        self.expected_meta_end = Some(meta_end);
        self.next_header_range = Some(next);
        self.continuation_steps = 0;
        self.header = None;
        self.schema = None;
        Ok(HeaderProbeOutcome::NeedMore(next))
    }

    /// Validate and ingest a follow-up HTTP `206` header continuation chunk when the header+directory
    /// was larger than the initial probe.
    ///
    /// Strictly bounds `header_buf.len() <= meta_end <= MAX_HEADER_META_BYTES` before appending
    /// and clears all pending header state if final checksum/header parsing fails so repeated calls
    /// can never grow `header_buf` unboundedly.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if no continuation is pending, too many steps elapsed, the HTTP `206`
    /// response or `total_size` is invalid, or header checksum verification fails.
    pub fn ingest_header_continuation(
        &mut self,
        status: u16,
        content_range: Option<&str>,
        content_encoding: Option<&str>,
        body: &[u8],
    ) -> Result<HeaderProbeOutcome, RangeError> {
        let expected_range = self.next_header_range.ok_or_else(|| {
            RangeError::InvalidConfig("no header continuation range is currently pending".to_string())
        })?;
        let total = self.total_file_bytes.ok_or_else(|| {
            RangeError::InvalidConfig("initial header probe must run before continuation".to_string())
        })?;
        let meta_end = self
            .expected_meta_end
            .ok_or_else(|| RangeError::InvalidConfig("missing expected header metadata boundary".to_string()))?;

        let next_step = self.continuation_steps.saturating_add(1);
        if next_step > MAX_HEADER_CONTINUATION_STEPS {
            self.reset_pending_header();
            if self.header.is_none() {
                self.total_file_bytes = None;
            }
            return Err(RangeError::RangeLimitExceeded {
                requested: next_step as u64,
                limit: MAX_HEADER_CONTINUATION_STEPS as u64,
            });
        }

        let _cr = validate_range_response(
            status,
            content_range,
            content_encoding,
            expected_range,
            Some(total),
            body,
            self.max_range_bytes,
            false,
        )?;

        let new_len = (self.header_buf.len() as u64)
            .checked_add(body.len() as u64)
            .ok_or(RangeError::RangeLimitExceeded { requested: u64::MAX, limit: meta_end })?;
        let hard_cap = meta_end.min(MAX_HEADER_META_BYTES);
        if new_len > hard_cap {
            self.reset_pending_header();
            if self.header.is_none() {
                self.total_file_bytes = None;
            }
            return Err(RangeError::RangeLimitExceeded { requested: new_len, limit: hard_cap });
        }

        self.continuation_steps = next_step;
        self.header_buf.extend_from_slice(body);

        if (self.header_buf.len() as u64) >= meta_end {
            let parse_result = parse_remote_header(&self.header_buf, total);
            self.reset_pending_header();
            match parse_result {
                Ok(parsed) => {
                    self.header = Some(parsed);
                    return Ok(HeaderProbeOutcome::Ready);
                }
                Err(err) => {
                    if self.header.is_none() {
                        self.total_file_bytes = None;
                    }
                    return Err(err);
                }
            }
        }

        let next = Self::plan_next_header_chunk_for(self.header_buf.len() as u64, meta_end, self.max_range_bytes)?;
        self.next_header_range = Some(next);
        Ok(HeaderProbeOutcome::NeedMore(next))
    }

    fn reset_pending_header(&mut self) {
        self.header_buf.clear();
        self.header_buf.shrink_to_fit();
        self.expected_meta_end = None;
        self.next_header_range = None;
        self.continuation_steps = 0;
    }

    fn plan_next_header_chunk_for(have: u64, meta_end: u64, max_range_bytes: u64) -> Result<ByteRange, RangeError> {
        let remaining = meta_end
            .checked_sub(have)
            .filter(|&r| r > 0)
            .ok_or_else(|| RangeError::InvalidSnapshot("header continuation length underflow".to_string()))?;
        let chunk_len = remaining.min(max_range_bytes);
        ByteRange::from_offset_len(have, chunk_len, max_range_bytes)
    }

    /// Validate a complete section HTTP `206` response against its directory range and (optionally)
    /// checksum.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if the header is not loaded, the section is empty/absent, or HTTP
    /// range / checksum validation fails.
    pub fn validate_section_response(
        &self,
        kind: SectionKind,
        status: u16,
        content_range: Option<&str>,
        content_encoding: Option<&str>,
        body: &[u8],
        verify_checksum: bool,
    ) -> Result<(), RangeError> {
        let hdr = self.header()?;
        let expected_range = hdr
            .section_range(kind, self.max_range_bytes)?
            .ok_or_else(|| RangeError::NotAvailable(format!("section '{}' is empty", kind.name())))?;
        let _ = validate_range_response(
            status,
            content_range,
            content_encoding,
            expected_range,
            Some(hdr.total_file_bytes),
            body,
            self.max_range_bytes,
            false,
        )?;
        if verify_checksum {
            hdr.verify_section_bytes(kind, body)?;
        }
        Ok(())
    }

    /// Validate a sub-section slice HTTP `206` response against `[elem_start..elem_start + elem_count)`.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if the header is not loaded, slice bounds are invalid, or HTTP `206`
    /// validation fails.
    #[expect(clippy::too_many_arguments, reason = "mirrors flat HTTP response metadata for JS/WASM callers")]
    pub fn validate_section_slice_response(
        &self,
        kind: SectionKind,
        elem_start: u64,
        elem_count: u64,
        status: u16,
        content_range: Option<&str>,
        content_encoding: Option<&str>,
        body: &[u8],
    ) -> Result<(), RangeError> {
        let hdr = self.header()?;
        let expected_range = hdr.section_slice_range(kind, elem_start, elem_count, self.max_range_bytes)?;
        let _ = validate_range_response(
            status,
            content_range,
            content_encoding,
            expected_range,
            Some(hdr.total_file_bytes),
            body,
            self.max_range_bytes,
            false,
        )?;
        Ok(())
    }

    /// Validate, checksum-verify, decode, and cache the `SchemaBlob` section from its HTTP `206`
    /// response, returning the schema JSON string.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if validation, checksum verification, or schema decoding fails.
    pub fn ingest_schema_response(
        &mut self,
        status: u16,
        content_range: Option<&str>,
        content_encoding: Option<&str>,
        body: &[u8],
    ) -> Result<String, RangeError> {
        self.validate_section_response(SectionKind::SchemaBlob, status, content_range, content_encoding, body, true)?;
        let schema = Schema::from_bytes(body)
            .map_err(|e| RangeError::InvalidSnapshot(format!("invalid RGRAPH01 schema section: {e}")))?;
        let json = schema_to_json(&schema);
        self.schema = Some(schema);
        Ok(json)
    }

    /// Serialize the current verified header (and cached schema, if loaded) as JSON.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if the header has not been loaded yet.
    pub fn header_json(&self) -> Result<String, RangeError> {
        Ok(self.header()?.to_json(self.schema.as_ref()))
    }
}

/// High-level streaming HTTP `Range` client over any [`ByteRangeTransport`] implementation.
#[derive(Debug)]
pub struct RangeClient<T: ByteRangeTransport> {
    transport: T,
    state: RangeReaderState,
}

impl<T: ByteRangeTransport> RangeClient<T> {
    /// Open a remote uncompressed `RGRAPH01` snapshot by probing and verifying only its header and
    /// section directory via bounded HTTP `Range` requests.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if configuration, transport, HTTP `206` validation, or header
    /// integrity checksum verification fails.
    pub fn open(transport: T, max_range_bytes: u64) -> Result<Self, RangeError> {
        let mut state = RangeReaderState::new(max_range_bytes)?;
        let probe_range = state.initial_header_probe_range()?;
        let resp = transport.fetch_range(probe_range)?;
        let mut outcome = state.ingest_header_probe(
            resp.status,
            resp.content_range.as_deref(),
            resp.content_encoding.as_deref(),
            &resp.body,
        )?;
        while let HeaderProbeOutcome::NeedMore(next_range) = outcome {
            let cont = transport.fetch_range(next_range)?;
            outcome = state.ingest_header_continuation(
                cont.status,
                cont.content_range.as_deref(),
                cont.content_encoding.as_deref(),
                &cont.body,
            )?;
        }
        Ok(Self { transport, state })
    }

    /// Borrow the verified remote header and section directory.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if the header is unavailable (unreachable after [`Self::open`]).
    pub fn header(&self) -> Result<&RemoteRgraphHeader, RangeError> {
        self.state.header()
    }

    /// Borrow the underlying transport (useful for inspecting request counts in diagnostics/tests).
    #[must_use]
    pub const fn transport(&self) -> &T {
        &self.transport
    }

    /// Fetch, verify (HTTP `206` + `Content-Range` + section checksum), decode, and cache the
    /// remote snapshot's embedded [`Schema`].
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if fetching, range/checksum validation, or decoding fails.
    pub fn fetch_schema(&mut self) -> Result<&Schema, RangeError> {
        let range = self
            .state
            .header()?
            .section_range(SectionKind::SchemaBlob, self.state.max_range_bytes())?
            .ok_or_else(|| RangeError::InvalidSnapshot("schema section is empty".to_string()))?;
        let resp = self.transport.fetch_range(range)?;
        let _ = self.state.ingest_schema_response(
            resp.status,
            resp.content_range.as_deref(),
            resp.content_encoding.as_deref(),
            &resp.body,
        )?;
        self.state.schema().ok_or_else(|| RangeError::InvalidSnapshot("schema missing after ingest".to_string()))
    }

    /// Fetch a complete section by [`SectionKind`] (returning an empty `Vec` if the section has
    /// zero length), validating HTTP `206` bounds and optionally verifying its section checksum.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if the section is absent, exceeds `max_range_bytes`, or fails
    /// HTTP/checksum validation.
    pub fn fetch_section(&self, kind: SectionKind, verify_checksum: bool) -> Result<Vec<u8>, RangeError> {
        let Some(range) = self.state.header()?.section_range(kind, self.state.max_range_bytes())? else {
            return Ok(Vec::new());
        };
        let resp = self.transport.fetch_range(range)?;
        self.state.validate_section_response(
            kind,
            resp.status,
            resp.content_range.as_deref(),
            resp.content_encoding.as_deref(),
            &resp.body,
            verify_checksum,
        )?;
        Ok(resp.body)
    }

    /// Fetch an element slice `[elem_start..elem_start + elem_count)` from `kind`, validating HTTP
    /// `206` bounds, `total_size` consistency, and `max_range_bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if bounds are invalid, the slice exceeds `max_range_bytes`, or the
    /// HTTP `206` response fails validation.
    pub fn fetch_section_slice(
        &self,
        kind: SectionKind,
        elem_start: u64,
        elem_count: u64,
    ) -> Result<Vec<u8>, RangeError> {
        let range =
            self.state.header()?.section_slice_range(kind, elem_start, elem_count, self.state.max_range_bytes())?;
        let resp = self.transport.fetch_range(range)?;
        self.state.validate_section_slice_response(
            kind,
            elem_start,
            elem_count,
            resp.status,
            resp.content_range.as_deref(),
            resp.content_encoding.as_deref(),
            &resp.body,
        )?;
        Ok(resp.body)
    }

    /// Fetch a single node's key string via two tiny HTTP `Range` requests (`keys.off` + `keys.blob`).
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if `node_id` is out of range, key sections are missing, or UTF-8
    /// decoding fails.
    pub fn fetch_node_key(&self, node_id: NodeId) -> Result<String, RangeError> {
        let hdr = self.state.header()?;
        let off_range = hdr.node_string_offset_range(SectionKind::KeyOff, node_id, self.state.max_range_bytes())?;
        let off_resp = self.transport.fetch_range(off_range)?;
        self.state.validate_section_slice_response(
            SectionKind::KeyOff,
            u64::from(node_id),
            2,
            off_resp.status,
            off_resp.content_range.as_deref(),
            off_resp.content_encoding.as_deref(),
            &off_resp.body,
        )?;
        let Some(blob_range) =
            hdr.decode_string_slice_range(SectionKind::KeyBlob, &off_resp.body, self.state.max_range_bytes())?
        else {
            return Ok(String::new());
        };
        let blob_resp = self.transport.fetch_range(blob_range)?;
        let _ = validate_range_response(
            blob_resp.status,
            blob_resp.content_range.as_deref(),
            blob_resp.content_encoding.as_deref(),
            blob_range,
            Some(hdr.total_file_bytes),
            &blob_resp.body,
            self.state.max_range_bytes(),
            false,
        )?;
        String::from_utf8(blob_resp.body)
            .map_err(|_| RangeError::InvalidSnapshot("invalid UTF-8 in keys.blob slice".to_string()))
    }

    /// Fetch a single node's display name (if the snapshot stores `names.off`/`names.blob`).
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if `node_id` is out of range, ranges fail validation, or UTF-8
    /// decoding fails.
    pub fn fetch_node_name(&self, node_id: NodeId) -> Result<Option<String>, RangeError> {
        let hdr = self.state.header()?;
        let Some(off_entry) = hdr.section(SectionKind::NameOff) else {
            return Ok(None);
        };
        if off_entry.elem_len == 0 {
            return Ok(None);
        }
        let off_range = hdr.node_string_offset_range(SectionKind::NameOff, node_id, self.state.max_range_bytes())?;
        let off_resp = self.transport.fetch_range(off_range)?;
        self.state.validate_section_slice_response(
            SectionKind::NameOff,
            u64::from(node_id),
            2,
            off_resp.status,
            off_resp.content_range.as_deref(),
            off_resp.content_encoding.as_deref(),
            &off_resp.body,
        )?;
        let Some(blob_range) =
            hdr.decode_string_slice_range(SectionKind::NameBlob, &off_resp.body, self.state.max_range_bytes())?
        else {
            return Ok(Some(String::new()));
        };
        let blob_resp = self.transport.fetch_range(blob_range)?;
        let _ = validate_range_response(
            blob_resp.status,
            blob_resp.content_range.as_deref(),
            blob_resp.content_encoding.as_deref(),
            blob_range,
            Some(hdr.total_file_bytes),
            &blob_resp.body,
            self.state.max_range_bytes(),
            false,
        )?;
        let name = String::from_utf8(blob_resp.body)
            .map_err(|_| RangeError::InvalidSnapshot("invalid UTF-8 in names.blob slice".to_string()))?;
        Ok(Some(name))
    }

    /// Fetch a bounded page of CSR neighbor arcs for `node_id` via 1–3 tiny HTTP `Range` requests
    /// (`csr.off`, plus `csr.adj` and `csr.etype` when `planned_arcs > 0`).
    ///
    /// # Errors
    ///
    /// Returns [`RangeError`] if the snapshot uses compressed CSR, `node_id` is out of bounds, or
    /// any HTTP `206` response fails validation.
    pub fn fetch_node_neighbors(
        &self,
        node_id: NodeId,
        max_arcs: Option<u32>,
    ) -> Result<NodeNeighborsPage, RangeError> {
        let hdr = self.state.header()?;
        let off_range = hdr.node_csr_offset_range(node_id, self.state.max_range_bytes())?;
        let off_resp = self.transport.fetch_range(off_range)?;
        self.state.validate_section_slice_response(
            SectionKind::CsrOff,
            u64::from(node_id),
            2,
            off_resp.status,
            off_resp.content_range.as_deref(),
            off_resp.content_encoding.as_deref(),
            &off_resp.body,
        )?;
        let plan = hdr.decode_node_csr_arc_range(node_id, &off_resp.body, max_arcs, self.state.max_range_bytes())?;
        let (Some(adj_range), Some(etype_range)) = (plan.adj_range, plan.etype_range) else {
            return Ok(NodeNeighborsPage {
                node_id,
                degree: plan.degree,
                truncated: plan.truncated,
                neighbors: Vec::new(),
            });
        };
        let adj_resp = self.transport.fetch_range(adj_range)?;
        self.state.validate_section_slice_response(
            SectionKind::CsrAdj,
            plan.arc_start,
            plan.planned_arcs,
            adj_resp.status,
            adj_resp.content_range.as_deref(),
            adj_resp.content_encoding.as_deref(),
            &adj_resp.body,
        )?;
        let etype_resp = self.transport.fetch_range(etype_range)?;
        self.state.validate_section_slice_response(
            SectionKind::CsrEtype,
            plan.arc_start,
            plan.planned_arcs,
            etype_resp.status,
            etype_resp.content_range.as_deref(),
            etype_resp.content_encoding.as_deref(),
            &etype_resp.body,
        )?;
        let neighbors =
            hdr.decode_neighbors(self.state.schema(), &adj_resp.body, &etype_resp.body, plan.planned_arcs)?;
        Ok(NodeNeighborsPage { node_id, degree: plan.degree, truncated: plan.truncated, neighbors })
    }
}

pub(crate) fn push_json_str(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

pub(crate) fn header_probe_outcome_to_json(
    outcome: &HeaderProbeOutcome,
    state: &RangeReaderState,
) -> Result<String, RangeError> {
    match outcome {
        HeaderProbeOutcome::NeedMore(range) => {
            let mut out = String::new();
            out.push_str("{\"status\":\"needMore\",\"start\":");
            let _ = write!(out, "{},\"endInclusive\":{},\"rangeHeader\":", range.start, range.end_inclusive);
            push_json_str(&mut out, &range.to_header_value());
            out.push('}');
            Ok(out)
        }
        HeaderProbeOutcome::Ready => {
            let hdr_json = state.header_json()?;
            Ok(format!("{{\"status\":\"ready\",\"header\":{hdr_json}}}"))
        }
    }
}

pub(crate) fn node_csr_arc_plan_to_json(plan: &NodeCsrArcPlan) -> String {
    let mut out = String::new();
    let _ = write!(
        out,
        "{{\"nodeId\":{},\"arcStart\":{},\"arcEnd\":{},\"degree\":{},\"plannedArcs\":{},\"truncated\":{},\"adjRangeHeader\":",
        plan.node_id, plan.arc_start, plan.arc_end, plan.degree, plan.planned_arcs, plan.truncated
    );
    match plan.adj_range {
        Some(r) => push_json_str(&mut out, &r.to_header_value()),
        None => out.push_str("null"),
    }
    out.push_str(",\"etypeRangeHeader\":");
    match plan.etype_range {
        Some(r) => push_json_str(&mut out, &r.to_header_value()),
        None => out.push_str("null"),
    }
    out.push('}');
    out
}

pub(crate) fn neighbors_to_json(neighbors: &[RangeNeighbor]) -> String {
    let mut out = String::from("[");
    for (i, n) in neighbors.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(out, "{{\"target\":{},\"edgeTypeId\":{},\"edgeType\":", n.target, n.edge_type_id);
        push_json_str(&mut out, &n.edge_type);
        let _ = write!(out, ",\"forward\":{}}}", n.forward);
    }
    out.push(']');
    out
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use rgraph_core::attrs::{EdgeAttrsBuilder, NodeAttrsBuilder};
    use rgraph_core::graph::build_csr;
    use rgraph_core::pack::{PackOptions, write_snapshot_to_vec_with_options};
    use rgraph_core::schema::Schema;
    use rgraph_core::snapshot::{Provenance, Snapshot};

    use super::*;

    struct MockRangeServer {
        data: Vec<u8>,
        requests: RefCell<Vec<ByteRange>>,
    }

    impl MockRangeServer {
        fn new(data: Vec<u8>) -> Self {
            Self { data, requests: RefCell::new(Vec::new()) }
        }

        fn request_count(&self) -> usize {
            self.requests.borrow().len()
        }

        fn total_bytes_served(&self) -> u64 {
            self.requests
                .borrow()
                .iter()
                .map(|r| {
                    let end = r.end_inclusive.min(self.data.len().saturating_sub(1) as u64);
                    end.saturating_sub(r.start).saturating_add(1)
                })
                .sum()
        }
    }

    impl ByteRangeTransport for MockRangeServer {
        fn fetch_range(&self, range: ByteRange) -> Result<RangeResponse, RangeError> {
            self.requests.borrow_mut().push(range);
            let total = self.data.len() as u64;
            if total == 0 || range.start >= total {
                return Ok(RangeResponse {
                    status: 416,
                    content_range: Some(format!("bytes */{total}")),
                    content_encoding: None,
                    body: Vec::new(),
                });
            }
            let end = range.end_inclusive.min(total - 1);
            let s = usize::try_from(range.start).unwrap();
            let e = usize::try_from(end).unwrap();
            let body = self.data[s..=e].to_vec();
            Ok(RangeResponse {
                status: 206,
                content_range: Some(format!("bytes {}-{end}/{total}", range.start)),
                content_encoding: Some("identity".to_string()),
                body,
            })
        }
    }

    fn build_sample_rgraph_bytes(dataset: &str) -> Vec<u8> {
        let mut s = Schema::new(0.0);
        let person = s.add_label("Person", false).unwrap();
        let org = s.add_label("Org", false).unwrap();
        let knows = s.add_edge_type("KNOWS", 1.0, false).unwrap();
        let owns = s.add_edge_type("OWNS", 1.5, true).unwrap();

        let g = build_csr(
            &s,
            4,
            vec![person, org, org, person],
            &[(0, 1, owns, None), (1, 2, knows, None), (2, 3, owns, None), (0, 3, knows, None)],
            None,
        );
        let prov = Provenance { node_count: 4, edge_count: 4, created_at: 1_700_000_000, dataset: dataset.into() };
        let snap = Snapshot::from_parts(
            s,
            prov,
            g,
            NodeAttrsBuilder::new().finish(),
            EdgeAttrsBuilder::new().finish(),
            &["p_alice".into(), "o_acme".into(), "o_beta".into(), "p_bob".into()],
            &["Alice".into(), "Acme Corp".into(), "Beta LLC".into(), "Bob".into()],
        );
        write_snapshot_to_vec_with_options(&snap, PackOptions::default()).unwrap()
    }

    #[test]
    fn parse_content_range_valid_and_invalid_cases() {
        let cr = parse_content_range("bytes 0-1023/4096").unwrap();
        assert_eq!(cr, ContentRange { start: 0, end_inclusive: 1023, total_size: 4096 });
        assert_eq!(cr.len(), 1024);

        let cr_case = parse_content_range("  BYTES 10-10/11\t").unwrap();
        assert_eq!(cr_case, ContentRange { start: 10, end_inclusive: 10, total_size: 11 });
        assert_eq!(cr_case.len(), 1);

        let cr_ows = parse_content_range("bytes 0-10/20 ").unwrap();
        assert_eq!(cr_ows, ContentRange { start: 0, end_inclusive: 10, total_size: 20 });

        // Edge: u64::MAX total_size with valid 1-byte range near EOF.
        let cr_high = parse_content_range(&format!("bytes {}-{}/{}", u64::MAX - 2, u64::MAX - 1, u64::MAX)).unwrap();
        assert_eq!(cr_high.len(), 2);

        for bad in [
            "",
            "bytes */4096",
            "bytes 0-10/*",
            "items 0-10/20",
            "bytes  0-10/20",
            "bytes 0 -10/20",
            "bytes 0-10/ 20",
            "bytes 10-5/20",
            "bytes 0-20/20",
            "bytes 0-0/0",
            "bytes +0-10/20",
            "bytes -1-10/20",
            "bytes 0-10",
            "bytes 0/20",
            "bytes 0-18446744073709551615/18446744073709551615",
            "bytes 0-10/99999999999999999999999999999",
            "bytes 0-10/20\r\nX-Injected: 1",
            "bytes 0-10/20\0",
        ] {
            assert!(parse_content_range(bad).is_err(), "expected error for Content-Range '{bad}'");
        }

        // Oversized header (> MAX_CONTENT_RANGE_HEADER_BYTES).
        let huge = format!("bytes 0-1/{}", "9".repeat(MAX_CONTENT_RANGE_HEADER_BYTES));
        assert!(matches!(parse_content_range(&huge), Err(RangeError::InvalidContentRange(_))));
    }

    #[test]
    fn byte_range_bounds_overflow_and_max_range_bytes_anti_dos() {
        let r = ByteRange::from_offset_len(0, 1024, MAX_RANGE_BYTES).unwrap();
        assert_eq!(r.to_header_value(), "bytes=0-1023");
        assert_eq!(r.len(), 1024);

        // Reject zero length, inverted range, exceeding MAX_RANGE_BYTES, exceeding HARD_MAX_RANGE_BYTES.
        assert!(matches!(ByteRange::from_offset_len(0, 0, MAX_RANGE_BYTES), Err(RangeError::InvalidRange(_))));
        assert!(matches!(ByteRange::new(10, 9, MAX_RANGE_BYTES), Err(RangeError::InvalidRange(_))));
        assert!(matches!(
            ByteRange::from_offset_len(0, MAX_RANGE_BYTES + 1, MAX_RANGE_BYTES),
            Err(RangeError::RangeLimitExceeded { .. })
        ));
        assert!(matches!(ByteRange::new(0, 10, HARD_MAX_RANGE_BYTES + 1), Err(RangeError::InvalidConfig(_))));
        assert!(matches!(ByteRange::new(0, 10, 0), Err(RangeError::InvalidConfig(_))));

        // Integer overflow guards near u64::MAX.
        assert!(matches!(ByteRange::from_offset_len(u64::MAX, 2, MAX_RANGE_BYTES), Err(RangeError::InvalidRange(_))));
        assert!(matches!(ByteRange::new(0, u64::MAX, MAX_RANGE_BYTES), Err(RangeError::InvalidRange(_))));
        let last_byte = ByteRange::from_offset_len(u64::MAX, 1, MAX_RANGE_BYTES).unwrap();
        assert_eq!(last_byte, ByteRange { start: u64::MAX, end_inclusive: u64::MAX });
    }

    #[test]
    fn validate_range_response_enforces_206_content_range_encoding_gzip_and_total_consistency() {
        let req = ByteRange::from_offset_len(0, 8, 1024).unwrap();
        let body = b"RGRAPH01";

        // Valid 206.
        let cr = validate_range_response(206, Some("bytes 0-7/100"), None, req, None, body, 1024, false).unwrap();
        assert_eq!(cr.total_size, 100);

        // Reject 200 OK (full-object download DoS).
        assert!(matches!(
            validate_range_response(200, Some("bytes 0-7/100"), None, req, None, body, 1024, false),
            Err(RangeError::UnexpectedStatus { status: 200, .. })
        ));

        // Reject 416.
        assert!(matches!(
            validate_range_response(416, Some("bytes */100"), None, req, None, &[], 1024, false),
            Err(RangeError::UnexpectedStatus { status: 416, .. })
        ));

        // Reject compressed Content-Encoding.
        assert!(matches!(
            validate_range_response(206, Some("bytes 0-7/100"), Some("gzip"), req, None, body, 1024, false),
            Err(RangeError::CompressedResponse(_))
        ));
        assert!(matches!(
            validate_range_response(206, Some("bytes 0-7/100"), Some("br"), req, None, body, 1024, false),
            Err(RangeError::CompressedResponse(_))
        ));

        // Reject gzip magic bytes at offset 0 even when Content-Encoding is hidden by CORS.
        let gz_bytes = [0x1f_u8, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00];
        assert!(matches!(
            validate_range_response(206, Some("bytes 0-7/100"), None, req, None, &gz_bytes, 1024, false),
            Err(RangeError::CompressedResponse(_))
        ));

        // Reject missing Content-Range.
        assert!(matches!(
            validate_range_response(206, None, None, req, None, body, 1024, false),
            Err(RangeError::InvalidContentRange(_))
        ));

        // Reject body length mismatch with Content-Range.
        assert!(matches!(
            validate_range_response(206, Some("bytes 0-7/100"), None, req, None, &body[..7], 1024, false),
            Err(RangeError::RangeMismatch(_))
        ));

        // Reject total_size mutation mid-session.
        assert!(matches!(
            validate_range_response(206, Some("bytes 0-7/200"), None, req, Some(100), body, 1024, false),
            Err(RangeError::RangeMismatch(_))
        ));

        // Reject oversized body exceeding max_range_bytes.
        assert!(matches!(
            validate_range_response(206, Some("bytes 0-7/100"), None, req, None, body, 4, false),
            Err(RangeError::RangeLimitExceeded { requested: 8, limit: 4 })
        ));
    }

    #[test]
    fn range_client_reads_header_schema_keys_names_and_neighbors_end_to_end() {
        let raw = build_sample_rgraph_bytes("r2-range-demo");
        let total = raw.len() as u64;
        // Use a small 256-byte range cap so even this small test file exercises multi-step header
        // continuation AND proves partial reading never downloads the whole file in one shot.
        let server = MockRangeServer::new(raw);
        let mut client = RangeClient::open(server, 256).unwrap();

        let hdr = client.header().unwrap().clone();
        assert_eq!(hdr.provenance.dataset, "r2-range-demo");
        assert_eq!(hdr.provenance.node_count, 4);
        assert_eq!(hdr.provenance.edge_count, 4);
        assert_eq!(hdr.total_file_bytes, total);
        assert!(hdr.sorted_csr);
        assert!(!hdr.compressed_csr);

        // Fetch and verify schema via section Range + CRC32C.
        let schema = client.fetch_schema().unwrap().clone();
        assert!(schema.edge_type_by_name("OWNS").is_some());
        assert!(schema.edge_type_by_name("KNOWS").is_some());

        // Fetch individual node key & display name via tiny Range slices.
        assert_eq!(client.fetch_node_key(0).unwrap(), "p_alice");
        assert_eq!(client.fetch_node_key(3).unwrap(), "p_bob");
        assert_eq!(client.fetch_node_name(1).unwrap().as_deref(), Some("Acme Corp"));

        // Fetch node 0 neighbors (connected to 1 via OWNS and 3 via KNOWS).
        let page_all = client.fetch_node_neighbors(0, None).unwrap();
        assert_eq!(page_all.degree, 2);
        assert!(!page_all.truncated);
        assert_eq!(page_all.neighbors.len(), 2);
        let targets: Vec<u32> = page_all.neighbors.iter().map(|n| n.target).collect();
        assert!(targets.contains(&1) && targets.contains(&3), "{targets:?}");
        assert!(page_all.neighbors.iter().any(|n| n.target == 1 && n.edge_type == "OWNS" && n.forward));

        // Pagination cap via max_arcs=1 truncates cleanly.
        let page_one = client.fetch_node_neighbors(0, Some(1)).unwrap();
        assert_eq!(page_one.degree, 2);
        assert!(page_one.truncated);
        assert_eq!(page_one.neighbors.len(), 1);

        // Out-of-bounds node_id rejected cleanly.
        assert!(matches!(client.fetch_node_neighbors(99, None), Err(RangeError::InvalidRange(_))));
        assert!(client.transport().request_count() >= 5);
        assert!(client.transport().total_bytes_served() > 0);
    }

    #[test]
    fn header_checksum_tamper_and_dos_attacks_are_rejected() {
        let raw = build_sample_rgraph_bytes("anti-dos");
        let total = raw.len() as u64;

        // 1. Single bit-flip in header fails unconditional CRC32C check.
        let mut tampered = raw.clone();
        tampered[20] ^= 0x01;
        assert!(matches!(
            RangeClient::open(MockRangeServer::new(tampered), MAX_RANGE_BYTES),
            Err(RangeError::InvalidSnapshot(_))
        ));

        // 2. Malicious huge dataset_len (4 GiB) exceeds MAX_HEADER_META_BYTES before allocating.
        let mut huge_ds = raw.clone();
        huge_ds[40..44].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(
            required_header_bytes(&huge_ds, u64::MAX),
            Err(RangeError::RangeLimitExceeded { limit: MAX_HEADER_META_BYTES, .. })
        ));

        // 3. Malicious section_count > 256 rejected.
        let mut too_many_secs = raw.clone();
        too_many_secs[36..40].copy_from_slice(&257u32.to_le_bytes());
        assert!(matches!(required_header_bytes(&too_many_secs, total), Err(RangeError::InvalidSnapshot(_))));

        // 4. Unknown incompatible flag bit rejected.
        let mut bad_incompat = raw.clone();
        bad_incompat[12..16].copy_from_slice(&(1u32 << 5).to_le_bytes());
        assert!(matches!(required_header_bytes(&bad_incompat, total), Err(RangeError::InvalidSnapshot(_))));

        // 5. Corrupted schema payload caught by section CRC32C check.
        let parsed = parse_remote_header(&raw, total).unwrap();
        let schema_sec = parsed.section(SectionKind::SchemaBlob).unwrap();
        let mut bad_schema = raw;
        let flip_idx = usize::try_from(schema_sec.offset).unwrap();
        bad_schema[flip_idx] ^= 0xFF;
        let mut client = RangeClient::open(MockRangeServer::new(bad_schema), MAX_RANGE_BYTES).unwrap();
        assert!(matches!(client.fetch_schema(), Err(RangeError::InvalidSnapshot(_))));
    }

    #[test]
    fn section_slice_range_blocks_overflow_out_of_bounds_and_limit_exceeded() {
        let raw = build_sample_rgraph_bytes("slice-bounds");
        let hdr = parse_remote_header(&raw, raw.len() as u64).unwrap();

        // Overflow in elem_start + elem_count.
        assert!(matches!(
            hdr.section_slice_range(SectionKind::CsrAdj, u64::MAX, 1, MAX_RANGE_BYTES),
            Err(RangeError::InvalidRange(_))
        ));
        // Zero elem_count.
        assert!(matches!(
            hdr.section_slice_range(SectionKind::CsrAdj, 0, 0, MAX_RANGE_BYTES),
            Err(RangeError::InvalidRange(_))
        ));
        // Past section elem_len.
        let adj_len = hdr.section(SectionKind::CsrAdj).unwrap().elem_len;
        assert!(matches!(
            hdr.section_slice_range(SectionKind::CsrAdj, 0, adj_len + 1, MAX_RANGE_BYTES),
            Err(RangeError::InvalidRange(_))
        ));
        // Exceeding max_range_bytes cap.
        assert!(matches!(
            hdr.section_slice_range(SectionKind::CsrAdj, 0, adj_len, 4),
            Err(RangeError::RangeLimitExceeded { .. })
        ));
    }

    #[test]
    fn header_json_escapes_special_dataset_characters_safely() {
        let raw = build_sample_rgraph_bytes("demo\"quoted\\line\nbreak");
        let hdr = parse_remote_header(&raw, raw.len() as u64).unwrap();
        let json = hdr.to_json(None);
        assert!(json.contains(r#""dataset":"demo\"quoted\\line\nbreak""#), "{json}");
        assert!(!json.contains('\n'), "JSON output must not contain unescaped newlines: {json}");
    }

    #[test]
    fn parse_content_range_rejects_interior_tab_and_oversized_end() {
        assert!(matches!(parse_content_range("bytes\t0-10/20"), Err(RangeError::InvalidContentRange(_))));
        assert!(matches!(parse_content_range("bytes 0-\t10/20"), Err(RangeError::InvalidContentRange(_))));
        assert!(matches!(parse_content_range("bytes 0-10/\t20"), Err(RangeError::InvalidContentRange(_))));
    }

    #[test]
    fn parse_remote_header_rejects_overlapping_out_of_eof_duplicate_and_unknown_required_sections() {
        let raw = build_sample_rgraph_bytes("bad-dir");
        let total = raw.len() as u64;
        let parsed = parse_remote_header(&raw, total).unwrap();
        let dir_start =
            usize::try_from(checked_align_up((HEADER_FIXED_BYTES + "bad-dir".len()) as u64, 8).unwrap()).unwrap();
        let dir_end = usize::try_from(parsed.meta_end - 8).unwrap();

        let rechecksum = |buf: &mut [u8]| {
            let ck = parsed.checksum_algo.hash(&buf[..dir_end]);
            buf[dir_end..dir_end + 8].copy_from_slice(&ck.to_le_bytes());
        };

        // 1. Section extends past total_file_bytes.
        let mut past_eof = raw.clone();
        // Overwrite first section's offset to total_file_bytes - 1 while keeping non-zero elem_len.
        past_eof[dir_start + 8..dir_start + 16].copy_from_slice(&(total - 1).to_le_bytes());
        rechecksum(&mut past_eof);
        assert!(matches!(parse_remote_header(&past_eof, total), Err(RangeError::InvalidSnapshot(_))));

        // 2. Section overlaps header/directory (offset = 0).
        let mut overlaps_hdr = raw.clone();
        overlaps_hdr[dir_start + 8..dir_start + 16].copy_from_slice(&0u64.to_le_bytes());
        rechecksum(&mut overlaps_hdr);
        assert!(matches!(parse_remote_header(&overlaps_hdr, total), Err(RangeError::InvalidSnapshot(_))));

        // 3. Duplicate section kind.
        let mut dup_kind = raw.clone();
        let first_kind = read_u32_le(&dup_kind, dir_start).unwrap();
        dup_kind[dir_start + DIR_ENTRY_BYTES..dir_start + DIR_ENTRY_BYTES + 4]
            .copy_from_slice(&first_kind.to_le_bytes());
        rechecksum(&mut dup_kind);
        assert!(matches!(parse_remote_header(&dup_kind, total), Err(RangeError::InvalidSnapshot(_))));

        // 4. Overlapping two non-empty sections.
        let mut overlap_secs = raw.clone();
        let sec0_off = read_u64_le(&overlap_secs, dir_start + 8).unwrap();
        overlap_secs[dir_start + DIR_ENTRY_BYTES + 8..dir_start + DIR_ENTRY_BYTES + 16]
            .copy_from_slice(&sec0_off.to_le_bytes());
        rechecksum(&mut overlap_secs);
        assert!(matches!(parse_remote_header(&overlap_secs, total), Err(RangeError::InvalidSnapshot(_))));

        // 5. Unknown required section kind rejected; same kind marked SECTION_OPTIONAL is skipped cleanly.
        let mut unknown_req = raw.clone();
        unknown_req[dir_start..dir_start + 4].copy_from_slice(&999u32.to_le_bytes());
        unknown_req[dir_start + 32..dir_start + 40].copy_from_slice(&0u64.to_le_bytes());
        rechecksum(&mut unknown_req);
        assert!(matches!(parse_remote_header(&unknown_req, total), Err(RangeError::InvalidSnapshot(_))));

        let mut unknown_opt = raw;
        unknown_opt[dir_start..dir_start + 4].copy_from_slice(&999u32.to_le_bytes());
        unknown_opt[dir_start + 32..dir_start + 40].copy_from_slice(&SECTION_OPTIONAL.to_le_bytes());
        rechecksum(&mut unknown_opt);
        let parsed_opt = parse_remote_header(&unknown_opt, total).unwrap();
        assert_eq!(parsed_opt.sections.len(), parsed.sections.len() - 1);
    }

    #[test]
    fn decode_neighbors_and_compressed_csr_guard_enforce_bounds() {
        let raw = build_sample_rgraph_bytes("bounds-check");
        let total = raw.len() as u64;
        let mut hdr = parse_remote_header(&raw, total).unwrap();

        // Out-of-bounds target node_id inside csr.adj is rejected.
        let bad_adj = 999u32.to_le_bytes();
        let ok_et = [FORWARD];
        assert!(matches!(hdr.decode_neighbors(None, &bad_adj, &ok_et, 1), Err(RangeError::InvalidSnapshot(_))));

        // Non-monotonic csr.off pair rejected.
        let non_mono = [2u32.to_le_bytes(), 1u32.to_le_bytes()].concat();
        assert!(matches!(
            hdr.decode_node_csr_arc_range(0, &non_mono, None, MAX_RANGE_BYTES),
            Err(RangeError::InvalidSnapshot(_))
        ));

        // Compressed CSR flag disables flat CSR slicing cleanly.
        hdr.compressed_csr = true;
        assert!(matches!(hdr.node_csr_offset_range(0, MAX_RANGE_BYTES), Err(RangeError::NotAvailable(_))));

        // RangeReaderState rejects max_range_bytes smaller than 44-byte header prefix.
        assert!(matches!(RangeReaderState::new(32), Err(RangeError::InvalidConfig(_))));
    }

    #[test]
    fn continuation_checksum_failure_clears_buffer_and_blocks_repeated_growth() {
        let mut raw = build_sample_rgraph_bytes("cont-err");
        let total = raw.len() as u64;
        let valid_hdr = parse_remote_header(&raw, total).unwrap();
        let meta_end = valid_hdr.meta_end;
        // Corrupt the header checksum (last byte before meta_end).
        let cksum_pos = usize::try_from(meta_end - 1).unwrap();
        raw[cksum_pos] ^= 0xFF;

        // Force multi-step continuation by capping each range to 256 bytes (< meta_end).
        let mut state = RangeReaderState::new(256).unwrap();
        let first_end = 255usize;
        let outcome = state
            .ingest_header_probe(206, Some(&format!("bytes 0-{first_end}/{total}")), None, &raw[..=first_end])
            .unwrap();
        let mut next = match outcome {
            HeaderProbeOutcome::NeedMore(r) => r,
            HeaderProbeOutcome::Ready => panic!("expected NeedMore for 256B probe"),
        };

        // Feed remaining continuation chunks until final chunk triggers checksum failure.
        let final_chunk;
        let final_cr;
        loop {
            let s = usize::try_from(next.start).unwrap();
            let e = usize::try_from(next.end_inclusive).unwrap();
            let cr = format!("bytes {s}-{e}/{total}");
            let body = raw[s..=e].to_vec();
            match state.ingest_header_continuation(206, Some(&cr), None, &body) {
                Ok(HeaderProbeOutcome::NeedMore(r)) => {
                    assert!((state.header_buf.len() as u64) <= meta_end);
                    next = r;
                }
                Ok(HeaderProbeOutcome::Ready) => panic!("corrupted header checksum must fail"),
                Err(RangeError::InvalidSnapshot(_)) => {
                    final_chunk = body;
                    final_cr = cr;
                    break;
                }
                Err(other) => panic!("unexpected error: {other:?}"),
            }
        }

        // After checksum error, pending state and buffer MUST be fully cleared.
        assert_eq!(state.header_buf.len(), 0);
        assert!(state.next_header_range.is_none());
        assert!(state.expected_meta_end.is_none());
        assert!(!state.is_ready());
        assert!(state.total_file_bytes().is_none());

        // Repeated calls with the same final chunk must fail immediately without growing header_buf.
        for _ in 0..8 {
            assert!(matches!(
                state.ingest_header_continuation(206, Some(&final_cr), None, &final_chunk),
                Err(RangeError::InvalidConfig(_))
            ));
            assert_eq!(state.header_buf.len(), 0);
        }
    }

    #[test]
    fn failed_reprobe_does_not_corrupt_ready_or_pending_reader_state() {
        let valid = build_sample_rgraph_bytes("good-state");
        let total = valid.len() as u64;

        // Case A: Failed re-probe after already-ready state preserves ready state intact.
        let mut ready_state = RangeReaderState::new(MAX_RANGE_BYTES).unwrap();
        let probe_end = (INITIAL_HEADER_PROBE_BYTES - 1).min(total - 1);
        let probe_end_usize = usize::try_from(probe_end).unwrap();
        let valid_cr = format!("bytes 0-{probe_end}/{total}");
        assert!(matches!(
            ready_state.ingest_header_probe(206, Some(&valid_cr), None, &valid[..=probe_end_usize]),
            Ok(HeaderProbeOutcome::Ready)
        ));

        let mut tampered = valid.clone();
        tampered[20] ^= 0x01;
        tampered.resize(tampered.len() + 64, 0);
        let fake_total = tampered.len() as u64;
        let fake_probe_end = (INITIAL_HEADER_PROBE_BYTES - 1).min(fake_total - 1);
        let fake_probe_end_usize = usize::try_from(fake_probe_end).unwrap();
        let tampered_cr = format!("bytes 0-{fake_probe_end}/{fake_total}");
        assert!(matches!(
            ready_state.ingest_header_probe(206, Some(&tampered_cr), None, &tampered[..=fake_probe_end_usize]),
            Err(RangeError::InvalidSnapshot(_))
        ));
        assert!(ready_state.is_ready());
        assert_eq!(ready_state.total_file_bytes(), Some(total));
        assert_eq!(ready_state.header().unwrap().provenance.dataset, "good-state");
        assert!(ready_state.next_header_range.is_none());
        assert_eq!(ready_state.header_buf.len(), 0);

        // Case B: Failed re-probe during an in-progress continuation preserves pending total & buffer.
        let mut pending_state = RangeReaderState::new(256).unwrap();
        let pending_cr = format!("bytes 0-255/{total}");
        let orig_next = match pending_state.ingest_header_probe(206, Some(&pending_cr), None, &valid[..256]).unwrap() {
            HeaderProbeOutcome::NeedMore(r) => r,
            HeaderProbeOutcome::Ready => panic!("expected NeedMore for 256B probe"),
        };
        let bad_prefix = b"NOT_RGRAPH_DATA_AT_ALL_00000000000000000000000000000000000000000";
        let bad_cr = format!("bytes 0-{}/{}", bad_prefix.len() - 1, bad_prefix.len());
        assert!(matches!(
            pending_state.ingest_header_probe(206, Some(&bad_cr), None, bad_prefix),
            Err(RangeError::InvalidSnapshot(_))
        ));
        assert_eq!(pending_state.total_file_bytes(), Some(total));
        assert_eq!(pending_state.header_buf.len(), 256);
        assert_eq!(pending_state.next_header_range, Some(orig_next));
    }

    #[test]
    fn decode_string_slice_range_rejects_bad_elem_size_and_oob_empty_offsets() {
        let raw = build_sample_rgraph_bytes("str-elem-size");
        let mut hdr = parse_remote_header(&raw, raw.len() as u64).unwrap();
        let key_blob_len = hdr.section(SectionKind::KeyBlob).unwrap().byte_len;

        // Empty slice [key_blob_len + 10 .. key_blob_len + 10) past EOF must be rejected.
        let oob_empty = [(key_blob_len + 10).to_le_bytes(), (key_blob_len + 10).to_le_bytes()].concat();
        assert!(matches!(
            hdr.decode_string_slice_range(SectionKind::KeyBlob, &oob_empty, MAX_RANGE_BYTES),
            Err(RangeError::InvalidSnapshot(_))
        ));

        // Corrupt KeyBlob elem_size to 8 (must be 1 byte for UTF-8 blob offsets).
        for sec in &mut hdr.sections {
            if sec.kind == SectionKind::KeyBlob {
                sec.elem_size = 8;
            }
        }
        let valid_pair = [0u64.to_le_bytes(), 4u64.to_le_bytes()].concat();
        assert!(matches!(
            hdr.decode_string_slice_range(SectionKind::KeyBlob, &valid_pair, MAX_RANGE_BYTES),
            Err(RangeError::InvalidSnapshot(_))
        ));
    }
}
