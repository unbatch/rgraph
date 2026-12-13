//! Compressed CSR row codec (`RGRAPH01` `INCOMPAT_FLAG_COMPRESSED_CSR`).
//!
//! Each node's sorted CSR adjacency row `(etype_code, adj)` is encoded as a sequence of runs,
//! one per distinct `etype_code` (`(edge_type | direction)`):
//!
//! ```text
//! [raw_code: u8][run_len: LEB128][payload_bytes: LEB128][optional skip_table][delta_payload]
//! ```
//!
//! - `raw_code & 0xBF` is the standard `etype` byte (`TYPE_MASK | FORWARD`).
//! - `raw_code & 0x40` (`RUN_FLAG_SKIP_TABLE`) indicates that a compact skip table precedes
//!   `delta_payload` (emitted for mega-hub runs with `run_len >= 1024` and `delta_payload <= u32::MAX`
//!   bytes). The skip table contains `run_len / 256` little-endian `(last_target: u32, rel_byte_offset: u32)`
//!   pairs, enabling `O(log(run_len / 256))` target lookup on mega-hubs.
//! - `payload_bytes` covers both `skip_table` and `delta_payload`, allowing `O(1)` skipping of
//!   unwanted `(etype, dir)` runs without decoding any neighbor deltas.
//! - Within `delta_payload`, deltas `adj[i] - prev` (`prev = 0` for `i == 0`; `delta == 0` is legal
//!   for multigraph parallel edges) are encoded as `run_len / 4` **StreamVByte-4** groups (1 control
//!   byte `c0 | (c1 << 2) | (c2 << 4) | (c3 << 6)` where `ci in 0..=3` means `1..=4` LE bytes,
//!   decoded branchlessly via a 256-entry LUT), followed by `run_len % 4` tail deltas in standard LEB128.

use std::io::{self, ErrorKind};

use crate::graph::{NodeId, TYPE_MASK};

/// Bit 6 of `raw_code` signals that a skip table precedes `delta_payload`.
pub(crate) const RUN_FLAG_SKIP_TABLE: u8 = 0x40;

/// Minimum run length before emitting a skip table for sub-linear target probing.
pub(crate) const SKIP_MIN_RUN_LEN: usize = 1024;

/// Number of arcs per skip-table block (must be a multiple of 4 so block boundaries align with
/// StreamVByte-4 groups).
pub(crate) const SKIP_STRIDE: usize = 256;

/// Size in bytes of one skip-table entry `(last_target: u32, rel_byte_offset: u32)`.
const SKIP_ENTRY_BYTES: usize = 8;

/// Stack batch size decoded into L1 cache per iteration (16 StreamVByte-4 groups).
pub(crate) const DECODE_BATCH: usize = 64;

#[derive(Clone, Copy)]
struct GroupLut {
    len: [u8; 4],
    off: [u8; 4],
    total: u8,
}

#[expect(clippy::cast_possible_truncation, reason = "2-bit Group Varint length fields (+1) are always in 1..=4")]
const fn build_group_lut() -> [GroupLut; 256] {
    let mut lut = [GroupLut { len: [1; 4], off: [0; 4], total: 4 }; 256];
    let mut ctrl = 0usize;
    while ctrl < 256 {
        let l0 = ((ctrl & 3) + 1) as u8;
        let l1 = (((ctrl >> 2) & 3) + 1) as u8;
        let l2 = (((ctrl >> 4) & 3) + 1) as u8;
        let l3 = (((ctrl >> 6) & 3) + 1) as u8;
        lut[ctrl] = GroupLut { len: [l0, l1, l2, l3], off: [0, l0, l0 + l1, l0 + l1 + l2], total: l0 + l1 + l2 + l3 };
        ctrl += 1;
    }
    lut
}

const GROUP_LUT: [GroupLut; 256] = build_group_lut();
const LEN_MASK: [u32; 5] = [0, 0x0000_00FF, 0x0000_FFFF, 0x00FF_FFFF, 0xFFFF_FFFF];

#[inline]
#[expect(clippy::cast_possible_truncation, reason = "LEB128 intentionally encodes the low 7 bits per output byte")]
fn encode_leb128_u64(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
#[expect(clippy::cast_possible_truncation, reason = "LEB128 intentionally encodes the low 7 bits per output byte")]
fn encode_leb128_u32(mut v: u32, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
fn decode_leb128_u64(bytes: &[u8], pos: &mut usize) -> Option<u64> {
    let mut result = 0u64;
    let mut shift = 0u32;
    let mut p = *pos;
    while p < bytes.len() {
        let b = bytes[p];
        p += 1;
        if shift == 63 && b > 1 {
            return None;
        }
        result |= u64::from(b & 0x7F) << shift;
        if (b & 0x80) == 0 {
            *pos = p;
            return Some(result);
        }
        shift += 7;
        if shift >= 64 {
            return None;
        }
    }
    None
}

#[inline]
fn decode_leb128_u32(bytes: &[u8], pos: &mut usize) -> Option<u32> {
    let mut result = 0u32;
    let mut shift = 0u32;
    let mut p = *pos;
    while p < bytes.len() {
        let b = bytes[p];
        p += 1;
        if shift == 28 && b > 0x0F {
            return None;
        }
        result |= u32::from(b & 0x7F) << shift;
        if (b & 0x80) == 0 {
            *pos = p;
            return Some(result);
        }
        shift += 7;
        if shift >= 32 {
            return None;
        }
    }
    None
}

#[inline]
const fn svb_code(delta: u32) -> u8 {
    if delta <= 0xFF {
        0
    } else if delta <= 0xFFFF {
        1
    } else if delta <= 0xFF_FFFF {
        2
    } else {
        3
    }
}

#[inline]
fn push_le_bytes(delta: u32, code: u8, out: &mut Vec<u8>) {
    let raw = delta.to_le_bytes();
    out.extend_from_slice(&raw[..=usize::from(code)]);
}

#[inline]
fn read_le_1_to_4_safe(bytes: &[u8], off: usize, len: u8) -> u32 {
    match len {
        1 => u32::from(bytes[off]),
        2 => u32::from(u16::from_le_bytes([bytes[off], bytes[off + 1]])),
        3 => u32::from(bytes[off]) | (u32::from(bytes[off + 1]) << 8) | (u32::from(bytes[off + 2]) << 16),
        _ => u32::from_le_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]]),
    }
}

/// Decode one StreamVByte-4 group (4 deltas) from `data` starting at `pos` (pointing at the control
/// byte), advancing `pos` past the group. Returns `None` if `data` is truncated.
#[inline]
fn decode_svb_group(data: &[u8], pos: &mut usize) -> Option<[u32; 4]> {
    let p = *pos;
    if p >= data.len() {
        return None;
    }
    let entry = GROUP_LUT[data[p] as usize];
    let base = p + 1;
    let total = entry.total as usize;
    let end = base + total;
    if end > data.len() {
        return None;
    }
    *pos = end;

    // Fast branchless path whenever at least 3 trailing bytes exist beyond `end`, guaranteeing
    // every 4-byte LE load at `base + off[i]` stays strictly in bounds of `data`.
    if end + 3 <= data.len() {
        let s = &data[base..];
        let o0 = entry.off[0] as usize;
        let o1 = entry.off[1] as usize;
        let o2 = entry.off[2] as usize;
        let o3 = entry.off[3] as usize;
        let d0 = u32::from_le_bytes([s[o0], s[o0 + 1], s[o0 + 2], s[o0 + 3]]) & LEN_MASK[entry.len[0] as usize];
        let d1 = u32::from_le_bytes([s[o1], s[o1 + 1], s[o1 + 2], s[o1 + 3]]) & LEN_MASK[entry.len[1] as usize];
        let d2 = u32::from_le_bytes([s[o2], s[o2 + 1], s[o2 + 2], s[o2 + 3]]) & LEN_MASK[entry.len[2] as usize];
        let d3 = u32::from_le_bytes([s[o3], s[o3 + 1], s[o3 + 2], s[o3 + 3]]) & LEN_MASK[entry.len[3] as usize];
        Some([d0, d1, d2, d3])
    } else {
        let d0 = read_le_1_to_4_safe(data, base + entry.off[0] as usize, entry.len[0]);
        let d1 = read_le_1_to_4_safe(data, base + entry.off[1] as usize, entry.len[1]);
        let d2 = read_le_1_to_4_safe(data, base + entry.off[2] as usize, entry.len[2]);
        let d3 = read_le_1_to_4_safe(data, base + entry.off[3] as usize, entry.len[3]);
        Some([d0, d1, d2, d3])
    }
}

/// Reusable scratch buffers for encoding many CSR rows with zero per-row heap allocations.
#[derive(Debug, Default)]
pub(crate) struct RowEncodeScratch {
    delta_buf: Vec<u8>,
    skip_buf: Vec<u8>,
}

/// Encode a single **sorted** CSR row `(etype, adj)` into `out` (appending to `out`).
///
/// Precondition: `(etype[i], adj[i]) <= (etype[i + 1], adj[i + 1])` for all `i`, and
/// `(etype[i] & RUN_FLAG_SKIP_TABLE) == 0`.
pub(crate) fn encode_row(etype: &[u8], adj: &[NodeId], scratch: &mut RowEncodeScratch, out: &mut Vec<u8>) {
    debug_assert_eq!(etype.len(), adj.len());
    let n = etype.len();
    let mut i = 0usize;
    while i < n {
        let code = etype[i];
        debug_assert_eq!(code & RUN_FLAG_SKIP_TABLE, 0, "reserved bit 6 set in etype code {code:#x}");
        let start = i;
        i += 1;
        while i < n && etype[i] == code {
            i += 1;
        }
        let run_adj = &adj[start..i];
        encode_run(code, run_adj, scratch, out);
    }
}

fn encode_run(code: u8, run_adj: &[NodeId], scratch: &mut RowEncodeScratch, out: &mut Vec<u8>) {
    let run_len = run_adj.len();
    debug_assert!(run_len > 0);
    let want_skip = run_len >= SKIP_MIN_RUN_LEN;
    scratch.delta_buf.clear();
    scratch.skip_buf.clear();

    let groups = run_len / 4;
    let mut prev = 0u32;
    for g in 0..groups {
        let idx = g * 4;
        let v0 = run_adj[idx];
        let v1 = run_adj[idx + 1];
        let v2 = run_adj[idx + 2];
        let v3 = run_adj[idx + 3];
        debug_assert!(v0 >= prev && v1 >= v0 && v2 >= v1 && v3 >= v2, "unsorted run in encode_run");
        let d0 = v0 - prev;
        let d1 = v1 - v0;
        let d2 = v2 - v1;
        let d3 = v3 - v2;
        prev = v3;

        let c0 = svb_code(d0);
        let c1 = svb_code(d1);
        let c2 = svb_code(d2);
        let c3 = svb_code(d3);
        let ctrl = c0 | (c1 << 2) | (c2 << 4) | (c3 << 6);
        scratch.delta_buf.push(ctrl);
        push_le_bytes(d0, c0, &mut scratch.delta_buf);
        push_le_bytes(d1, c1, &mut scratch.delta_buf);
        push_le_bytes(d2, c2, &mut scratch.delta_buf);
        push_le_bytes(d3, c3, &mut scratch.delta_buf);

        // Emit one skip-table entry after every 256 arcs (64 StreamVByte-4 groups).
        if want_skip && (idx + 4) % SKIP_STRIDE == 0 {
            if let Ok(rel_off) = u32::try_from(scratch.delta_buf.len()) {
                scratch.skip_buf.extend_from_slice(&prev.to_le_bytes());
                scratch.skip_buf.extend_from_slice(&rel_off.to_le_bytes());
            } else {
                // Exceeds 4 GiB delta payload in a single run: drop skip table safely.
                scratch.skip_buf.clear();
            }
        }
    }

    for &v in &run_adj[groups * 4..] {
        debug_assert!(v >= prev, "unsorted tail in encode_run");
        encode_leb128_u32(v - prev, &mut scratch.delta_buf);
        prev = v;
    }

    let expected_skips = if want_skip { (run_len / SKIP_STRIDE) * SKIP_ENTRY_BYTES } else { 0 };
    let emit_skip =
        want_skip && scratch.skip_buf.len() == expected_skips && u32::try_from(scratch.delta_buf.len()).is_ok();
    let raw_code = if emit_skip { code | RUN_FLAG_SKIP_TABLE } else { code };
    let payload_bytes =
        if emit_skip { scratch.skip_buf.len() + scratch.delta_buf.len() } else { scratch.delta_buf.len() };

    out.push(raw_code);
    encode_leb128_u64(run_len as u64, out);
    encode_leb128_u64(payload_bytes as u64, out);
    if emit_skip {
        out.extend_from_slice(&scratch.skip_buf);
    }
    out.extend_from_slice(&scratch.delta_buf);
}

/// One decoded run header inside a compressed CSR row.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CompressedRun<'a> {
    /// Clean `etype` code (`(edge_type & TYPE_MASK) | optional FORWARD`, bit 6 cleared).
    pub code: u8,
    /// Number of neighbor arcs in this run.
    pub run_len: usize,
    /// Relative arc index within the node's row where this run begins (`0..row_arc_count`).
    pub arc_offset: usize,
    /// Optional skip table bytes (`(run_len / 256) * 8` bytes when present, empty otherwise).
    pub skip_table: &'a [u8],
    /// Encoded StreamVByte-4 + LEB128 delta payload.
    pub delta_payload: &'a [u8],
}

/// Zero-allocation iterator over the runs of one compressed CSR node row.
#[derive(Debug, Clone)]
pub(crate) struct RowRuns<'a> {
    data: &'a [u8],
    pos: usize,
    arc_offset: usize,
}

impl<'a> RowRuns<'a> {
    #[must_use]
    #[inline]
    pub(crate) const fn new(row_bytes: &'a [u8]) -> Self {
        Self { data: row_bytes, pos: 0, arc_offset: 0 }
    }
}

impl<'a> Iterator for RowRuns<'a> {
    type Item = CompressedRun<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.pos >= self.data.len() {
            return None;
        }
        let raw_code = self.data[self.pos];
        self.pos += 1;
        let run_len_u64 = decode_leb128_u64(self.data, &mut self.pos)?;
        let payload_u64 = decode_leb128_u64(self.data, &mut self.pos)?;
        let run_len = usize::try_from(run_len_u64).ok()?;
        let payload_bytes = usize::try_from(payload_u64).ok()?;
        let payload_end = self.pos.checked_add(payload_bytes)?;
        if payload_end > self.data.len() {
            self.pos = self.data.len();
            return None;
        }
        let payload = &self.data[self.pos..payload_end];
        self.pos = payload_end;

        let arc_offset = self.arc_offset;
        self.arc_offset = self.arc_offset.saturating_add(run_len);

        let has_skip = (raw_code & RUN_FLAG_SKIP_TABLE) != 0;
        let code = raw_code & !RUN_FLAG_SKIP_TABLE;
        let (skip_table, delta_payload) = if has_skip {
            let skip_bytes = (run_len / SKIP_STRIDE).checked_mul(SKIP_ENTRY_BYTES)?;
            if skip_bytes > payload.len() {
                self.pos = self.data.len();
                return None;
            }
            payload.split_at(skip_bytes)
        } else {
            (&[][..], payload)
        };

        Some(CompressedRun { code, run_len, arc_offset, skip_table, delta_payload })
    }
}

/// Decode a run's `delta_payload` in L1-resident stack batches of up to [`DECODE_BATCH`] (64)
/// [`NodeId`]s, invoking `f(batch, rel_arc_start)` for each batch. Stops early if `f` returns `false`.
#[inline]
pub(crate) fn decode_run_batches(delta_payload: &[u8], run_len: usize, mut f: impl FnMut(&[NodeId], usize) -> bool) {
    let mut buf = [0u32; DECODE_BATCH];
    let mut pos = 0usize;
    let mut prev = 0u32;
    let mut emitted = 0usize;
    let full_groups = run_len / 4;
    let mut group_idx = 0usize;

    while group_idx < full_groups {
        let batch_groups = (full_groups - group_idx).min(DECODE_BATCH / 4);
        let mut out_len = 0usize;
        for _ in 0..batch_groups {
            let Some([d0, d1, d2, d3]) = decode_svb_group(delta_payload, &mut pos) else {
                if out_len > 0 {
                    let _ = f(&buf[..out_len], emitted);
                }
                return;
            };
            prev = prev.wrapping_add(d0);
            buf[out_len] = prev;
            prev = prev.wrapping_add(d1);
            buf[out_len + 1] = prev;
            prev = prev.wrapping_add(d2);
            buf[out_len + 2] = prev;
            prev = prev.wrapping_add(d3);
            buf[out_len + 3] = prev;
            out_len += 4;
        }
        group_idx += batch_groups;
        if !f(&buf[..out_len], emitted) {
            return;
        }
        emitted += out_len;
    }

    let tail = run_len - full_groups * 4;
    if tail > 0 {
        let mut out_len = 0usize;
        for _ in 0..tail {
            let Some(d) = decode_leb128_u32(delta_payload, &mut pos) else {
                break;
            };
            prev = prev.wrapping_add(d);
            buf[out_len] = prev;
            out_len += 1;
        }
        if out_len > 0 {
            let _ = f(&buf[..out_len], emitted);
        }
    }
}

/// Locate the starting `(rel_arc_idx, byte_pos, prev_target)` for searching `target` inside a run,
/// using binary search on `skip_table` when present.
#[inline]
fn seek_run_start(skip_table: &[u8], delta_payload: &[u8], target: NodeId) -> (usize, usize, u32) {
    if skip_table.is_empty() {
        return (0, 0, 0);
    }
    let num_skips = skip_table.len() / SKIP_ENTRY_BYTES;
    if num_skips == 0 {
        return (0, 0, 0);
    }
    // Binary search for the first block whose `last_target >= target`.
    let mut lo = 0usize;
    let mut hi = num_skips;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let off = mid * SKIP_ENTRY_BYTES;
        let Some(last_t) = crate::bin_read::read_u32_le(skip_table, off) else {
            return (0, 0, 0);
        };
        if last_t < target {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    if lo == 0 {
        return (0, 0, 0);
    }
    let prev_off = (lo - 1) * SKIP_ENTRY_BYTES;
    let (Some(prev_target), Some(byte_pos_u32)) =
        (crate::bin_read::read_u32_le(skip_table, prev_off), crate::bin_read::read_u32_le(skip_table, prev_off + 4))
    else {
        return (0, 0, 0);
    };
    let byte_pos = byte_pos_u32 as usize;
    if byte_pos > delta_payload.len() {
        return (0, 0, 0);
    }
    (lo * SKIP_STRIDE, byte_pos, prev_target)
}

/// Find the first relative offset (`0..run_len`) inside a compressed run whose target equals `target`.
#[must_use]
pub(crate) fn find_in_run(skip_table: &[u8], delta_payload: &[u8], run_len: usize, target: NodeId) -> Option<usize> {
    let mut found = None;
    for_each_match_in_run(skip_table, delta_payload, run_len, target, |rel_idx| {
        found = Some(rel_idx);
        false
    });
    found
}

/// Invoke `f(rel_idx)` for every occurrence of `target` in a compressed run (handling multigraph
/// parallel edges with `delta == 0`). Stops early if `f` returns `false`.
pub(crate) fn for_each_match_in_run(
    skip_table: &[u8],
    delta_payload: &[u8],
    run_len: usize,
    target: NodeId,
    mut f: impl FnMut(usize) -> bool,
) {
    let (mut idx, mut pos, mut prev) = seek_run_start(skip_table, delta_payload, target);
    let full_end = (run_len / 4) * 4;

    while idx < full_end {
        let Some([d0, d1, d2, d3]) = decode_svb_group(delta_payload, &mut pos) else {
            return;
        };
        let v0 = prev.wrapping_add(d0);
        let v1 = v0.wrapping_add(d1);
        let v2 = v1.wrapping_add(d2);
        let v3 = v2.wrapping_add(d3);
        prev = v3;
        if v3 < target {
            idx += 4;
            continue;
        }
        if v0 == target && !f(idx) {
            return;
        }
        if v1 == target && !f(idx + 1) {
            return;
        }
        if v2 == target && !f(idx + 2) {
            return;
        }
        if v3 == target && !f(idx + 3) {
            return;
        }
        if v3 > target {
            return;
        }
        idx += 4;
    }

    while idx < run_len {
        let Some(d) = decode_leb128_u32(delta_payload, &mut pos) else {
            return;
        };
        prev = prev.wrapping_add(d);
        if prev == target {
            if !f(idx) {
                return;
            }
        } else if prev > target {
            return;
        }
        idx += 1;
    }
}

/// Validate a compressed CSR node row without allocating heap memory.
///
/// Returns the exact decoded arc count for the row, or `InvalidData` if truncated, out-of-bounds,
/// unsorted across runs, or containing invalid edge types or overflowing deltas.
pub(crate) fn validate_row(
    row_bytes: &[u8],
    node_count: usize,
    max_et: u8,
    expected_arcs: Option<usize>,
) -> io::Result<usize> {
    let bad = |msg: &str| io::Error::new(ErrorKind::InvalidData, format!("compressed csr: {msg}"));
    let mut pos = 0usize;
    let mut total_arcs = 0usize;
    let mut prev_code: Option<u8> = None;

    while pos < row_bytes.len() {
        let raw_code = row_bytes[pos];
        pos += 1;
        let has_skip = (raw_code & RUN_FLAG_SKIP_TABLE) != 0;
        let code = raw_code & !RUN_FLAG_SKIP_TABLE;
        if (code & TYPE_MASK) >= max_et {
            return Err(bad("out-of-bounds edge type id in compressed CSR run"));
        }
        if let Some(pc) = prev_code
            && code <= pc
        {
            return Err(bad("run etype codes are not strictly ascending"));
        }
        prev_code = Some(code);

        let run_len_u64 = decode_leb128_u64(row_bytes, &mut pos).ok_or_else(|| bad("truncated run_len"))?;
        let payload_u64 = decode_leb128_u64(row_bytes, &mut pos).ok_or_else(|| bad("truncated payload_bytes"))?;
        let run_len = usize::try_from(run_len_u64).map_err(|_| bad("run_len exceeds usize"))?;
        let payload_bytes = usize::try_from(payload_u64).map_err(|_| bad("payload_bytes exceeds usize"))?;
        if run_len == 0 {
            return Err(bad("zero-length run in compressed CSR"));
        }
        let payload_end = pos.checked_add(payload_bytes).ok_or_else(|| bad("run payload offset overflow"))?;
        if payload_end > row_bytes.len() {
            return Err(bad("run payload extends past row end"));
        }
        let payload = &row_bytes[pos..payload_end];
        pos = payload_end;

        let (skip_table, delta_payload) = if has_skip {
            let num_skips = run_len / SKIP_STRIDE;
            let skip_bytes = num_skips.checked_mul(SKIP_ENTRY_BYTES).ok_or_else(|| bad("skip table size overflow"))?;
            if skip_bytes > payload.len() {
                return Err(bad("skip table exceeds run payload"));
            }
            payload.split_at(skip_bytes)
        } else {
            (&[][..], payload)
        };

        let mut dpos = 0usize;
        let mut prev = 0u32;
        let groups = run_len / 4;
        let mut skip_idx = 0usize;
        for g in 0..groups {
            let [d0, d1, d2, d3] =
                decode_svb_group(delta_payload, &mut dpos).ok_or_else(|| bad("truncated StreamVByte-4 group"))?;
            prev = prev.checked_add(d0).ok_or_else(|| bad("node id delta overflow"))?;
            prev = prev.checked_add(d1).ok_or_else(|| bad("node id delta overflow"))?;
            prev = prev.checked_add(d2).ok_or_else(|| bad("node id delta overflow"))?;
            prev = prev.checked_add(d3).ok_or_else(|| bad("node id delta overflow"))?;
            if (prev as usize) >= node_count {
                return Err(bad("out-of-bounds node id in compressed CSR"));
            }
            if has_skip && ((g + 1) * 4) % SKIP_STRIDE == 0 {
                let soff = skip_idx * SKIP_ENTRY_BYTES;
                let s_target =
                    crate::bin_read::read_u32_le(skip_table, soff).ok_or_else(|| bad("truncated skip table entry"))?;
                let rel_byte_off = crate::bin_read::read_u32_le(skip_table, soff + 4)
                    .ok_or_else(|| bad("truncated skip table entry"))? as usize;
                if rel_byte_off > delta_payload.len() {
                    return Err(bad("skip table byte offset out of bounds"));
                }
                if s_target != prev || rel_byte_off != dpos {
                    return Err(bad("skip table entry mismatch"));
                }
                skip_idx += 1;
            }
        }
        for _ in 0..(run_len % 4) {
            let d = decode_leb128_u32(delta_payload, &mut dpos).ok_or_else(|| bad("truncated tail LEB128 delta"))?;
            prev = prev.checked_add(d).ok_or_else(|| bad("node id tail delta overflow"))?;
            if (prev as usize) >= node_count {
                return Err(bad("out-of-bounds tail node id in compressed CSR"));
            }
        }
        if dpos != delta_payload.len() {
            return Err(bad("trailing bytes inside compressed CSR run payload"));
        }

        total_arcs = total_arcs.checked_add(run_len).ok_or_else(|| bad("row arc count overflow"))?;
    }

    if let Some(exp) = expected_arcs
        && total_arcs != exp
    {
        return Err(bad("decoded compressed CSR row arc count does not match expected degree"));
    }
    Ok(total_arcs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::arc_code;

    fn decode_full_row(row_bytes: &[u8]) -> (Vec<u8>, Vec<NodeId>) {
        let mut et = Vec::new();
        let mut adj = Vec::new();
        for run in RowRuns::new(row_bytes) {
            decode_run_batches(run.delta_payload, run.run_len, |batch, _| {
                et.extend(std::iter::repeat_n(run.code, batch.len()));
                adj.extend_from_slice(batch);
                true
            });
        }
        (et, adj)
    }

    #[test]
    fn empty_singleton_and_tail_lengths_roundtrip() {
        let mut scratch = RowEncodeScratch::default();
        let mut encoded = Vec::new();

        // Empty row.
        encode_row(&[], &[], &mut scratch, &mut encoded);
        assert_eq!(encoded, Vec::<u8>::new());
        assert_eq!(RowRuns::new(&encoded).count(), 0);
        assert_eq!(validate_row(&encoded, 10, 4, Some(0)).unwrap(), 0);

        // Test every length 1..=130 across mixed 1/2/3/4-byte deltas.
        let code = arc_code(2, true);
        for len in 1..=130usize {
            let mut adj = Vec::with_capacity(len);
            let mut cur = 0u32;
            for i in 0..len {
                let delta = match i % 5 {
                    0 => 0,
                    1 => 17,
                    2 => 500,
                    3 => 70_000,
                    _ => 17_000_000,
                };
                cur = cur.saturating_add(delta);
                adj.push(cur);
            }
            let et = vec![code; len];
            encoded.clear();
            encode_row(&et, &adj, &mut scratch, &mut encoded);
            let (dec_et, dec_adj) = decode_full_row(&encoded);
            assert_eq!(dec_et, et, "etype mismatch for len={len}");
            assert_eq!(dec_adj, adj, "adj mismatch for len={len}");
            let max_id = (*adj.last().unwrap() as usize) + 1;
            assert_eq!(validate_row(&encoded, max_id, 4, Some(len)).unwrap(), len);
        }
    }

    #[test]
    fn multigraph_parallel_edges_and_mega_hub_skip_table() {
        let mut scratch = RowEncodeScratch::default();
        let mut encoded = Vec::new();

        // Build a mega-hub row with 3 runs in ascending code order:
        // - code 0 (rev = 0x00): 5 arcs
        // - code 3 (rev = 0x03): 3 arcs
        // - code 1 (fwd = 0x81): 2600 arcs with duplicates right across skip-table boundary 255/256 and 511/512!
        let c0 = arc_code(0, false);
        let c1 = arc_code(3, false);
        let c2 = arc_code(1, true);

        let mut et = Vec::new();
        let mut adj = Vec::new();

        for v in [10u32, 10, 20, 30, 40] {
            et.push(c0);
            adj.push(v);
        }

        for v in [1u32, 500_000, 1_000_000] {
            et.push(c1);
            adj.push(v);
        }

        let mut hub_targets = Vec::with_capacity(2600);
        let mut cur = 5u32;
        for i in 0..2600usize {
            if i == 256 || i == 257 || i == 512 || i == 1024 || i == 2599 {
                // delta == 0 right across skip boundaries and at the end
            } else {
                cur += u32::try_from(i % 7).unwrap() + 1;
            }
            hub_targets.push(cur);
            et.push(c2);
            adj.push(cur);
        }

        encode_row(&et, &adj, &mut scratch, &mut encoded);
        let (dec_et, dec_adj) = decode_full_row(&encoded);
        assert_eq!(dec_et, et);
        assert_eq!(dec_adj, adj);
        assert_eq!(validate_row(&encoded, 2_000_000, 4, Some(et.len())).unwrap(), et.len());

        // Verify the mega-hub run emitted a skip table and finds all targets (including duplicates across boundaries).
        let runs: Vec<_> = RowRuns::new(&encoded).collect();
        assert_eq!(runs.len(), 3);
        assert_eq!(runs[0].skip_table, b"");
        assert_eq!(runs[1].skip_table, b"");
        assert_eq!(runs[2].skip_table.len(), (2600 / SKIP_STRIDE) * SKIP_ENTRY_BYTES);

        for probe in [
            0u32,
            hub_targets[0],
            hub_targets[255], // boundary duplicate!
            hub_targets[511], // boundary duplicate!
            hub_targets[1023],
            hub_targets[2598],
            hub_targets[2599],
            hub_targets[2599] + 1,
            hub_targets[100] + 1, // absent value between elements
        ] {
            let expected: Vec<usize> =
                hub_targets.iter().enumerate().filter_map(|(idx, &v)| (v == probe).then_some(idx)).collect();
            let mut got = Vec::new();
            for_each_match_in_run(runs[2].skip_table, runs[2].delta_payload, runs[2].run_len, probe, |rel| {
                got.push(rel);
                true
            });
            assert_eq!(got, expected, "for_each_match_in_run mismatch for probe={probe}");
            assert_eq!(
                find_in_run(runs[2].skip_table, runs[2].delta_payload, runs[2].run_len, probe),
                expected.first().copied(),
                "find_in_run mismatch for probe={probe}"
            );
        }
    }

    #[test]
    fn validate_row_rejects_corrupt_inputs() {
        let mut scratch = RowEncodeScratch::default();
        let mut encoded = Vec::new();
        let et = vec![arc_code(0, true); 8];
        let adj = vec![1, 2, 3, 4, 5, 6, 7, 8];
        encode_row(&et, &adj, &mut scratch, &mut encoded);

        // Out-of-bounds node count.
        assert!(validate_row(&encoded, 8, 2, Some(8)).is_err());
        // Out-of-bounds edge type.
        assert!(validate_row(&encoded, 10, 0, Some(8)).is_err());
        // Wrong expected arc count.
        assert!(validate_row(&encoded, 10, 2, Some(7)).is_err());
        // Truncated payload.
        assert!(validate_row(&encoded[..encoded.len() - 1], 10, 2, None).is_err());
        // Duplicate/unsorted run code.
        let mut dup = encoded.clone();
        dup.extend_from_slice(&encoded);
        assert!(validate_row(&dup, 10, 2, None).is_err());

        // Corrupt skip-table entry must be rejected unconditionally (not only in Full mode).
        let hub_et = vec![arc_code(0, true); SKIP_MIN_RUN_LEN];
        let hub_adj: Vec<NodeId> = (0..u32::try_from(SKIP_MIN_RUN_LEN).unwrap()).collect();
        encoded.clear();
        encode_row(&hub_et, &hub_adj, &mut scratch, &mut encoded);
        assert_eq!(validate_row(&encoded, SKIP_MIN_RUN_LEN + 1, 2, Some(SKIP_MIN_RUN_LEN)).unwrap(), SKIP_MIN_RUN_LEN);
        // Header is: 1B raw_code + 2B run_len (1024 = 0x80 0x08) + 2B payload_bytes; skip table follows immediately.
        let mut corrupt_skip = encoded.clone();
        let mut hdr_pos = 1usize;
        let _ = decode_leb128_u64(&corrupt_skip, &mut hdr_pos).unwrap();
        let _ = decode_leb128_u64(&corrupt_skip, &mut hdr_pos).unwrap();
        corrupt_skip[hdr_pos] ^= 0xFF;
        assert!(validate_row(&corrupt_skip, SKIP_MIN_RUN_LEN + 1, 2, Some(SKIP_MIN_RUN_LEN)).is_err());
    }
}
