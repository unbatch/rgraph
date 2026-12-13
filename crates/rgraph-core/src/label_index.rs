//! Compressed Roaring-style bitpacked label index (`RGRAPH01` `SectionKind::LabelIndex`).
//!
//! Stores per-label node sets in a single contiguous zero-copy `Region<u8>` partitioned into
//! 16-bit high-key chunks (`key = node_id >> 16`, `low = (node_id & 0xFFFF) as u16`).
//! Each non-empty chunk automatically picks the smallest of three encodings:
//! - **Array** (`kind = 1`): sorted `u16` low-ids (`2 * card` bytes, used when sparse).
//! - **Bitset** (`kind = 2`): 1024 × `u64` bitmap (8192 bytes, used when dense and fragmented).
//! - **Run** (`kind = 3`): sorted `(start: u16, len_minus_1: u16)` runs (`4 * num_runs` bytes,
//!   compressing contiguous node ranges down to 4 bytes per 65,536 nodes).

use std::io::{self, ErrorKind};

use crate::bin_read::{read_u16_le, read_u32_le, read_u64_le};
use crate::graph::NodeId;
use crate::region::Region;
use crate::schema::LabelId;

const INDEX_VERSION: u32 = 1;
const HEADER_BYTES: usize = 8;
const LABEL_ENTRY_BYTES: usize = 16;
const CHUNK_HEADER_BYTES: usize = 12;
const BITSET_WORDS: usize = 1024;
const BITSET_BYTES: usize = BITSET_WORDS * 8;

const CONTAINER_ARRAY: u8 = 1;
const CONTAINER_BITSET: u8 = 2;
const CONTAINER_RUN: u8 = 3;

/// Zero-copy compressed roaring/bitpacked index mapping each [`LabelId`] to its sorted node IDs.
#[derive(Debug, Default, Clone)]
pub struct LabelIndex {
    bytes: Region<u8>,
    num_labels: usize,
    node_count: usize,
}

impl LabelIndex {
    /// Build a compressed [`LabelIndex`] from a node-aligned `labels` slice (`labels[u] == label_of(u)`).
    #[must_use]
    pub fn build(labels: &[u8]) -> Self {
        if labels.is_empty() {
            return Self::default();
        }
        let max_label = labels.iter().copied().max().unwrap_or(0) as usize;
        let num_labels = max_label + 1;

        // Single-pass chunked grouping by (label, high16).
        // Because `labels` is scanned in ascending `NodeId` order, every `low16` appended to a
        // label's active chunk is strictly ascending and each `high16` key is monotonically
        // non-decreasing — zero sorting needed!
        let mut active_key: Vec<Option<u16>> = vec![None; num_labels];
        let mut active_lows: Vec<Vec<u16>> = (0..num_labels).map(|_| Vec::new()).collect();
        let mut label_chunks: Vec<Vec<(u16, EncodedChunk)>> = (0..num_labels).map(|_| Vec::new()).collect();
        let mut cardinalities: Vec<u32> = vec![0; num_labels];

        for (idx, &lbl) in labels.iter().enumerate() {
            let l = lbl as usize;
            #[expect(clippy::cast_possible_truncation, reason = "label array length is node_count <= u32::MAX")]
            let nid = idx as NodeId;
            let hi = (nid >> 16) as u16;
            let lo = (nid & 0xFFFF) as u16;
            cardinalities[l] = cardinalities[l].saturating_add(1);
            match active_key[l] {
                Some(cur) if cur == hi => {
                    active_lows[l].push(lo);
                }
                Some(prev) => {
                    let encoded = encode_chunk(&active_lows[l]);
                    label_chunks[l].push((prev, encoded));
                    active_lows[l].clear();
                    active_lows[l].push(lo);
                    active_key[l] = Some(hi);
                }
                None => {
                    active_lows[l].push(lo);
                    active_key[l] = Some(hi);
                }
            }
        }
        for l in 0..num_labels {
            if let Some(prev) = active_key[l]
                && !active_lows[l].is_empty()
            {
                let encoded = encode_chunk(&active_lows[l]);
                label_chunks[l].push((prev, encoded));
                active_lows[l].clear();
            }
        }

        // Serialize header + per-label directory + chunk tables + container payloads.
        let dir_end = HEADER_BYTES + num_labels * LABEL_ENTRY_BYTES;
        let mut out = Vec::with_capacity(dir_end + labels.len() / 4);
        out.extend_from_slice(&INDEX_VERSION.to_le_bytes());
        #[expect(clippy::cast_possible_truncation, reason = "num_labels is bounded by 256")]
        out.extend_from_slice(&(num_labels as u32).to_le_bytes());
        // Reserve space for label directory entries.
        out.resize(dir_end, 0);

        for l in 0..num_labels {
            let chunks = &label_chunks[l];
            let card = cardinalities[l];
            #[expect(clippy::cast_possible_truncation, reason = "16-bit chunk count is bounded by 65_536")]
            let num_chunks = chunks.len() as u32;
            let chunks_offset = if chunks.is_empty() {
                0u64
            } else {
                // Align each label block to 8 bytes for fast word reads.
                let pad = (8 - (out.len() % 8)) % 8;
                out.resize(out.len() + pad, 0);
                out.len() as u64
            };
            let entry_base = HEADER_BYTES + l * LABEL_ENTRY_BYTES;
            out[entry_base..entry_base + 4].copy_from_slice(&card.to_le_bytes());
            out[entry_base + 4..entry_base + 8].copy_from_slice(&num_chunks.to_le_bytes());
            out[entry_base + 8..entry_base + 16].copy_from_slice(&chunks_offset.to_le_bytes());

            if chunks.is_empty() {
                continue;
            }
            let block_start = out.len();
            let header_table_bytes = chunks.len() * CHUNK_HEADER_BYTES;
            out.resize(block_start + header_table_bytes, 0);

            for (ci, (key, chunk)) in chunks.iter().enumerate() {
                // Align Bitset payloads to 8 bytes, Array/Run payloads to 2 bytes.
                let align = if chunk.kind == CONTAINER_BITSET { 8 } else { 2 };
                let rem = out.len() % align;
                if rem != 0 {
                    out.resize(out.len() + (align - rem), 0);
                }
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "single-label roaring block fits in u32 relative offset (<= 512 MiB for 2^32 nodes)"
                )]
                let rel_off = (out.len() - block_start) as u32;
                let ch_base = block_start + ci * CHUNK_HEADER_BYTES;
                out[ch_base..ch_base + 2].copy_from_slice(&key.to_le_bytes());
                out[ch_base + 2] = chunk.kind;
                out[ch_base + 3] = 0;
                out[ch_base + 4..ch_base + 6].copy_from_slice(&chunk.param.to_le_bytes());
                out[ch_base + 6..ch_base + 8].copy_from_slice(&0u16.to_le_bytes());
                out[ch_base + 8..ch_base + 12].copy_from_slice(&rel_off.to_le_bytes());
                out.extend_from_slice(&chunk.payload);
            }
        }

        Self { bytes: out.into(), num_labels, node_count: labels.len() }
    }

    /// Create an incremental chunked builder that holds at most one 65,536-node chunk in RAM.
    #[must_use]
    pub fn streaming_builder() -> StreamingLabelIndexBuilder {
        StreamingLabelIndexBuilder::new()
    }

    /// Wrap and validate a zero-copy `Region<u8>` loaded from an `RGRAPH01` snapshot.
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::InvalidData` if the label index header, directory, chunk tables,
    /// or (when `verify` is true) container payloads are malformed or out of bounds.
    pub fn from_region(bytes: Region<u8>, node_count: usize, verify: bool) -> io::Result<Self> {
        if bytes.is_empty() {
            return Ok(Self::default());
        }
        let bad = |msg: &str| io::Error::new(ErrorKind::InvalidData, format!("label_index: {msg}"));
        if bytes.len() < HEADER_BYTES {
            return Err(bad("truncated header"));
        }
        let version = read_u32_le(&bytes, 0).ok_or_else(|| bad("truncated header"))?;
        if version != INDEX_VERSION {
            return Err(io::Error::new(ErrorKind::InvalidData, format!("label_index: unsupported version {version}")));
        }
        let num_labels = read_u32_le(&bytes, 4).ok_or_else(|| bad("truncated header"))? as usize;
        if num_labels > 256 {
            return Err(bad("num_labels exceeds 256"));
        }
        let dir_end = HEADER_BYTES + num_labels * LABEL_ENTRY_BYTES;
        if dir_end > bytes.len() {
            return Err(bad("truncated label directory"));
        }

        for l in 0..num_labels {
            let entry_base = HEADER_BYTES + l * LABEL_ENTRY_BYTES;
            let expected_card = read_u32_le(&bytes, entry_base).ok_or_else(|| bad("truncated label directory"))?;
            let num_chunks =
                read_u32_le(&bytes, entry_base + 4).ok_or_else(|| bad("truncated label directory"))? as usize;
            let chunks_off =
                usize::try_from(read_u64_le(&bytes, entry_base + 8).ok_or_else(|| bad("truncated label directory"))?)
                    .map_err(|_| bad("chunks_offset exceeds usize"))?;

            if num_chunks == 0 {
                if verify && expected_card != 0 {
                    return Err(bad("non-zero cardinality with zero chunks"));
                }
                continue;
            }
            if num_chunks > 65_536 {
                return Err(bad("num_chunks exceeds 65536"));
            }
            if chunks_off < dir_end || chunks_off > bytes.len() {
                return Err(bad("chunks_offset out of bounds"));
            }
            let table_bytes =
                num_chunks.checked_mul(CHUNK_HEADER_BYTES).ok_or_else(|| bad("chunk table size overflow"))?;
            let table_end = chunks_off.checked_add(table_bytes).ok_or_else(|| bad("chunk table overflow"))?;
            if table_end > bytes.len() {
                return Err(bad("truncated chunk header table"));
            }

            let mut prev_key: Option<u16> = None;
            let mut total_card = 0u64;
            for ci in 0..num_chunks {
                let ch_base = chunks_off + ci * CHUNK_HEADER_BYTES;
                let key = read_u16_le(&bytes, ch_base).ok_or_else(|| bad("truncated chunk header"))?;
                let kind = *bytes.get(ch_base + 2).ok_or_else(|| bad("truncated chunk header"))?;
                let param = read_u16_le(&bytes, ch_base + 4).ok_or_else(|| bad("truncated chunk header"))?;
                let rel_off = read_u32_le(&bytes, ch_base + 8).ok_or_else(|| bad("truncated chunk header"))? as usize;
                if let Some(pk) = prev_key
                    && key <= pk
                {
                    return Err(bad("chunk keys are not strictly ascending"));
                }
                prev_key = Some(key);

                let data_start = chunks_off.checked_add(rel_off).ok_or_else(|| bad("chunk data offset overflow"))?;
                if data_start < table_end || data_start > bytes.len() {
                    return Err(bad("chunk data offset out of bounds"));
                }
                let payload_len = match kind {
                    CONTAINER_ARRAY => (usize::from(param) + 1) * 2,
                    CONTAINER_BITSET => BITSET_BYTES,
                    CONTAINER_RUN => (usize::from(param) + 1) * 4,
                    _ => return Err(bad("invalid container kind")),
                };
                let data_end = data_start.checked_add(payload_len).ok_or_else(|| bad("chunk payload overflow"))?;
                if data_end > bytes.len() {
                    return Err(bad("chunk payload extends past section end"));
                }
                let base_hi = u32::from(key) << 16;
                if (base_hi as usize) >= node_count {
                    return Err(bad("chunk high key exceeds node_count"));
                }
                if verify {
                    let payload = &bytes[data_start..data_end];
                    let chunk_card = verify_chunk_payload(kind, param, base_hi, payload, node_count)?;
                    total_card += u64::from(chunk_card);
                }
            }
            if verify && total_card != u64::from(expected_card) {
                return Err(bad("label cardinality mismatch"));
            }
        }

        Ok(Self { bytes, num_labels, node_count })
    }

    /// Wrap a zero-copy `Region<u8>` validating only the 8-byte header and `num_labels * 16 B`
    /// label directory in `O(num_labels)` time (skipping the chunk header loop for `<1 ms` open).
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::InvalidData` if the header or label directory is truncated or invalid.
    pub fn from_region_header_only(bytes: Region<u8>, node_count: usize) -> io::Result<Self> {
        if bytes.is_empty() {
            return Ok(Self::default());
        }
        let bad = |msg: &str| io::Error::new(ErrorKind::InvalidData, format!("label_index: {msg}"));
        if bytes.len() < HEADER_BYTES {
            return Err(bad("truncated header"));
        }
        let version = read_u32_le(&bytes, 0).ok_or_else(|| bad("truncated header"))?;
        if version != INDEX_VERSION {
            return Err(io::Error::new(ErrorKind::InvalidData, format!("label_index: unsupported version {version}")));
        }
        let num_labels = read_u32_le(&bytes, 4).ok_or_else(|| bad("truncated header"))? as usize;
        if num_labels > 256 {
            return Err(bad("num_labels exceeds 256"));
        }
        let dir_end = HEADER_BYTES + num_labels * LABEL_ENTRY_BYTES;
        if dir_end > bytes.len() {
            return Err(bad("truncated label directory"));
        }
        for l in 0..num_labels {
            let entry_base = HEADER_BYTES + l * LABEL_ENTRY_BYTES;
            let num_chunks =
                read_u32_le(&bytes, entry_base + 4).ok_or_else(|| bad("truncated label directory"))? as usize;
            if num_chunks == 0 {
                continue;
            }
            if num_chunks > 65_536 {
                return Err(bad("num_chunks exceeds 65536"));
            }
            let chunks_off =
                usize::try_from(read_u64_le(&bytes, entry_base + 8).ok_or_else(|| bad("truncated label directory"))?)
                    .map_err(|_| bad("chunks_offset exceeds usize"))?;
            if chunks_off < dir_end || chunks_off > bytes.len() {
                return Err(bad("chunks_offset out of bounds"));
            }
            let table_bytes =
                num_chunks.checked_mul(CHUNK_HEADER_BYTES).ok_or_else(|| bad("chunk table size overflow"))?;
            let table_end = chunks_off.checked_add(table_bytes).ok_or_else(|| bad("chunk table overflow"))?;
            if table_end > bytes.len() {
                return Err(bad("truncated chunk header table"));
            }
        }
        Ok(Self { bytes, num_labels, node_count })
    }

    /// Returns `true` when no compressed label index is present (e.g. snapshots built with `write_label_index = false`).
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// Raw serialized bytes of the compressed index.
    #[must_use]
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    #[must_use]
    #[inline]
    pub fn byte_len(&self) -> usize {
        self.bytes.byte_len()
    }

    #[must_use]
    #[inline]
    pub fn owned_bytes(&self) -> usize {
        self.bytes.owned_bytes()
    }

    pub fn advise_random(&self) {
        self.bytes.advise_random();
    }

    /// Prefault only the tiny header + per-label directory (`<= 4 KiB`) into page cache.
    pub fn prefault_header(&self) {
        if self.bytes.is_empty() {
            return;
        }
        let dir_end = (HEADER_BYTES + self.num_labels * LABEL_ENTRY_BYTES).min(self.bytes.len());
        let _ = crate::region::prefault(&self.bytes[..dir_end]);
    }

    fn label_dir(&self, label: LabelId) -> Option<(u32, usize, usize)> {
        let l = label as usize;
        if l >= self.num_labels || self.bytes.is_empty() {
            return None;
        }
        let base = HEADER_BYTES.checked_add(l.checked_mul(LABEL_ENTRY_BYTES)?)?;
        let card = read_u32_le(&self.bytes, base)?;
        let num_chunks = read_u32_le(&self.bytes, base + 4)? as usize;
        let chunks_off = usize::try_from(read_u64_le(&self.bytes, base + 8)?).ok()?;
        Some((card, num_chunks, chunks_off))
    }

    /// Exact number of nodes carrying `label` in `O(1)`.
    #[must_use]
    #[inline]
    pub fn label_count(&self, label: LabelId) -> u32 {
        self.label_dir(label).map_or(0, |(card, _, _)| card)
    }

    /// Test whether `node` has `label` in `O(log chunks + log container)`.
    #[must_use]
    pub fn contains(&self, label: LabelId, node: NodeId) -> bool {
        if (node as usize) >= self.node_count {
            return false;
        }
        let Some((_, num_chunks, chunks_off)) = self.label_dir(label) else {
            return false;
        };
        if num_chunks == 0 {
            return false;
        }
        let target_key = (node >> 16) as u16;
        let target_lo = (node & 0xFFFF) as u16;

        // Binary search chunk table by `key`.
        let mut lo = 0usize;
        let mut hi = num_chunks;
        let mut found = None;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let Some(ch_base) = mid.checked_mul(CHUNK_HEADER_BYTES).and_then(|off| chunks_off.checked_add(off)) else {
                return false;
            };
            let Some(k) = read_u16_le(&self.bytes, ch_base) else {
                return false;
            };
            match k.cmp(&target_key) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => {
                    found = Some(ch_base);
                    break;
                }
            }
        }
        let Some(ch_base) = found else {
            return false;
        };
        let Some(&kind) = self.bytes.get(ch_base + 2) else {
            return false;
        };
        let Some(param) = read_u16_le(&self.bytes, ch_base + 4) else {
            return false;
        };
        let Some(rel_off) = read_u32_le(&self.bytes, ch_base + 8) else {
            return false;
        };
        let Some(data_start) = chunks_off.checked_add(rel_off as usize) else {
            return false;
        };
        container_contains(&self.bytes, kind, param, data_start, target_lo)
    }

    /// Zero-allocation streaming iterator over all [`NodeId`]s with `label` in ascending order.
    #[must_use]
    pub fn iter_label(&self, label: LabelId) -> LabelNodesIter<'_> {
        let Some((_, num_chunks, chunks_off)) = self.label_dir(label) else {
            return LabelNodesIter::empty();
        };
        if num_chunks == 0 {
            return LabelNodesIter::empty();
        }
        let mut iter = LabelNodesIter {
            bytes: &self.bytes,
            chunks_off,
            num_chunks,
            chunk_idx: 0,
            node_count: self.node_count,
            state: ChunkIterState::Done,
        };
        iter.load_next_chunk();
        iter
    }
}

struct EncodedChunk {
    kind: u8,
    param: u16,
    payload: Vec<u8>,
}

/// Incremental [`LabelIndex`] builder that buffers at most one 65,536-node chunk (`<= 128 KiB`)
/// in RAM at a time, flushing each completed 16-bit high-key chunk into its compressed container.
///
/// Produces byte-for-byte identical output to [`LabelIndex::build`].
pub struct StreamingLabelIndexBuilder {
    active_hi: u16,
    active_lows: Vec<Vec<u16>>,
    label_chunks: Vec<Vec<(u16, EncodedChunk)>>,
    cardinalities: Vec<u32>,
    node_count: usize,
}

impl std::fmt::Debug for StreamingLabelIndexBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamingLabelIndexBuilder")
            .field("node_count", &self.node_count)
            .field("num_labels", &self.cardinalities.len())
            .finish_non_exhaustive()
    }
}

impl Default for StreamingLabelIndexBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamingLabelIndexBuilder {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            active_hi: 0,
            active_lows: Vec::new(),
            label_chunks: Vec::new(),
            cardinalities: Vec::new(),
            node_count: 0,
        }
    }

    #[inline]
    fn ensure_label(&mut self, l: usize) {
        if l >= self.cardinalities.len() {
            let new_len = l + 1;
            self.active_lows.resize_with(new_len, Vec::new);
            self.label_chunks.resize_with(new_len, Vec::new);
            self.cardinalities.resize(new_len, 0);
        }
    }

    fn flush_active_chunk(&mut self) {
        let hi = self.active_hi;
        for l in 0..self.active_lows.len() {
            if !self.active_lows[l].is_empty() {
                let encoded = encode_chunk(&self.active_lows[l]);
                self.label_chunks[l].push((hi, encoded));
                self.active_lows[l].clear();
            }
        }
    }

    /// Push the next node's [`LabelId`] in ascending `NodeId` order (`0, 1, 2, ...`).
    #[inline]
    pub fn push(&mut self, lbl: LabelId) {
        #[expect(clippy::cast_possible_truncation, reason = "streamed node count is bounded by NodeId (u32::MAX)")]
        let nid = self.node_count as NodeId;
        let hi = (nid >> 16) as u16;
        let lo = (nid & 0xFFFF) as u16;
        if self.node_count > 0 && hi != self.active_hi {
            self.flush_active_chunk();
            self.active_hi = hi;
        }
        let l = lbl as usize;
        self.ensure_label(l);
        self.cardinalities[l] = self.cardinalities[l].saturating_add(1);
        self.active_lows[l].push(lo);
        self.node_count += 1;
    }

    /// Finalize and serialize the compressed [`LabelIndex`].
    #[must_use]
    pub fn finish(mut self) -> LabelIndex {
        if self.node_count == 0 {
            return LabelIndex::default();
        }
        self.flush_active_chunk();
        let num_labels = self.cardinalities.len();
        let dir_end = HEADER_BYTES + num_labels * LABEL_ENTRY_BYTES;
        let mut out = Vec::with_capacity(dir_end + 1024);
        out.extend_from_slice(&INDEX_VERSION.to_le_bytes());
        #[expect(clippy::cast_possible_truncation, reason = "num_labels is bounded by 256")]
        out.extend_from_slice(&(num_labels as u32).to_le_bytes());
        out.resize(dir_end, 0);

        for l in 0..num_labels {
            let chunks = &self.label_chunks[l];
            let card = self.cardinalities[l];
            #[expect(clippy::cast_possible_truncation, reason = "16-bit chunk count is bounded by 65_536")]
            let num_chunks = chunks.len() as u32;
            let chunks_offset = if chunks.is_empty() {
                0u64
            } else {
                let pad = (8 - (out.len() % 8)) % 8;
                out.resize(out.len() + pad, 0);
                out.len() as u64
            };
            let entry_base = HEADER_BYTES + l * LABEL_ENTRY_BYTES;
            out[entry_base..entry_base + 4].copy_from_slice(&card.to_le_bytes());
            out[entry_base + 4..entry_base + 8].copy_from_slice(&num_chunks.to_le_bytes());
            out[entry_base + 8..entry_base + 16].copy_from_slice(&chunks_offset.to_le_bytes());

            if chunks.is_empty() {
                continue;
            }
            let block_start = out.len();
            let header_table_bytes = chunks.len() * CHUNK_HEADER_BYTES;
            out.resize(block_start + header_table_bytes, 0);

            for (ci, (key, chunk)) in chunks.iter().enumerate() {
                let align = if chunk.kind == CONTAINER_BITSET { 8 } else { 2 };
                let rem = out.len() % align;
                if rem != 0 {
                    out.resize(out.len() + (align - rem), 0);
                }
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "single-label roaring block fits in u32 relative offset (<= 512 MiB for 2^32 nodes)"
                )]
                let rel_off = (out.len() - block_start) as u32;
                let ch_base = block_start + ci * CHUNK_HEADER_BYTES;
                out[ch_base..ch_base + 2].copy_from_slice(&key.to_le_bytes());
                out[ch_base + 2] = chunk.kind;
                out[ch_base + 3] = 0;
                out[ch_base + 4..ch_base + 6].copy_from_slice(&chunk.param.to_le_bytes());
                out[ch_base + 6..ch_base + 8].copy_from_slice(&0u16.to_le_bytes());
                out[ch_base + 8..ch_base + 12].copy_from_slice(&rel_off.to_le_bytes());
                out.extend_from_slice(&chunk.payload);
            }
        }

        LabelIndex { bytes: out.into(), num_labels, node_count: self.node_count }
    }
}

fn encode_chunk(lows: &[u16]) -> EncodedChunk {
    debug_assert_ne!(lows, []);
    let card = lows.len();

    // Count contiguous runs in O(card).
    let mut num_runs = 1usize;
    for w in lows.windows(2) {
        if u32::from(w[0]) + 1 != u32::from(w[1]) {
            num_runs += 1;
        }
    }

    let array_bytes = card * 2;
    let run_bytes = num_runs * 4;

    if run_bytes < array_bytes && run_bytes < BITSET_BYTES {
        let mut payload = Vec::with_capacity(run_bytes);
        let mut start = lows[0];
        let mut prev = lows[0];
        for &v in &lows[1..] {
            if u32::from(prev) + 1 == u32::from(v) {
                prev = v;
            } else {
                payload.extend_from_slice(&start.to_le_bytes());
                payload.extend_from_slice(&(prev - start).to_le_bytes());
                start = v;
                prev = v;
            }
        }
        payload.extend_from_slice(&start.to_le_bytes());
        payload.extend_from_slice(&(prev - start).to_le_bytes());
        EncodedChunk { kind: CONTAINER_RUN, param: u16::try_from(num_runs - 1).unwrap_or(u16::MAX), payload }
    } else if array_bytes <= BITSET_BYTES {
        let mut payload = Vec::with_capacity(array_bytes);
        for &v in lows {
            payload.extend_from_slice(&v.to_le_bytes());
        }
        EncodedChunk { kind: CONTAINER_ARRAY, param: u16::try_from(card - 1).unwrap_or(u16::MAX), payload }
    } else {
        let mut words = [0u64; BITSET_WORDS];
        for &v in lows {
            words[(v >> 6) as usize] |= 1u64 << (v & 63);
        }
        let mut payload = Vec::with_capacity(BITSET_BYTES);
        for w in words {
            payload.extend_from_slice(&w.to_le_bytes());
        }
        EncodedChunk { kind: CONTAINER_BITSET, param: u16::try_from(card - 1).unwrap_or(u16::MAX), payload }
    }
}

fn container_contains(bytes: &[u8], kind: u8, param: u16, data_start: usize, target_lo: u16) -> bool {
    match kind {
        CONTAINER_ARRAY => {
            let count = usize::from(param) + 1;
            let Some(data_end) = count.checked_mul(2).and_then(|len| data_start.checked_add(len)) else {
                return false;
            };
            let Some(slice) = bytes.get(data_start..data_end) else {
                return false;
            };
            let mut l = 0usize;
            let mut r = count;
            while l < r {
                let m = l + (r - l) / 2;
                let v = u16::from_le_bytes([slice[m * 2], slice[m * 2 + 1]]);
                match v.cmp(&target_lo) {
                    std::cmp::Ordering::Less => l = m + 1,
                    std::cmp::Ordering::Greater => r = m,
                    std::cmp::Ordering::Equal => return true,
                }
            }
            false
        }
        CONTAINER_BITSET => {
            let word_idx = (target_lo >> 6) as usize;
            let bit = target_lo & 63;
            let Some(off) = data_start.checked_add(word_idx * 8) else {
                return false;
            };
            let Some(word) = read_u64_le(bytes, off) else {
                return false;
            };
            (word & (1u64 << bit)) != 0
        }
        CONTAINER_RUN => {
            let num_runs = usize::from(param) + 1;
            let Some(data_end) = num_runs.checked_mul(4).and_then(|len| data_start.checked_add(len)) else {
                return false;
            };
            let Some(slice) = bytes.get(data_start..data_end) else {
                return false;
            };
            let mut l = 0usize;
            let mut r = num_runs;
            while l < r {
                let m = l + (r - l) / 2;
                let start = u16::from_le_bytes([slice[m * 4], slice[m * 4 + 1]]);
                let len_m1 = u16::from_le_bytes([slice[m * 4 + 2], slice[m * 4 + 3]]);
                let end = start.saturating_add(len_m1);
                if target_lo < start {
                    r = m;
                } else if target_lo > end {
                    l = m + 1;
                } else {
                    return true;
                }
            }
            false
        }
        _ => false,
    }
}

fn verify_chunk_payload(kind: u8, param: u16, base_hi: u32, payload: &[u8], node_count: usize) -> io::Result<u32> {
    let bad = |msg: &str| io::Error::new(ErrorKind::InvalidData, format!("label_index: {msg}"));
    match kind {
        CONTAINER_ARRAY => {
            let count = usize::from(param) + 1;
            let mut prev: Option<u16> = None;
            for i in 0..count {
                let v = u16::from_le_bytes([payload[i * 2], payload[i * 2 + 1]]);
                if let Some(p) = prev
                    && v <= p
                {
                    return Err(bad("unsorted array container"));
                }
                prev = Some(v);
                if (base_hi | u32::from(v)) as usize >= node_count {
                    return Err(bad("node id out of bounds in array container"));
                }
            }
            Ok(u32::from(param) + 1)
        }
        CONTAINER_BITSET => {
            let expected = u32::from(param) + 1;
            let mut pop = 0u32;
            for wi in 0..BITSET_WORDS {
                let word = read_u64_le(payload, wi * 8).ok_or_else(|| bad("truncated bitset container"))?;
                if word != 0 {
                    pop += word.count_ones();
                    let highest_bit = word.ilog2();
                    let max_lo = u32::try_from(wi).unwrap_or(0) * 64 + highest_bit;
                    if (base_hi | max_lo) as usize >= node_count {
                        return Err(bad("node id out of bounds in bitset container"));
                    }
                }
            }
            if pop != expected {
                return Err(bad("bitset popcount mismatch"));
            }
            Ok(pop)
        }
        CONTAINER_RUN => {
            let num_runs = usize::from(param) + 1;
            let mut prev_end: Option<u32> = None;
            let mut card = 0u32;
            for i in 0..num_runs {
                let start = u16::from_le_bytes([payload[i * 4], payload[i * 4 + 1]]);
                let len_m1 = u16::from_le_bytes([payload[i * 4 + 2], payload[i * 4 + 3]]);
                let end = u32::from(start) + u32::from(len_m1);
                if end > 0xFFFF {
                    return Err(bad("run overflows 16-bit chunk"));
                }
                if let Some(pe) = prev_end
                    && u32::from(start) <= pe
                {
                    return Err(bad("overlapping or unsorted run container"));
                }
                if (base_hi | end) as usize >= node_count {
                    return Err(bad("node id out of bounds in run container"));
                }
                prev_end = Some(end);
                card += u32::from(len_m1) + 1;
            }
            Ok(card)
        }
        _ => Err(bad("invalid container kind")),
    }
}

enum ChunkIterState {
    Done,
    Array { base_hi: u32, data_start: usize, pos: usize, count: usize },
    Bitset { base_hi: u32, data_start: usize, word_idx: usize, cur_word: u64 },
    Run { base_hi: u32, data_start: usize, run_idx: usize, num_runs: usize, cur_val: u32, cur_end: u32 },
}

/// Zero-allocation iterator over [`NodeId`]s belonging to one label in a [`LabelIndex`].
pub struct LabelNodesIter<'a> {
    bytes: &'a [u8],
    chunks_off: usize,
    num_chunks: usize,
    chunk_idx: usize,
    node_count: usize,
    state: ChunkIterState,
}

impl std::fmt::Debug for LabelNodesIter<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LabelNodesIter")
            .field("chunk_idx", &self.chunk_idx)
            .field("num_chunks", &self.num_chunks)
            .finish_non_exhaustive()
    }
}

impl LabelNodesIter<'_> {
    const fn empty() -> Self {
        Self { bytes: &[], chunks_off: 0, num_chunks: 0, chunk_idx: 0, node_count: 0, state: ChunkIterState::Done }
    }

    fn load_next_chunk(&mut self) {
        if self.chunk_idx >= self.num_chunks {
            self.state = ChunkIterState::Done;
            return;
        }
        let Some(ch_base) =
            self.chunk_idx.checked_mul(CHUNK_HEADER_BYTES).and_then(|off| self.chunks_off.checked_add(off))
        else {
            self.state = ChunkIterState::Done;
            return;
        };
        self.chunk_idx += 1;
        let Some(key) = read_u16_le(self.bytes, ch_base) else {
            self.state = ChunkIterState::Done;
            return;
        };
        let Some(&kind) = self.bytes.get(ch_base + 2) else {
            self.state = ChunkIterState::Done;
            return;
        };
        let Some(param) = read_u16_le(self.bytes, ch_base + 4) else {
            self.state = ChunkIterState::Done;
            return;
        };
        let Some(rel_off) = read_u32_le(self.bytes, ch_base + 8) else {
            self.state = ChunkIterState::Done;
            return;
        };
        let base_hi = u32::from(key) << 16;
        let Some(data_start) = self.chunks_off.checked_add(rel_off as usize) else {
            self.state = ChunkIterState::Done;
            return;
        };

        self.state = match kind {
            CONTAINER_ARRAY => {
                let count = usize::from(param) + 1;
                let Some(data_end) = count.checked_mul(2).and_then(|len| data_start.checked_add(len)) else {
                    self.state = ChunkIterState::Done;
                    return;
                };
                if data_end > self.bytes.len() {
                    ChunkIterState::Done
                } else {
                    ChunkIterState::Array { base_hi, data_start, pos: 0, count }
                }
            }
            CONTAINER_BITSET => {
                let Some(data_end) = data_start.checked_add(BITSET_BYTES) else {
                    self.state = ChunkIterState::Done;
                    return;
                };
                if data_end > self.bytes.len() {
                    ChunkIterState::Done
                } else if let Some(first_word) = read_u64_le(self.bytes, data_start) {
                    ChunkIterState::Bitset { base_hi, data_start, word_idx: 0, cur_word: first_word }
                } else {
                    ChunkIterState::Done
                }
            }
            CONTAINER_RUN => {
                let num_runs = usize::from(param) + 1;
                let Some(data_end) = num_runs.checked_mul(4).and_then(|len| data_start.checked_add(len)) else {
                    self.state = ChunkIterState::Done;
                    return;
                };
                if data_end > self.bytes.len() {
                    ChunkIterState::Done
                } else if let (Some(start), Some(len_m1)) =
                    (read_u16_le(self.bytes, data_start), read_u16_le(self.bytes, data_start + 2))
                {
                    ChunkIterState::Run {
                        base_hi,
                        data_start,
                        run_idx: 0,
                        num_runs,
                        cur_val: u32::from(start),
                        cur_end: (u32::from(start) + u32::from(len_m1)).min(0xFFFF),
                    }
                } else {
                    ChunkIterState::Done
                }
            }
            _ => ChunkIterState::Done,
        };
    }
}

impl Iterator for LabelNodesIter<'_> {
    type Item = NodeId;

    #[inline]
    fn next(&mut self) -> Option<NodeId> {
        loop {
            match &mut self.state {
                ChunkIterState::Done => return None,
                ChunkIterState::Array { base_hi, data_start, pos, count } => {
                    if *pos < *count {
                        let off = *data_start + *pos * 2;
                        let Some(lo) = read_u16_le(self.bytes, off) else {
                            self.state = ChunkIterState::Done;
                            return None;
                        };
                        *pos += 1;
                        let nid = *base_hi | u32::from(lo);
                        if (nid as usize) < self.node_count {
                            return Some(nid);
                        }
                        continue;
                    }
                    self.load_next_chunk();
                }
                ChunkIterState::Bitset { base_hi: _, data_start, word_idx, cur_word } => {
                    while *cur_word == 0 {
                        *word_idx += 1;
                        if *word_idx >= BITSET_WORDS {
                            self.load_next_chunk();
                            break;
                        }
                        let off = *data_start + *word_idx * 8;
                        let Some(next_word) = read_u64_le(self.bytes, off) else {
                            self.state = ChunkIterState::Done;
                            return None;
                        };
                        *cur_word = next_word;
                    }
                    if let ChunkIterState::Bitset { base_hi, word_idx, cur_word, .. } = &mut self.state
                        && *cur_word != 0
                    {
                        let tz = cur_word.trailing_zeros();
                        *cur_word &= *cur_word - 1;
                        let lo = u32::try_from(*word_idx).unwrap_or(0) * 64 + tz;
                        let nid = *base_hi | lo;
                        if (nid as usize) < self.node_count {
                            return Some(nid);
                        }
                    }
                }
                ChunkIterState::Run { base_hi, data_start, run_idx, num_runs, cur_val, cur_end } => {
                    if *cur_val <= *cur_end {
                        let v = *base_hi | *cur_val;
                        *cur_val += 1;
                        if (v as usize) < self.node_count {
                            return Some(v);
                        }
                        continue;
                    }
                    *run_idx += 1;
                    if *run_idx < *num_runs {
                        let off = *data_start + *run_idx * 4;
                        let (Some(start), Some(len_m1)) =
                            (read_u16_le(self.bytes, off), read_u16_le(self.bytes, off + 2))
                        else {
                            self.state = ChunkIterState::Done;
                            return None;
                        };
                        *cur_val = u32::from(start);
                        *cur_end = (u32::from(start) + u32::from(len_m1)).min(0xFFFF);
                    } else {
                        self.load_next_chunk();
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn array_run_and_bitset_containers_roundtrip_and_compress() {
        // Construct > 131_072 nodes exercising all 3 container types across multiple 16-bit chunks:
        // - Label 1: contiguous run of 70_000 nodes (Run container across 2 chunks -> tiny!)
        // - Label 2: alternating every 2nd node in chunk 0 (32_768 nodes, 32_768 runs -> Bitset container!)
        // - Label 3: sparse 50 nodes scattered across 3 chunks (Array container!)
        let n = 150_000usize;
        let mut labels = vec![0u8; n];
        for (i, slot) in labels.iter_mut().enumerate().take(65_536) {
            if i % 2 == 1 {
                *slot = 2;
            }
        }
        for slot in labels.iter_mut().take(140_000).skip(70_000) {
            *slot = 1;
        }
        let sparse_ids = [10usize, 1000, 65_535, 65_536, 99_999, 149_999];
        for &id in &sparse_ids {
            labels[id] = 3;
        }

        let idx = LabelIndex::build(&labels);
        assert!(!idx.is_empty());
        // Must compress drastically smaller than raw 150k bytes.
        assert!(idx.byte_len() < 40_000, "expected strong compression, got {} bytes", idx.byte_len());

        // Verify via from_region roundtrip.
        let verified = LabelIndex::from_region(idx.as_bytes().to_vec().into(), n, true).expect("verify");

        for lbl in 0u8..=3 {
            let expected: Vec<NodeId> = labels
                .iter()
                .enumerate()
                .filter_map(|(i, &l)| (l == lbl).then_some(u32::try_from(i).unwrap()))
                .collect();
            assert_eq!(verified.label_count(lbl) as usize, expected.len(), "count for label {lbl}");
            let got: Vec<NodeId> = verified.iter_label(lbl).collect();
            assert_eq!(got, expected, "iter for label {lbl}");
            for &id in expected.iter().take(25) {
                assert!(verified.contains(lbl, id));
            }
            if let Some(&first) = expected.first() {
                assert!(!verified.contains(lbl.wrapping_add(1) % 4, first));
            }
        }
        assert_eq!(verified.label_count(99), 0);
        assert_eq!(verified.iter_label(99).count(), 0);
        assert!(!verified.contains(99, 0));
    }

    #[test]
    fn corrupt_label_index_rejected_on_verify() {
        let labels = vec![1u8; 100];
        let idx = LabelIndex::build(&labels);
        let mut raw = idx.as_bytes().to_vec();
        // Corrupt cardinality in label 1 entry (offset = 8 + 16 = 24).
        raw[24..28].copy_from_slice(&999u32.to_le_bytes());
        assert!(LabelIndex::from_region(raw.into(), 100, true).is_err());

        // Reject node id >= node_count.
        assert!(LabelIndex::from_region(idx.as_bytes().to_vec().into(), 50, true).is_err());
    }

    #[test]
    fn unverified_corrupt_run_and_oob_ids_never_yield_oob_or_panic() {
        let labels = vec![1u8; 100];
        let idx = LabelIndex::build(&labels);
        let mut raw = idx.as_bytes().to_vec();
        // Corrupt the Run container payload to start=65535, len_m1=65535 (would overflow 16-bit chunk!).
        let chunks_off = usize::try_from(u64::from_le_bytes(raw[32..40].try_into().unwrap())).unwrap();
        let rel_off = u32::from_le_bytes(raw[chunks_off + 8..chunks_off + 12].try_into().unwrap()) as usize;
        let payload = chunks_off + rel_off;
        raw[payload..payload + 2].copy_from_slice(&u16::MAX.to_le_bytes());
        raw[payload + 2..payload + 4].copy_from_slice(&u16::MAX.to_le_bytes());

        // Strict verify rejects it.
        assert!(LabelIndex::from_region(raw.clone().into(), 100, true).is_err());
        // Unverified open never panics and never yields out-of-bounds node IDs.
        let unverified = LabelIndex::from_region(raw.into(), 100, false).expect("unverified open");
        for id in unverified.iter_label(1) {
            assert!((id as usize) < 100, "yielded out-of-bounds id {id}");
        }
        assert!(!unverified.contains(1, 100));
        assert!(!unverified.contains(1, 65_535));
    }

    #[test]
    fn streaming_label_index_matches_batch_build_byte_for_byte() {
        let n = 150_000usize;
        let mut labels = vec![0u8; n];
        for (i, slot) in labels.iter_mut().enumerate().take(65_536) {
            if i % 2 == 1 {
                *slot = 2;
            }
        }
        for slot in labels.iter_mut().take(140_000).skip(70_000) {
            *slot = 1;
        }
        for &id in &[10usize, 1000, 65_535, 65_536, 99_999, 149_999] {
            labels[id] = 3;
        }

        let batch = LabelIndex::build(&labels);
        let mut streaming = StreamingLabelIndexBuilder::new();
        for &l in &labels {
            streaming.push(l);
        }
        let built = streaming.finish();
        assert_eq!(built.as_bytes(), batch.as_bytes());

        // Empty case.
        assert!(StreamingLabelIndexBuilder::new().finish().is_empty());
    }

    #[test]
    fn header_only_corrupted_chunk_offsets_and_params_never_panic() {
        let labels = vec![1u8; 100];
        let idx = LabelIndex::build(&labels);
        let base_raw = idx.as_bytes().to_vec();
        let chunks_off = usize::try_from(read_u64_le(&base_raw, 32).expect("chunks_off")).unwrap();

        // 1. Out-of-bounds rel_off in chunk header.
        let mut bad_rel = base_raw.clone();
        bad_rel[chunks_off + 8..chunks_off + 12].copy_from_slice(&u32::MAX.to_le_bytes());
        let li = LabelIndex::from_region_header_only(bad_rel.into(), 100).expect("header-only open");
        assert!(!li.contains(1, 0));
        assert_eq!(li.iter_label(1).count(), 0);

        // 2. Oversized param for Array / Run / Bitset containers exceeding buffer end.
        for kind in [CONTAINER_ARRAY, CONTAINER_BITSET, CONTAINER_RUN] {
            let mut bad_param = base_raw.clone();
            bad_param[chunks_off + 2] = kind;
            bad_param[chunks_off + 4..chunks_off + 6].copy_from_slice(&u16::MAX.to_le_bytes());
            let li = LabelIndex::from_region_header_only(bad_param.into(), 100).expect("header-only open");
            assert!(!li.contains(1, 0));
            assert_eq!(li.iter_label(1).count(), 0);
        }
    }
}
