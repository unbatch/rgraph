use std::fs::{self, File, OpenOptions as FsOpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

use super::attrs::{ExternalNodeAttrsBuilder, KeepRankMap};
use super::{
    ChecksumFileWriter, ExternalBuildConfig, ExternalBuildStats, ExternalCsrBuilder, FinishedFileSection, IO_BUF_BYTES,
    SpillDirGuard,
};
use crate::attrs::{AttrValue, ValueTag, parse_attr_auto};
use crate::graph::NodeId;
use crate::hash::fnv1a_64;
use crate::hot_cols::{
    UNSET_NODE_CODE, UNSET_NODE_SCORE, attr_to_amount, attr_to_node_code, attr_to_node_score, attr_to_timestamp,
    is_amount_col, is_node_code_col, is_node_score_col, is_timestamp_col,
};
use crate::ingest::{
    CsvImportConfig, IdMode, JsonVal, coerce_attr_if_string, ensure_default_profile, find_col, is_string_col,
    parse_json_object, read_csv_record, resolve_or_add_edge_type, resolve_or_add_label,
};
use crate::label_index::{LabelIndex, StreamingLabelIndexBuilder};
use crate::pack::ChecksumAlgo;
use crate::schema::{EdgeTypeId, LabelId, Schema};
use crate::snapshot::{KEY_RADIX_MIN_NODES, KEY_RADIX_STRIDE};

const HP_FLAG_BARE: u8 = 1 << 0;
const EDGE_FLAG_WEIGHT: u8 = 1 << 0;
const EDGE_FLAG_TS: u8 = 1 << 1;
const EDGE_FLAG_AMOUNT: u8 = 1 << 2;
const EDGE_FLAG_ATTRS: u8 = 1 << 3;
const HP_EMPTY_SLOT: u32 = u32::MAX;

#[derive(Clone, Copy)]
struct HpEntry {
    hash: u64,
    node_id: NodeId,
    label: LabelId,
    key_start: u32,
    key_len: u32,
}

/// Compact open-addressing hash table for one hash partition (`O(N/P)` RAM, zero per-key `String`).
struct PartitionKeyTable {
    key_blob: Vec<u8>,
    entries: Vec<HpEntry>,
    slots: Vec<u32>,
}

#[inline]
fn hash_slot(hash: u64, mask: usize) -> usize {
    usize::try_from(hash & (mask as u64)).unwrap_or(0)
}

impl PartitionKeyTable {
    fn new() -> Self {
        Self { key_blob: Vec::new(), entries: Vec::new(), slots: vec![HP_EMPTY_SLOT; 256] }
    }

    #[inline]
    fn key_bytes(&self, e: &HpEntry) -> &[u8] {
        let s = e.key_start as usize;
        &self.key_blob[s..s + e.key_len as usize]
    }

    fn grow(&mut self) {
        let new_cap = (self.slots.len() * 2).max(256);
        let mask = new_cap - 1;
        let mut next = vec![HP_EMPTY_SLOT; new_cap];
        for (idx, e) in self.entries.iter().enumerate() {
            let mut pos = hash_slot(e.hash, mask);
            while next[pos] != HP_EMPTY_SLOT {
                pos = (pos + 1) & mask;
            }
            #[expect(clippy::cast_possible_truncation, reason = "hash-partition table entry count fits in u32")]
            let slot_idx = idx as u32;
            next[pos] = slot_idx;
        }
        self.slots = next;
    }

    /// Insert `(hash, seq_id, label, key)` during Stage 1 dedup. Returns `true` if kept, `false` if duplicate.
    fn insert_dedup(&mut self, hash: u64, node_id: NodeId, label: LabelId, key: &[u8], bare_any_label: bool) -> bool {
        if (self.entries.len() + 1) * 2 >= self.slots.len() {
            self.grow();
        }
        let mask = self.slots.len() - 1;
        let mut pos = hash_slot(hash, mask);
        loop {
            let slot = self.slots[pos];
            if slot == HP_EMPTY_SLOT {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "single hash partition stays bounded below 4 GiB so blob offsets and indices fit in u32"
                )]
                let (key_start, idx, key_len) =
                    (self.key_blob.len() as u32, self.entries.len() as u32, key.len() as u32);
                self.key_blob.extend_from_slice(key);
                self.entries.push(HpEntry { hash, node_id, label, key_start, key_len });
                self.slots[pos] = idx;
                return true;
            }
            let existing = &self.entries[slot as usize];
            if existing.hash == hash && self.key_bytes(existing) == key && (bare_any_label || existing.label == label) {
                return false;
            }
            pos = (pos + 1) & mask;
        }
    }

    /// Insert a finalized (deduplicated) node entry for Stage 2 join lookups.
    fn insert_join(&mut self, hash: u64, node_id: NodeId, label: LabelId, key: &[u8]) {
        if (self.entries.len() + 1) * 2 >= self.slots.len() {
            self.grow();
        }
        #[expect(
            clippy::cast_possible_truncation,
            reason = "single hash partition stays bounded below 4 GiB so blob offsets and indices fit in u32"
        )]
        let (key_start, idx, key_len) = (self.key_blob.len() as u32, self.entries.len() as u32, key.len() as u32);
        self.key_blob.extend_from_slice(key);
        self.entries.push(HpEntry { hash, node_id, label, key_start, key_len });
        let mask = self.slots.len() - 1;
        let mut pos = hash_slot(hash, mask);
        while self.slots[pos] != HP_EMPTY_SLOT {
            pos = (pos + 1) & mask;
        }
        self.slots[pos] = idx;
    }

    #[inline]
    fn find(&self, label: Option<LabelId>, hash: u64, key: &[u8]) -> Option<NodeId> {
        if self.entries.is_empty() {
            return None;
        }
        let mask = self.slots.len() - 1;
        let mut pos = hash_slot(hash, mask);
        loop {
            let slot = self.slots[pos];
            if slot == HP_EMPTY_SLOT {
                return None;
            }
            let e = &self.entries[slot as usize];
            if e.hash == hash && self.key_bytes(e) == key && label.is_none_or(|l| e.label == l) {
                return Some(e.node_id);
            }
            pos = (pos + 1) & mask;
        }
    }

    fn load_for_join(path: &Path, keep_rank: Option<&KeepRankMap>) -> io::Result<Self> {
        let mut table = Self::new();
        if !path.exists() {
            return Ok(table);
        }
        let mut r = BufReader::with_capacity(IO_BUF_BYTES, File::open(path)?);
        let mut key_buf = Vec::new();
        while let Some((hash, seq_id, label, _flags)) = read_hp_record(&mut r, &mut key_buf)? {
            let node_id = match keep_rank {
                Some(map) => match map.remap(seq_id) {
                    Some(nid) => nid,
                    None => continue,
                },
                None => seq_id,
            };
            table.insert_join(hash, node_id, label, &key_buf);
        }
        Ok(table)
    }
}

fn append_bytes_to_file(path: &Path, data: &[u8]) -> io::Result<()> {
    if data.is_empty() {
        return Ok(());
    }
    let mut f = FsOpenOptions::new().create(true).append(true).open(path)?;
    f.write_all(data)
}

#[inline]
#[expect(clippy::cast_possible_truncation, reason = "staged node key length fits in u32 wire prefix")]
fn encode_hp_record(buf: &mut Vec<u8>, hash: u64, seq_id: u32, label: LabelId, flags: u8, key: &[u8]) {
    buf.extend_from_slice(&hash.to_le_bytes());
    buf.extend_from_slice(&seq_id.to_le_bytes());
    buf.push(label);
    buf.push(flags);
    buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
    buf.extend_from_slice(key);
}

fn read_hp_record<R: Read>(r: &mut R, key_buf: &mut Vec<u8>) -> io::Result<Option<(u64, u32, LabelId, u8)>> {
    let mut hdr = [0u8; 18];
    let mut got = 0usize;
    while got < hdr.len() {
        let n = r.read(&mut hdr[got..])?;
        if n == 0 {
            if got == 0 {
                return Ok(None);
            }
            return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated node hash partition record"));
        }
        got += n;
    }
    let eof = || io::Error::new(ErrorKind::UnexpectedEof, "truncated node hash partition record");
    let hash = crate::bin_read::read_u64_le(&hdr, 0).ok_or_else(eof)?;
    let seq_id = crate::bin_read::read_u32_le(&hdr, 8).ok_or_else(eof)?;
    let label = hdr[12];
    let flags = hdr[13];
    let key_len = crate::bin_read::read_u32_le(&hdr, 14).ok_or_else(eof)? as usize;
    key_buf.resize(key_len, 0);
    if key_len > 0 {
        r.read_exact(key_buf)?;
    }
    Ok(Some((hash, seq_id, label, flags)))
}

#[inline]
fn choose_hash_partitions(budget: usize) -> usize {
    if budget < 1024 * 1024 {
        16
    } else if budget < 64 * 1024 * 1024 {
        64
    } else {
        256
    }
}

/// True out-of-core streaming node builder eliminating in-RAM `NodeArena`, `labels: Vec<u8>`,
/// `key_pairs`, and batch `LabelIndex::build` memory walls during `--external` imports.
pub struct ExternalNodeBuilder {
    pub(super) guard: SpillDirGuard,
    algo: ChecksumAlgo,
    budget: usize,
    dense_mode: bool,
    write_label_index: bool,
    num_hp: usize,
    raw_count: u32,
    key_blob_w: ChecksumFileWriter,
    key_off_w: ChecksumFileWriter,
    key_cursor: u64,
    name_blob_w: Option<ChecksumFileWriter>,
    name_off_w: Option<ChecksumFileWriter>,
    name_cursor: u64,
    label_w: ChecksumFileWriter,
    label_idx: Option<StreamingLabelIndexBuilder>,
    hot_codes_w: Option<ChecksumFileWriter>,
    hot_codes_written: u32,
    hot_scores_w: Option<ChecksumFileWriter>,
    hot_scores_written: u32,
    hp_bufs: Vec<Vec<u8>>,
    hp_paths: Vec<PathBuf>,
    hp_non_empty: Vec<bool>,
    hp_flush_threshold: usize,
    kr_bufs: Vec<Vec<u8>>,
    kr_paths: Vec<PathBuf>,
    kr_non_empty: Vec<bool>,
    kr_flush_threshold: usize,
    staged_na: ExternalNodeAttrsBuilder,
    has_staged_na: bool,
}

impl std::fmt::Debug for ExternalNodeBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExternalNodeBuilder")
            .field("raw_count", &self.raw_count)
            .field("dense_mode", &self.dense_mode)
            .field("num_hp", &self.num_hp)
            .finish_non_exhaustive()
    }
}

/// Finalized disk-spilled node sections, compressed `LabelIndex`, `KeyRadixIndex`, and
/// partitioned hash-join metadata produced by [`ExternalNodeBuilder::finalize`].
pub struct FinalizedExternalNodes {
    pub(super) _guard: SpillDirGuard,
    pub(super) work_dir: PathBuf,
    pub(super) budget: usize,
    pub(super) num_hp: usize,
    pub node_count: u32,
    pub(super) key_blob: FinishedFileSection,
    pub(super) key_off: FinishedFileSection,
    pub(super) key_hashes: FinishedFileSection,
    pub(super) key_nodes: FinishedFileSection,
    pub(super) key_hash_count: u64,
    pub(super) key_radix: Vec<u64>,
    pub(super) name_blob: Option<FinishedFileSection>,
    pub(super) name_off: Option<FinishedFileSection>,
    pub(super) label: FinishedFileSection,
    pub(super) label_index: Option<LabelIndex>,
    pub(super) hot_codes: Option<FinishedFileSection>,
    pub(super) hot_scores: Option<FinishedFileSection>,
    pub(super) hp_paths: Vec<PathBuf>,
    pub(super) hp_non_empty: Vec<bool>,
    pub(super) keep_rank: Option<KeepRankMap>,
    pub(super) staged_na: Option<ExternalNodeAttrsBuilder>,
}

impl std::fmt::Debug for FinalizedExternalNodes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FinalizedExternalNodes")
            .field("node_count", &self.node_count)
            .field("num_hp", &self.num_hp)
            .finish_non_exhaustive()
    }
}

impl ExternalNodeBuilder {
    /// Create a new out-of-core streaming node builder. When `dense_mode` is `true`, skips
    /// writing hash-partition join files (`node_hp_*.bin`) because edges reference dense `u32` IDs.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if creating the spill directory or staging files fails.
    pub fn new(cfg: &ExternalBuildConfig, dense_mode: bool) -> io::Result<Self> {
        let guard = SpillDirGuard::create(&cfg.spill_dir)?;
        let work_dir = guard.path().to_path_buf();
        let algo = cfg.pack_options.checksum;
        let budget = cfg.effective_budget();
        let num_hp = choose_hash_partitions(budget);

        let mut key_off_w = ChecksumFileWriter::create(work_dir.join("keys.off"), algo)?;
        key_off_w.write_bytes(&0u64.to_le_bytes())?;
        let key_blob_w = ChecksumFileWriter::create(work_dir.join("keys.blob"), algo)?;
        let label_w = ChecksumFileWriter::create(work_dir.join("node.label"), algo)?;
        let label_idx = cfg.pack_options.write_label_index.then(StreamingLabelIndexBuilder::new);

        let hp_flush_threshold = (budget / (num_hp * 8)).clamp(4 * 1024, 128 * 1024);
        let kr_flush_threshold = (budget / (256 * 8)).clamp(4 * 1024, 64 * 1024);
        let hp_paths = (0..num_hp).map(|p| work_dir.join(format!("node_hp_{p}.bin"))).collect();
        let kr_paths = (0..256).map(|b| work_dir.join(format!("kh_b_{b}.bin"))).collect();

        Ok(Self {
            guard,
            algo,
            budget,
            dense_mode,
            write_label_index: cfg.pack_options.write_label_index,
            num_hp,
            raw_count: 0,
            key_blob_w,
            key_off_w,
            key_cursor: 0,
            name_blob_w: None,
            name_off_w: None,
            name_cursor: 0,
            label_w,
            label_idx,
            hot_codes_w: None,
            hot_codes_written: 0,
            hot_scores_w: None,
            hot_scores_written: 0,
            hp_bufs: if dense_mode { Vec::new() } else { (0..num_hp).map(|_| Vec::new()).collect() },
            hp_paths,
            hp_non_empty: vec![false; num_hp],
            hp_flush_threshold,
            kr_bufs: (0..256).map(|_| Vec::new()).collect(),
            kr_paths,
            kr_non_empty: vec![false; 256],
            kr_flush_threshold,
            staged_na: ExternalNodeAttrsBuilder::new(work_dir, budget),
            has_staged_na: false,
        })
    }

    #[must_use]
    pub const fn raw_count(&self) -> u32 {
        self.raw_count
    }

    #[must_use]
    pub const fn num_hash_partitions(&self) -> usize {
        self.num_hp
    }

    /// Stream one node row to Stage 1 files, returning its pre-dedup sequential ID.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the node count exceeds `u32::MAX - 1` or writing spill files fails.
    pub fn push_node(
        &mut self,
        label: LabelId,
        key: &str,
        name: &str,
        hot_code: Option<u32>,
        hot_score: Option<f32>,
    ) -> io::Result<u32> {
        self.push_node_with_flags(label, key, name, hot_code, hot_score, 0)
    }

    fn push_node_with_flags(
        &mut self,
        label: LabelId,
        key: &str,
        name: &str,
        hot_code: Option<u32>,
        hot_score: Option<f32>,
        hp_flags: u8,
    ) -> io::Result<u32> {
        if self.raw_count == NodeId::MAX {
            return Err(io::Error::new(ErrorKind::InvalidData, "node count exceeds u32::MAX - 1 limit"));
        }
        let seq_id = self.raw_count;
        self.raw_count += 1;

        let kb = key.as_bytes();
        self.key_blob_w.write_bytes(kb)?;
        self.key_cursor += kb.len() as u64;
        self.key_off_w.write_bytes(&self.key_cursor.to_le_bytes())?;

        // Names are created lazily on first non-empty display name.
        if !name.is_empty() && self.name_blob_w.is_none() {
            let work_dir = self.guard.path();
            let nb = ChecksumFileWriter::create(work_dir.join("names.blob"), self.algo)?;
            let mut no = ChecksumFileWriter::create(work_dir.join("names.off"), self.algo)?;
            let zero_bytes = 0u64.to_le_bytes();
            for _ in 0..=seq_id {
                no.write_bytes(&zero_bytes)?;
            }
            self.name_blob_w = Some(nb);
            self.name_off_w = Some(no);
        }
        if let (Some(nb), Some(no)) = (&mut self.name_blob_w, &mut self.name_off_w) {
            if !name.is_empty() {
                nb.write_bytes(name.as_bytes())?;
                self.name_cursor += name.len() as u64;
            }
            no.write_bytes(&self.name_cursor.to_le_bytes())?;
        }

        self.label_w.write_bytes(&[label])?;
        if let Some(ref mut lidx) = self.label_idx {
            lidx.push(label);
        }

        // Hot node codes / scores are created lazily on first non-unset value.
        if let Some(code) = hot_code
            && code != UNSET_NODE_CODE
        {
            let w = if let Some(ref mut w) = self.hot_codes_w {
                w
            } else {
                let mut w = ChecksumFileWriter::create(self.guard.path().join("node.hot_codes"), self.algo)?;
                let unset = UNSET_NODE_CODE.to_le_bytes();
                for _ in 0..seq_id {
                    w.write_bytes(&unset)?;
                }
                self.hot_codes_written = seq_id;
                self.hot_codes_w.insert(w)
            };
            let unset = UNSET_NODE_CODE.to_le_bytes();
            while self.hot_codes_written < seq_id {
                w.write_bytes(&unset)?;
                self.hot_codes_written += 1;
            }
            w.write_bytes(&code.to_le_bytes())?;
            self.hot_codes_written += 1;
        }
        if let Some(score) = hot_score
            && score.is_finite()
        {
            let w = if let Some(ref mut w) = self.hot_scores_w {
                w
            } else {
                let mut w = ChecksumFileWriter::create(self.guard.path().join("node.hot_scores"), self.algo)?;
                let unset = UNSET_NODE_SCORE.to_le_bytes();
                for _ in 0..seq_id {
                    w.write_bytes(&unset)?;
                }
                self.hot_scores_written = seq_id;
                self.hot_scores_w.insert(w)
            };
            let unset = UNSET_NODE_SCORE.to_le_bytes();
            while self.hot_scores_written < seq_id {
                w.write_bytes(&unset)?;
                self.hot_scores_written += 1;
            }
            w.write_bytes(&score.to_le_bytes())?;
            self.hot_scores_written += 1;
        }

        let h = fnv1a_64(kb);
        if !self.dense_mode {
            let p = hash_slot(h, self.num_hp - 1);
            encode_hp_record(&mut self.hp_bufs[p], h, seq_id, label, hp_flags, kb);
            if self.hp_bufs[p].len() >= self.hp_flush_threshold {
                append_bytes_to_file(&self.hp_paths[p], &self.hp_bufs[p])?;
                self.hp_bufs[p].clear();
                self.hp_non_empty[p] = true;
            }
        }
        if !kb.is_empty() {
            let b = (h >> 56) as usize;
            self.kr_bufs[b].extend_from_slice(&h.to_le_bytes());
            self.kr_bufs[b].extend_from_slice(&seq_id.to_le_bytes());
            if self.kr_bufs[b].len() >= self.kr_flush_threshold {
                append_bytes_to_file(&self.kr_paths[b], &self.kr_bufs[b])?;
                self.kr_bufs[b].clear();
                self.kr_non_empty[b] = true;
            }
        }
        Ok(seq_id)
    }

    /// Record a columnar node attribute for `seq_id`.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if spilling attribute runs or string dictionary chunks fails.
    pub fn push_node_attr(&mut self, seq_id: u32, key: &str, value: &AttrValue) -> io::Result<()> {
        self.has_staged_na = true;
        self.staged_na.push(seq_id, key, value)
    }

    /// Deduplicate (unless `dense_mode`), compact if `dup_count > 0`, and radix-sort `keys.hashes` /
    /// `keys.nodes` + `KeyRadixIndex` in bounded RAM (`< 64 MiB` per bucket).
    ///
    /// # Errors
    ///
    /// Returns an I/O error if reading/writing spill files, deduplicating, or radix-sorting fails.
    #[expect(
        clippy::too_many_lines,
        clippy::similar_names,
        reason = "multi-stage pipeline keeps parallel source/target variables together"
    )]
    pub fn finalize(mut self, dedup_nodes: bool, edges_only_bare_match: bool) -> io::Result<FinalizedExternalNodes> {
        // Flush trailing partition buffers.
        if !self.dense_mode {
            for p in 0..self.num_hp {
                if !self.hp_bufs[p].is_empty() {
                    append_bytes_to_file(&self.hp_paths[p], &self.hp_bufs[p])?;
                    self.hp_bufs[p].clear();
                    self.hp_non_empty[p] = true;
                }
            }
            self.hp_bufs = Vec::new();
        }
        for b in 0..256 {
            if !self.kr_bufs[b].is_empty() {
                append_bytes_to_file(&self.kr_paths[b], &self.kr_bufs[b])?;
                self.kr_bufs[b].clear();
                self.kr_non_empty[b] = true;
            }
        }
        self.kr_bufs = Vec::new();

        // Pad lazy hot columns to `raw_count` and close Stage 1 writers.
        if let Some(ref mut w) = self.hot_codes_w {
            let unset = UNSET_NODE_CODE.to_le_bytes();
            while self.hot_codes_written < self.raw_count {
                w.write_bytes(&unset)?;
                self.hot_codes_written += 1;
            }
        }
        if let Some(ref mut w) = self.hot_scores_w {
            let unset = UNSET_NODE_SCORE.to_le_bytes();
            while self.hot_scores_written < self.raw_count {
                w.write_bytes(&unset)?;
                self.hot_scores_written += 1;
            }
        }

        let mut key_blob = self.key_blob_w.finish()?;
        let mut key_off = self.key_off_w.finish()?;
        let mut name_blob = match self.name_blob_w {
            Some(w) => Some(w.finish()?),
            None => None,
        };
        let mut name_off = match self.name_off_w {
            Some(w) => Some(w.finish()?),
            None => None,
        };
        let mut label = self.label_w.finish()?;
        let mut hot_codes = match self.hot_codes_w {
            Some(w) => Some(w.finish()?),
            None => None,
        };
        let mut hot_scores = match self.hot_scores_w {
            Some(w) => Some(w.finish()?),
            None => None,
        };
        let mut label_index = self.label_idx.map(StreamingLabelIndexBuilder::finish);

        let work_dir = self.guard.path().to_path_buf();
        let raw_count = self.raw_count;
        let mut final_node_count = raw_count;
        let mut keep_rank: Option<KeepRankMap> = None;

        // Partitioned dedup validation in O(N/P) RAM.
        if !self.dense_mode && raw_count > 0 {
            let words_len = (raw_count as usize).div_ceil(64);
            let mut keep_words = vec![0u64; words_len];
            let mut dup_count = 0u32;
            let mut key_buf = Vec::new();

            for p in 0..self.num_hp {
                if !self.hp_non_empty[p] {
                    continue;
                }
                let mut table = PartitionKeyTable::new();
                let mut r = BufReader::with_capacity(IO_BUF_BYTES, File::open(&self.hp_paths[p])?);
                while let Some((hash, seq_id, lbl, flags)) = read_hp_record(&mut r, &mut key_buf)? {
                    let bare_any = edges_only_bare_match && (flags & HP_FLAG_BARE) != 0;
                    if table.insert_dedup(hash, seq_id, lbl, &key_buf, bare_any) {
                        keep_words[(seq_id >> 6) as usize] |= 1u64 << (seq_id & 63);
                    } else {
                        if !dedup_nodes {
                            let key_str = String::from_utf8_lossy(&key_buf);
                            return Err(io::Error::new(
                                ErrorKind::InvalidData,
                                format!("duplicate node key '{key_str}' (label id {lbl})"),
                            ));
                        }
                        dup_count += 1;
                    }
                }
            }

            if dup_count > 0 {
                let rank_map = KeepRankMap::from_bitmap(keep_words, raw_count);
                final_node_count = raw_count - dup_count;

                // Linear streaming compaction pass over Stage 1 files.
                let mut c_key_blob = ChecksumFileWriter::create(work_dir.join("keys_c.blob"), self.algo)?;
                let mut c_key_off = ChecksumFileWriter::create(work_dir.join("keys_c.off"), self.algo)?;
                c_key_off.write_bytes(&0u64.to_le_bytes())?;
                let mut c_key_cur = 0u64;

                let mut c_label = ChecksumFileWriter::create(work_dir.join("node_c.label"), self.algo)?;
                let mut c_lidx = self.write_label_index.then(StreamingLabelIndexBuilder::new);

                let has_names = name_blob.is_some() && name_off.is_some();
                let mut c_name_blob = if has_names {
                    Some(ChecksumFileWriter::create(work_dir.join("names_c.blob"), self.algo)?)
                } else {
                    None
                };
                let mut c_name_off = if has_names {
                    let mut w = ChecksumFileWriter::create(work_dir.join("names_c.off"), self.algo)?;
                    w.write_bytes(&0u64.to_le_bytes())?;
                    Some(w)
                } else {
                    None
                };
                let mut c_name_cur = 0u64;
                let mut c_has_any_name = false;

                let mut c_hot_codes = if hot_codes.is_some() {
                    Some(ChecksumFileWriter::create(work_dir.join("node_c.hot_codes"), self.algo)?)
                } else {
                    None
                };
                let mut c_has_any_hot_code = false;
                let mut c_hot_scores = if hot_scores.is_some() {
                    Some(ChecksumFileWriter::create(work_dir.join("node_c.hot_scores"), self.algo)?)
                } else {
                    None
                };
                let mut c_has_any_hot_score = false;

                {
                    let mut r_kb = BufReader::with_capacity(IO_BUF_BYTES, File::open(&key_blob.path)?);
                    let mut r_ko = BufReader::with_capacity(IO_BUF_BYTES, File::open(&key_off.path)?);
                    let mut r_lbl = BufReader::with_capacity(IO_BUF_BYTES, File::open(&label.path)?);
                    let mut r_nb = match &name_blob {
                        Some(f) => Some(BufReader::with_capacity(IO_BUF_BYTES, File::open(&f.path)?)),
                        None => None,
                    };
                    let mut r_no = match &name_off {
                        Some(f) => Some(BufReader::with_capacity(IO_BUF_BYTES, File::open(&f.path)?)),
                        None => None,
                    };
                    let mut r_hc = match &hot_codes {
                        Some(f) => Some(BufReader::with_capacity(IO_BUF_BYTES, File::open(&f.path)?)),
                        None => None,
                    };
                    let mut r_hs = match &hot_scores {
                        Some(f) => Some(BufReader::with_capacity(IO_BUF_BYTES, File::open(&f.path)?)),
                        None => None,
                    };

                    let mut u64_b = [0u8; 8];
                    r_ko.read_exact(&mut u64_b)?;
                    let mut prev_ko = u64::from_le_bytes(u64_b);
                    let mut prev_no = if let Some(ref mut r) = r_no {
                        r.read_exact(&mut u64_b)?;
                        u64::from_le_bytes(u64_b)
                    } else {
                        0u64
                    };

                    let mut kbuf = Vec::new();
                    let mut nbuf = Vec::new();
                    let mut lbl_b = [0u8; 1];
                    let mut u32_b = [0u8; 4];

                    for raw_id in 0..raw_count {
                        let kept = rank_map.is_kept(raw_id);
                        r_ko.read_exact(&mut u64_b)?;
                        let next_ko = u64::from_le_bytes(u64_b);
                        let klen = usize::try_from(next_ko - prev_ko)
                            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "node key length exceeds usize"))?;
                        prev_ko = next_ko;
                        kbuf.resize(klen, 0);
                        if klen > 0 {
                            r_kb.read_exact(&mut kbuf)?;
                        }

                        r_lbl.read_exact(&mut lbl_b)?;
                        let lbl = lbl_b[0];

                        let nlen = if let (Some(rno), Some(rnb)) = (&mut r_no, &mut r_nb) {
                            rno.read_exact(&mut u64_b)?;
                            let next_no = u64::from_le_bytes(u64_b);
                            let nl = usize::try_from(next_no - prev_no).map_err(|_| {
                                io::Error::new(ErrorKind::InvalidData, "node name length exceeds usize")
                            })?;
                            prev_no = next_no;
                            nbuf.resize(nl, 0);
                            if nl > 0 {
                                rnb.read_exact(&mut nbuf)?;
                            }
                            nl
                        } else {
                            0
                        };

                        let hc_val = if let Some(ref mut rhc) = r_hc {
                            rhc.read_exact(&mut u32_b)?;
                            Some(u32_b)
                        } else {
                            None
                        };
                        let hs_val = if let Some(ref mut rhs) = r_hs {
                            rhs.read_exact(&mut u32_b)?;
                            Some(u32_b)
                        } else {
                            None
                        };

                        if kept {
                            c_key_blob.write_bytes(&kbuf)?;
                            c_key_cur += klen as u64;
                            c_key_off.write_bytes(&c_key_cur.to_le_bytes())?;

                            c_label.write_bytes(&[lbl])?;
                            if let Some(ref mut li) = c_lidx {
                                li.push(lbl);
                            }
                            if let (Some(cnb), Some(cno)) = (&mut c_name_blob, &mut c_name_off) {
                                if nlen > 0 {
                                    c_has_any_name = true;
                                    cnb.write_bytes(&nbuf[..nlen])?;
                                    c_name_cur += nlen as u64;
                                }
                                cno.write_bytes(&c_name_cur.to_le_bytes())?;
                            }
                            if let (Some(chc), Some(b)) = (&mut c_hot_codes, hc_val) {
                                if u32::from_le_bytes(b) != UNSET_NODE_CODE {
                                    c_has_any_hot_code = true;
                                }
                                chc.write_bytes(&b)?;
                            }
                            if let (Some(chs), Some(b)) = (&mut c_hot_scores, hs_val) {
                                if f32::from_le_bytes(b).is_finite() {
                                    c_has_any_hot_score = true;
                                }
                                chs.write_bytes(&b)?;
                            }
                        }
                    }
                }

                // Unlink uncompacted Stage 1 files and swap in compacted ones.
                let _ = fs::remove_file(&key_blob.path);
                let _ = fs::remove_file(&key_off.path);
                let _ = fs::remove_file(&label.path);
                if let Some(ref f) = name_blob {
                    let _ = fs::remove_file(&f.path);
                }
                if let Some(ref f) = name_off {
                    let _ = fs::remove_file(&f.path);
                }
                if let Some(ref f) = hot_codes {
                    let _ = fs::remove_file(&f.path);
                }
                if let Some(ref f) = hot_scores {
                    let _ = fs::remove_file(&f.path);
                }

                key_blob = c_key_blob.finish()?;
                key_off = c_key_off.finish()?;
                label = c_label.finish()?;
                label_index = c_lidx.map(StreamingLabelIndexBuilder::finish);
                match (c_has_any_name, c_name_blob, c_name_off) {
                    (true, Some(wb), Some(wo)) => {
                        name_blob = Some(wb.finish()?);
                        name_off = Some(wo.finish()?);
                    }
                    (_, wb, wo) => {
                        if let Some(w) = wb {
                            let f = w.finish()?;
                            let _ = fs::remove_file(&f.path);
                        }
                        if let Some(w) = wo {
                            let f = w.finish()?;
                            let _ = fs::remove_file(&f.path);
                        }
                        name_blob = None;
                        name_off = None;
                    }
                }
                hot_codes = match (c_has_any_hot_code, c_hot_codes) {
                    (true, Some(w)) => Some(w.finish()?),
                    (_, opt_w) => {
                        if let Some(w) = opt_w {
                            let f = w.finish()?;
                            let _ = fs::remove_file(&f.path);
                        }
                        None
                    }
                };
                hot_scores = match (c_has_any_hot_score, c_hot_scores) {
                    (true, Some(w)) => Some(w.finish()?),
                    (_, opt_w) => {
                        if let Some(w) = opt_w {
                            let f = w.finish()?;
                            let _ = fs::remove_file(&f.path);
                        }
                        None
                    }
                };
                keep_rank = Some(rank_map);
            }
        }

        // Build sorted keys.hashes / keys.nodes + KeyRadixIndex from 256 top-byte radix buckets.
        let mut kh_w = ChecksumFileWriter::create(work_dir.join("keys.hashes"), self.algo)?;
        let mut kn_w = ChecksumFileWriter::create(work_dir.join("keys.nodes"), self.algo)?;
        let mut key_radix: Vec<u64> = Vec::new();
        let want_radix = (final_node_count as usize) >= KEY_RADIX_MIN_NODES;
        let mut global_idx = 0u64;
        let mut pairs: Vec<(u64, NodeId)> = Vec::new();

        for b in 0..256 {
            if !self.kr_non_empty[b] {
                continue;
            }
            pairs.clear();
            {
                let mut r = BufReader::with_capacity(IO_BUF_BYTES, File::open(&self.kr_paths[b])?);
                let mut rec = [0u8; 12];
                loop {
                    let mut got = 0usize;
                    while got < rec.len() {
                        let n = r.read(&mut rec[got..])?;
                        if n == 0 {
                            break;
                        }
                        got += n;
                    }
                    if got == 0 {
                        break;
                    }
                    if got != rec.len() {
                        return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated key hash bucket"));
                    }
                    let eof = || io::Error::new(ErrorKind::UnexpectedEof, "truncated key hash bucket");
                    let h = crate::bin_read::read_u64_le(&rec, 0).ok_or_else(eof)?;
                    let seq_id = crate::bin_read::read_u32_le(&rec, 8).ok_or_else(eof)?;
                    let nid = match &keep_rank {
                        Some(map) => match map.remap(seq_id) {
                            Some(id) => id,
                            None => continue,
                        },
                        None => seq_id,
                    };
                    pairs.push((h, nid));
                }
            }
            let _ = fs::remove_file(&self.kr_paths[b]);
            pairs.sort_unstable();
            for &(h, nid) in &pairs {
                if want_radix && global_idx.is_multiple_of(KEY_RADIX_STRIDE as u64) {
                    key_radix.push(h);
                }
                kh_w.write_bytes(&h.to_le_bytes())?;
                kn_w.write_bytes(&nid.to_le_bytes())?;
                global_idx += 1;
            }
        }
        drop(pairs);

        let key_hashes = kh_w.finish()?;
        let key_nodes = kn_w.finish()?;

        Ok(FinalizedExternalNodes {
            _guard: self.guard,
            work_dir,
            budget: self.budget,
            num_hp: self.num_hp,
            node_count: final_node_count,
            key_blob,
            key_off,
            key_hashes,
            key_nodes,
            key_hash_count: global_idx,
            key_radix,
            name_blob,
            name_off,
            label,
            label_index,
            hot_codes,
            hot_scores,
            hp_paths: self.hp_paths,
            hp_non_empty: self.hp_non_empty,
            keep_rank,
            staged_na: self.has_staged_na.then_some(self.staged_na),
        })
    }
}

#[inline]
fn split_endpoint_spec<'a>(spec: &'a str, schema: &Schema) -> (Option<LabelId>, &'a str) {
    if let Some((lbl, key)) = spec.split_once(':')
        && let Some(lid) = schema.label_by_name(lbl)
    {
        return (Some(lid), key);
    }
    (None, spec)
}

#[inline]
fn split_endpoint_for_auto_create<'a>(spec: &'a str, schema: &Schema) -> (Option<LabelId>, &'a str) {
    if let Some((lbl, key)) = spec.split_once(':')
        && !lbl.is_empty()
        && !key.is_empty()
        && let Some(lid) = schema.label_by_name(lbl)
    {
        return (Some(lid), key);
    }
    (None, spec)
}

struct StagedEdgeRec {
    line_no: u64,
    src_raw: String,
    dst_raw: String,
    et_id: EdgeTypeId,
    weight: Option<f32>,
    ts: Option<i64>,
    amt: Option<f64>,
    attrs: Vec<(String, AttrValue)>,
}

fn encode_edge_payload(
    buf: &mut Vec<u8>,
    et_id: EdgeTypeId,
    weight: Option<f32>,
    ts: Option<i64>,
    amt: Option<f64>,
    attrs: &[(String, AttrValue)],
) {
    let mut flags = 0u8;
    if weight.is_some() {
        flags |= EDGE_FLAG_WEIGHT;
    }
    if ts.is_some() {
        flags |= EDGE_FLAG_TS;
    }
    if amt.is_some() {
        flags |= EDGE_FLAG_AMOUNT;
    }
    if !attrs.is_empty() {
        flags |= EDGE_FLAG_ATTRS;
    }
    buf.push(et_id);
    buf.push(flags);
    if let Some(w) = weight {
        buf.extend_from_slice(&w.to_le_bytes());
    }
    if let Some(t) = ts {
        buf.extend_from_slice(&t.to_le_bytes());
    }
    if let Some(a) = amt {
        buf.extend_from_slice(&a.to_le_bytes());
    }
    if !attrs.is_empty() {
        let count = u16::try_from(attrs.len()).unwrap_or(u16::MAX);
        buf.extend_from_slice(&count.to_le_bytes());
        for (k, v) in attrs.iter().take(usize::from(count)) {
            let kb = k.as_bytes();
            let klen = u16::try_from(kb.len()).unwrap_or(u16::MAX);
            buf.extend_from_slice(&klen.to_le_bytes());
            buf.extend_from_slice(&kb[..usize::from(klen)]);
            match v {
                AttrValue::String(s) => {
                    buf.push(ValueTag::String as u8);
                    let sb = s.as_bytes();
                    #[expect(
                        clippy::cast_possible_truncation,
                        reason = "staged attribute string fits in u32 length prefix"
                    )]
                    let slen = sb.len() as u32;
                    buf.extend_from_slice(&slen.to_le_bytes());
                    buf.extend_from_slice(sb);
                }
                AttrValue::Int(i) => {
                    buf.push(ValueTag::Int as u8);
                    buf.extend_from_slice(&i.to_le_bytes());
                }
                AttrValue::Float(f) => {
                    buf.push(ValueTag::Float as u8);
                    buf.extend_from_slice(&f.to_le_bytes());
                }
                AttrValue::Bool(b) => {
                    buf.push(ValueTag::Bool as u8);
                    buf.push(u8::from(*b));
                }
            }
        }
    }
}

#[expect(clippy::type_complexity, reason = "internal tuple/generic signature avoids one-off wrapper types")]
fn read_edge_payload<R: Read>(
    r: &mut R,
) -> io::Result<(EdgeTypeId, Option<f32>, Option<i64>, Option<f64>, Vec<(String, AttrValue)>)> {
    let mut hdr = [0u8; 2];
    r.read_exact(&mut hdr)?;
    let et_id = hdr[0];
    let flags = hdr[1];
    let weight = if (flags & EDGE_FLAG_WEIGHT) != 0 {
        let mut b = [0u8; 4];
        r.read_exact(&mut b)?;
        Some(f32::from_le_bytes(b))
    } else {
        None
    };
    let ts = if (flags & EDGE_FLAG_TS) != 0 {
        let mut b = [0u8; 8];
        r.read_exact(&mut b)?;
        Some(i64::from_le_bytes(b))
    } else {
        None
    };
    let amt = if (flags & EDGE_FLAG_AMOUNT) != 0 {
        let mut b = [0u8; 8];
        r.read_exact(&mut b)?;
        Some(f64::from_le_bytes(b))
    } else {
        None
    };
    let mut attrs = Vec::new();
    if (flags & EDGE_FLAG_ATTRS) != 0 {
        let mut cb = [0u8; 2];
        r.read_exact(&mut cb)?;
        let count = usize::from(u16::from_le_bytes(cb));
        attrs.reserve(count);
        for _ in 0..count {
            let mut klb = [0u8; 2];
            r.read_exact(&mut klb)?;
            let klen = usize::from(u16::from_le_bytes(klb));
            let mut kb = vec![0u8; klen];
            r.read_exact(&mut kb)?;
            let k = String::from_utf8(kb)
                .map_err(|_| io::Error::new(ErrorKind::InvalidData, "invalid UTF-8 in staged edge attr key"))?;
            let mut tb = [0u8; 1];
            r.read_exact(&mut tb)?;
            let val = match ValueTag::from_u8(tb[0]) {
                Some(ValueTag::String) => {
                    let mut slb = [0u8; 4];
                    r.read_exact(&mut slb)?;
                    let slen = u32::from_le_bytes(slb) as usize;
                    let mut sb = vec![0u8; slen];
                    r.read_exact(&mut sb)?;
                    let s = String::from_utf8(sb).map_err(|_| {
                        io::Error::new(ErrorKind::InvalidData, "invalid UTF-8 in staged edge attr value")
                    })?;
                    AttrValue::String(s)
                }
                Some(ValueTag::Int) => {
                    let mut ib = [0u8; 8];
                    r.read_exact(&mut ib)?;
                    AttrValue::Int(i64::from_le_bytes(ib))
                }
                Some(ValueTag::Float) => {
                    let mut fb = [0u8; 8];
                    r.read_exact(&mut fb)?;
                    AttrValue::Float(f64::from_le_bytes(fb))
                }
                Some(ValueTag::Bool) => {
                    let mut bb = [0u8; 1];
                    r.read_exact(&mut bb)?;
                    AttrValue::Bool(bb[0] != 0)
                }
                None => return Err(io::Error::new(ErrorKind::InvalidData, "invalid staged edge attr tag")),
            };
            attrs.push((k, val));
        }
    }
    Ok((et_id, weight, ts, amt, attrs))
}

#[expect(clippy::cast_possible_truncation, reason = "staged endpoint key lengths fit in u32 wire prefixes")]
fn encode_src_edge(buf: &mut Vec<u8>, rec: &StagedEdgeRec) {
    buf.extend_from_slice(&rec.line_no.to_le_bytes());
    let sb = rec.src_raw.as_bytes();
    buf.extend_from_slice(&(sb.len() as u32).to_le_bytes());
    buf.extend_from_slice(sb);
    let db = rec.dst_raw.as_bytes();
    buf.extend_from_slice(&(db.len() as u32).to_le_bytes());
    buf.extend_from_slice(db);
    encode_edge_payload(buf, rec.et_id, rec.weight, rec.ts, rec.amt, &rec.attrs);
}

fn read_src_edge<R: Read>(r: &mut R) -> io::Result<Option<StagedEdgeRec>> {
    let mut lb = [0u8; 8];
    let mut got = 0usize;
    while got < lb.len() {
        let n = r.read(&mut lb[got..])?;
        if n == 0 {
            if got == 0 {
                return Ok(None);
            }
            return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated staged src edge"));
        }
        got += n;
    }
    let line_no = u64::from_le_bytes(lb);
    let mut u32_b = [0u8; 4];
    r.read_exact(&mut u32_b)?;
    let slen = u32::from_le_bytes(u32_b) as usize;
    let mut sb = vec![0u8; slen];
    r.read_exact(&mut sb)?;
    let src_raw =
        String::from_utf8(sb).map_err(|_| io::Error::new(ErrorKind::InvalidData, "invalid UTF-8 in staged src"))?;
    r.read_exact(&mut u32_b)?;
    let dlen = u32::from_le_bytes(u32_b) as usize;
    let mut db = vec![0u8; dlen];
    r.read_exact(&mut db)?;
    let dst_raw =
        String::from_utf8(db).map_err(|_| io::Error::new(ErrorKind::InvalidData, "invalid UTF-8 in staged dst"))?;
    let (et_id, weight, ts, amt, attrs) = read_edge_payload(r)?;
    Ok(Some(StagedEdgeRec { line_no, src_raw, dst_raw, et_id, weight, ts, amt, attrs }))
}

struct ResolvedSrcEdgeRec {
    line_no: u64,
    src_id: NodeId,
    dst_raw: String,
    et_id: EdgeTypeId,
    weight: Option<f32>,
    ts: Option<i64>,
    amt: Option<f64>,
    attrs: Vec<(String, AttrValue)>,
}

#[expect(clippy::cast_possible_truncation, reason = "staged target key length fits in u32 wire prefix")]
fn encode_dst_edge(buf: &mut Vec<u8>, rec: &ResolvedSrcEdgeRec) {
    buf.extend_from_slice(&rec.line_no.to_le_bytes());
    buf.extend_from_slice(&rec.src_id.to_le_bytes());
    let db = rec.dst_raw.as_bytes();
    buf.extend_from_slice(&(db.len() as u32).to_le_bytes());
    buf.extend_from_slice(db);
    encode_edge_payload(buf, rec.et_id, rec.weight, rec.ts, rec.amt, &rec.attrs);
}

fn read_dst_edge<R: Read>(r: &mut R) -> io::Result<Option<ResolvedSrcEdgeRec>> {
    let mut hdr = [0u8; 12];
    let mut got = 0usize;
    while got < hdr.len() {
        let n = r.read(&mut hdr[got..])?;
        if n == 0 {
            if got == 0 {
                return Ok(None);
            }
            return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated staged dst edge"));
        }
        got += n;
    }
    let eof = || io::Error::new(ErrorKind::UnexpectedEof, "truncated staged dst edge");
    let line_no = crate::bin_read::read_u64_le(&hdr, 0).ok_or_else(eof)?;
    let src_id = crate::bin_read::read_u32_le(&hdr, 8).ok_or_else(eof)?;
    let mut u32_b = [0u8; 4];
    r.read_exact(&mut u32_b)?;
    let dlen = u32::from_le_bytes(u32_b) as usize;
    let mut db = vec![0u8; dlen];
    r.read_exact(&mut db)?;
    let dst_raw =
        String::from_utf8(db).map_err(|_| io::Error::new(ErrorKind::InvalidData, "invalid UTF-8 in staged dst"))?;
    let (et_id, weight, ts, amt, attrs) = read_edge_payload(r)?;
    Ok(Some(ResolvedSrcEdgeRec { line_no, src_id, dst_raw, et_id, weight, ts, amt, attrs }))
}

struct PartitionedByteSinks {
    bufs: Vec<Vec<u8>>,
    paths: Vec<PathBuf>,
    non_empty: Vec<bool>,
    flush_threshold: usize,
}

impl PartitionedByteSinks {
    fn new(work_dir: &Path, prefix: &str, num_parts: usize, budget: usize) -> Self {
        let flush_threshold = (budget / (num_parts * 8)).clamp(4 * 1024, 128 * 1024);
        Self {
            bufs: (0..num_parts).map(|_| Vec::new()).collect(),
            paths: (0..num_parts).map(|p| work_dir.join(format!("{prefix}_{p}.bin"))).collect(),
            non_empty: vec![false; num_parts],
            flush_threshold,
        }
    }

    fn flush_part(&mut self, p: usize) -> io::Result<()> {
        if !self.bufs[p].is_empty() {
            append_bytes_to_file(&self.paths[p], &self.bufs[p])?;
            self.bufs[p].clear();
            self.non_empty[p] = true;
        }
        Ok(())
    }

    fn maybe_flush(&mut self, p: usize) -> io::Result<()> {
        if self.bufs[p].len() >= self.flush_threshold {
            self.flush_part(p)?;
        }
        Ok(())
    }

    fn flush_all(&mut self) -> io::Result<()> {
        for p in 0..self.bufs.len() {
            self.flush_part(p)?;
        }
        self.bufs = Vec::new();
        Ok(())
    }
}

impl FinalizedExternalNodes {
    /// Execute Stage 2 2-pass partitioned hash-join over staged `src`-partitioned edges in
    /// `O(N/P)` RAM, resolving `src_id` and `dst_id` (preserving exact `"Label:key"` + bare-key
    /// fallback semantics) and feeding resolved edges + edge attrs directly into `builder`.
    #[expect(
        clippy::too_many_lines,
        reason = "multi-step routine kept inline for sequential readability and performance"
    )]
    fn join_staged_edges(
        &mut self,
        mut src_sinks: PartitionedByteSinks,
        schema: &Schema,
        skip_dangling: bool,
        src_label_ctx: &str,
        builder: &mut ExternalCsrBuilder,
    ) -> io::Result<()> {
        src_sinks.flush_all()?;
        let num_hp = self.num_hp;
        let mask = num_hp - 1;
        let mut dst_sinks = PartitionedByteSinks::new(&self.work_dir, "edge_dst_p", num_hp, self.budget);
        let mut src_fb_sinks = PartitionedByteSinks::new(&self.work_dir, "edge_src_fb_p", num_hp, self.budget);

        // Pass 1: resolve `src_id` by joining `edge_src_p{p}` against `node_hp_{p}` in O(N/P) RAM.
        for p in 0..num_hp {
            if !src_sinks.non_empty[p] {
                continue;
            }
            let table = if self.hp_non_empty[p] {
                PartitionKeyTable::load_for_join(&self.hp_paths[p], self.keep_rank.as_ref())?
            } else {
                PartitionKeyTable::new()
            };
            {
                let mut r = BufReader::with_capacity(IO_BUF_BYTES, File::open(&src_sinks.paths[p])?);
                while let Some(edge) = read_src_edge(&mut r)? {
                    let (req_lbl, lookup_key) = split_endpoint_spec(&edge.src_raw, schema);
                    let h = fnv1a_64(lookup_key.as_bytes());
                    if let Some(src_id) = table.find(req_lbl, h, lookup_key.as_bytes()) {
                        let (_, dst_key) = split_endpoint_spec(&edge.dst_raw, schema);
                        let q = hash_slot(fnv1a_64(dst_key.as_bytes()), mask);
                        let rec = ResolvedSrcEdgeRec {
                            line_no: edge.line_no,
                            src_id,
                            dst_raw: edge.dst_raw,
                            et_id: edge.et_id,
                            weight: edge.weight,
                            ts: edge.ts,
                            amt: edge.amt,
                            attrs: edge.attrs,
                        };
                        encode_dst_edge(&mut dst_sinks.bufs[q], &rec);
                        dst_sinks.maybe_flush(q)?;
                    } else if req_lbl.is_some() {
                        // Labeled lookup missed; fall back to bare key lookup on full `src_raw`.
                        let fb_p = hash_slot(fnv1a_64(edge.src_raw.as_bytes()), mask);
                        encode_src_edge(&mut src_fb_sinks.bufs[fb_p], &edge);
                        src_fb_sinks.maybe_flush(fb_p)?;
                    } else if !skip_dangling {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("{src_label_ctx}:{}: unknown source node '{}'", edge.line_no, edge.src_raw),
                        ));
                    }
                }
            }
            let _ = fs::remove_file(&src_sinks.paths[p]);
        }

        // Process any labeled->bare fallback sources (empty in normal inputs).
        src_fb_sinks.flush_all()?;
        for p in 0..num_hp {
            if !src_fb_sinks.non_empty[p] {
                continue;
            }
            let table = if self.hp_non_empty[p] {
                PartitionKeyTable::load_for_join(&self.hp_paths[p], self.keep_rank.as_ref())?
            } else {
                PartitionKeyTable::new()
            };
            {
                let mut r = BufReader::with_capacity(IO_BUF_BYTES, File::open(&src_fb_sinks.paths[p])?);
                while let Some(edge) = read_src_edge(&mut r)? {
                    let h = fnv1a_64(edge.src_raw.as_bytes());
                    if let Some(src_id) = table.find(None, h, edge.src_raw.as_bytes()) {
                        let (_, dst_key) = split_endpoint_spec(&edge.dst_raw, schema);
                        let q = hash_slot(fnv1a_64(dst_key.as_bytes()), mask);
                        let rec = ResolvedSrcEdgeRec {
                            line_no: edge.line_no,
                            src_id,
                            dst_raw: edge.dst_raw,
                            et_id: edge.et_id,
                            weight: edge.weight,
                            ts: edge.ts,
                            amt: edge.amt,
                            attrs: edge.attrs,
                        };
                        encode_dst_edge(&mut dst_sinks.bufs[q], &rec);
                        dst_sinks.maybe_flush(q)?;
                    } else if !skip_dangling {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("{src_label_ctx}:{}: unknown source node '{}'", edge.line_no, edge.src_raw),
                        ));
                    }
                }
            }
            let _ = fs::remove_file(&src_fb_sinks.paths[p]);
        }

        // Pass 2: resolve `dst_id` by joining `edge_dst_p{q}` against `node_hp_{q}` -> feed `builder`.
        dst_sinks.flush_all()?;
        let mut dst_fb_sinks = PartitionedByteSinks::new(&self.work_dir, "edge_dst_fb_p", num_hp, self.budget);

        for q in 0..num_hp {
            if !dst_sinks.non_empty[q] {
                continue;
            }
            let table = if self.hp_non_empty[q] {
                PartitionKeyTable::load_for_join(&self.hp_paths[q], self.keep_rank.as_ref())?
            } else {
                PartitionKeyTable::new()
            };
            {
                let mut r = BufReader::with_capacity(IO_BUF_BYTES, File::open(&dst_sinks.paths[q])?);
                while let Some(edge) = read_dst_edge(&mut r)? {
                    let (req_lbl, lookup_key) = split_endpoint_spec(&edge.dst_raw, schema);
                    let h = fnv1a_64(lookup_key.as_bytes());
                    if let Some(dst_id) = table.find(req_lbl, h, lookup_key.as_bytes()) {
                        if edge.src_id == dst_id {
                            continue;
                        }
                        for (attr_idx, (k, v)) in edge.attrs.iter().enumerate() {
                            let seq = (edge.line_no << 16) | (attr_idx as u64 & 0xFFFF);
                            builder.push_edge_attr_with_seq(edge.src_id, dst_id, edge.et_id, k, v, seq)?;
                        }
                        builder.push_edge(edge.src_id, dst_id, edge.et_id, edge.weight, edge.ts, edge.amt)?;
                    } else if req_lbl.is_some() {
                        let fb_q = hash_slot(fnv1a_64(edge.dst_raw.as_bytes()), mask);
                        encode_dst_edge(&mut dst_fb_sinks.bufs[fb_q], &edge);
                        dst_fb_sinks.maybe_flush(fb_q)?;
                    } else if !skip_dangling {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("{src_label_ctx}:{}: unknown target node '{}'", edge.line_no, edge.dst_raw),
                        ));
                    }
                }
            }
            let _ = fs::remove_file(&dst_sinks.paths[q]);
        }

        // Process any labeled->bare fallback targets.
        dst_fb_sinks.flush_all()?;
        for q in 0..num_hp {
            if !dst_fb_sinks.non_empty[q] {
                continue;
            }
            let table = if self.hp_non_empty[q] {
                PartitionKeyTable::load_for_join(&self.hp_paths[q], self.keep_rank.as_ref())?
            } else {
                PartitionKeyTable::new()
            };
            {
                let mut r = BufReader::with_capacity(IO_BUF_BYTES, File::open(&dst_fb_sinks.paths[q])?);
                while let Some(edge) = read_dst_edge(&mut r)? {
                    let h = fnv1a_64(edge.dst_raw.as_bytes());
                    if let Some(dst_id) = table.find(None, h, edge.dst_raw.as_bytes()) {
                        if edge.src_id == dst_id {
                            continue;
                        }
                        for (attr_idx, (k, v)) in edge.attrs.iter().enumerate() {
                            let seq = (edge.line_no << 16) | (attr_idx as u64 & 0xFFFF);
                            builder.push_edge_attr_with_seq(edge.src_id, dst_id, edge.et_id, k, v, seq)?;
                        }
                        builder.push_edge(edge.src_id, dst_id, edge.et_id, edge.weight, edge.ts, edge.amt)?;
                    } else if !skip_dangling {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("{src_label_ctx}:{}: unknown target node '{}'", edge.line_no, edge.dst_raw),
                        ));
                    }
                }
            }
            let _ = fs::remove_file(&dst_fb_sinks.paths[q]);
        }

        // Immediately unlink all node hash-partition files once Stage 2 finishes!
        for p in 0..num_hp {
            if self.hp_non_empty[p] {
                let _ = fs::remove_file(&self.hp_paths[p]);
                self.hp_non_empty[p] = false;
            }
        }
        Ok(())
    }
}

/// Disk-spilling CSV importer writing directly to `out_path` using [`ExternalNodeBuilder`] +
/// 2-pass partitioned hash-join (or `IdMode::DenseU32` zero-join fast path) and [`ExternalCsrBuilder`].
///
/// # Errors
///
/// Returns an I/O error if input files cannot be read, CSV records are malformed, or writing `out_path` fails.
pub fn external_import_csv(
    nodes_path: &Path,
    edges_path: &Path,
    out_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
    ext_cfg: &ExternalBuildConfig,
) -> io::Result<ExternalBuildStats> {
    let file = File::open(edges_path)?;
    let reader = BufReader::with_capacity(1 << 18, file);
    external_import_csv_with_edges_reader(nodes_path, reader, out_path, schema, cfg, ext_cfg)
}

/// Disk-spilling CSV importer accepting any [`BufRead`] edge stream (e.g. `stdin`).
///
/// # Errors
///
/// Returns an I/O error if reading inputs, parsing CSV rows, resolving nodes, or writing `out_path` fails.
pub fn external_import_csv_with_edges_reader<R: BufRead>(
    nodes_path: &Path,
    edges_reader: R,
    out_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
    ext_cfg: &ExternalBuildConfig,
) -> io::Result<ExternalBuildStats> {
    let file = File::open(nodes_path)?;
    let nodes_reader = BufReader::with_capacity(1 << 18, file);
    external_import_csv_with_readers(nodes_reader, edges_reader, out_path, schema, cfg, ext_cfg)
}

/// Disk-spilling CSV importer accepting arbitrary [`BufRead`] streams for both nodes and edges
/// (supporting sharded `.gz` directories, repeatable inputs, `--no-header`, and `--id-mode dense-u32`).
///
/// # Errors
///
/// Returns an I/O error if reading streams, parsing CSV rows, resolving nodes, or writing `out_path` fails.
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
pub fn external_import_csv_with_readers<RN: BufRead, RE: BufRead>(
    mut nodes_reader: RN,
    mut edges_reader: RE,
    out_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
    ext_cfg: &ExternalBuildConfig,
) -> io::Result<ExternalBuildStats> {
    let infer = schema.is_none();
    let mut schema = schema.unwrap_or_else(|| Schema::new(0.5));
    let dense_mode = cfg.id_mode == IdMode::DenseU32;
    let mut node_builder = ExternalNodeBuilder::new(ext_cfg, dense_mode)?;

    // Stage 1: stream nodes into ExternalNodeBuilder (O(budget) RAM).
    {
        let mut line_no = 0usize;
        let (col_dense_id, col_key, col_label, col_name, attr_cols) = if cfg.no_header {
            match cfg.id_mode {
                IdMode::DenseU32 => (Some(0usize), 1usize, Some(2usize), Some(3usize), Vec::new()),
                IdMode::Key => (None, 0usize, Some(1usize), Some(2usize), Vec::new()),
            }
        } else {
            let Some(mut headers) = read_csv_record(&mut nodes_reader, cfg.delimiter, &mut line_no)? else {
                return Err(io::Error::new(ErrorKind::InvalidData, "nodes.csv is empty"));
            };
            if let Some(first) = headers.first_mut() {
                *first = first.trim_start_matches('\u{FEFF}').to_string();
            }
            let (col_dense_id, col_key) = match cfg.id_mode {
                IdMode::DenseU32 => {
                    let cid = find_col(&headers, &["id", "node_id", "key", "node_key"]).ok_or_else(|| {
                        io::Error::new(ErrorKind::InvalidData, "nodes.csv missing required 'id'/'key' column")
                    })?;
                    let ckey = find_col(&headers, &["key", "node_key", "host", "domain"]).unwrap_or(cid);
                    (Some(cid), ckey)
                }
                IdMode::Key => {
                    let ckey = find_col(&headers, &["key", "id", "node_key"]).ok_or_else(|| {
                        io::Error::new(ErrorKind::InvalidData, "nodes.csv missing required 'key' column")
                    })?;
                    (None, ckey)
                }
            };
            let col_label = find_col(&headers, &["label", "type", "kind"]);
            let col_name = find_col(&headers, &["name", "display_name", "title"]);
            let attr_cols: Vec<(usize, String, bool)> = headers
                .iter()
                .enumerate()
                .filter(|&(i, _)| {
                    Some(i) != col_dense_id && Some(i) != Some(col_key) && Some(i) != col_label && Some(i) != col_name
                })
                .map(|(i, h)| (i, h.clone(), is_string_col(cfg, h)))
                .collect();
            (col_dense_id, col_key, col_label, col_name, attr_cols)
        };

        let mut is_first_row = cfg.no_header;
        let mut row_attrs: Vec<(String, AttrValue)> = Vec::new();
        while let Some(mut row) = read_csv_record(&mut nodes_reader, cfg.delimiter, &mut line_no)
            .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.csv:{line_no}: {e}")))?
        {
            if is_first_row {
                is_first_row = false;
                if let Some(first) = row.first_mut() {
                    *first = first.trim_start_matches('\u{FEFF}').to_string();
                }
            }
            if row.len() == 1 && row[0].trim().is_empty() {
                continue;
            }
            if let Some(cid) = col_dense_id {
                let id_raw = row.get(cid).map_or("", String::as_str).trim();
                let parsed_id: u32 = id_raw.parse().map_err(|e| {
                    io::Error::new(
                        ErrorKind::InvalidData,
                        format!("nodes.csv:{line_no}: invalid dense u32 id '{id_raw}': {e}"),
                    )
                })?;
                let expected = node_builder.raw_count();
                if parsed_id != expected {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!(
                            "nodes.csv:{line_no}: dense-u32 node IDs must be sequential 0..N-1 (got {parsed_id}, expected {expected})"
                        ),
                    ));
                }
            }
            let key_raw = row.get(col_key).map_or("", String::as_str).trim();
            let key = if key_raw.is_empty()
                && let Some(cid) = col_dense_id
            {
                row.get(cid).map_or("", String::as_str).trim()
            } else {
                key_raw
            };
            if key.is_empty() {
                return Err(io::Error::new(ErrorKind::InvalidData, format!("nodes.csv:{line_no}: empty key")));
            }
            let lbl_name = col_label
                .and_then(|c| row.get(c))
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .unwrap_or(cfg.default_label.as_str());
            let lid = resolve_or_add_label(&mut schema, lbl_name, infer)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.csv:{line_no}: {e}")))?;
            let name = col_name.and_then(|c| row.get(c)).map_or("", String::as_str).trim();

            let mut hot_code = None;
            let mut hot_score = None;
            row_attrs.clear();
            for (col_idx, attr_name, force_str) in &attr_cols {
                if let Some(raw) = row.get(*col_idx) {
                    let v = raw.trim();
                    if !v.is_empty() {
                        let av = if *force_str { AttrValue::String(v.to_string()) } else { parse_attr_auto(v) };
                        if is_node_code_col(attr_name)
                            && let Some(code) = attr_to_node_code(&av)
                        {
                            hot_code = Some(code);
                        } else if is_node_score_col(attr_name)
                            && let Some(score) = attr_to_node_score(&av)
                        {
                            hot_score = Some(score);
                        }
                        row_attrs.push((attr_name.clone(), av));
                    }
                }
            }
            let seq_id = node_builder.push_node(lid, key, name, hot_code, hot_score)?;
            for (k, av) in row_attrs.drain(..) {
                node_builder.push_node_attr(seq_id, &k, &av)?;
            }
        }
    }

    let mut nodes = node_builder.finalize(cfg.dedup_nodes, false)?;
    let mut builder = ExternalCsrBuilder::new(nodes.node_count as usize, ext_cfg.clone())?;

    // Parse edges header (or positional columns when no_header).
    let mut line_no = 0usize;
    let (col_src, col_dst, col_type, col_weight, attr_cols) = if cfg.no_header {
        (0usize, 1usize, Some(2usize), Some(3usize), Vec::new())
    } else {
        let Some(mut headers) = read_csv_record(&mut edges_reader, cfg.delimiter, &mut line_no)? else {
            return Err(io::Error::new(ErrorKind::InvalidData, "edges.csv is empty"));
        };
        if let Some(first) = headers.first_mut() {
            *first = first.trim_start_matches('\u{FEFF}').to_string();
        }
        let col_src = find_col(&headers, &["src", "from", "source"])
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "edges.csv missing required 'src' column"))?;
        let col_dst = find_col(&headers, &["dst", "to", "target"])
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "edges.csv missing required 'dst' column"))?;
        let col_type = find_col(&headers, &["type", "edge_type", "rel", "relation"]);
        let col_weight = find_col(&headers, &["weight", "cost"]);
        let attr_cols: Vec<(usize, String, bool)> = headers
            .iter()
            .enumerate()
            .filter(|&(i, _)| {
                Some(i) != Some(col_src) && Some(i) != Some(col_dst) && Some(i) != col_type && Some(i) != col_weight
            })
            .map(|(i, h)| (i, h.clone(), is_string_col(cfg, h)))
            .collect();
        (col_src, col_dst, col_type, col_weight, attr_cols)
    };

    let mut is_first_row = cfg.no_header;
    if dense_mode {
        // Dense pre-indexed fast path: bypass Stage 2 hash-join completely (O(1) RAM per edge!).
        let node_count = nodes.node_count;
        while let Some(mut row) = read_csv_record(&mut edges_reader, cfg.delimiter, &mut line_no)
            .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: {e}")))?
        {
            if is_first_row {
                is_first_row = false;
                if let Some(first) = row.first_mut() {
                    *first = first.trim_start_matches('\u{FEFF}').to_string();
                }
            }
            if row.len() == 1 && row[0].trim().is_empty() {
                continue;
            }
            let src_raw = row.get(col_src).map_or("", String::as_str).trim();
            let dst_raw = row.get(col_dst).map_or("", String::as_str).trim();
            let u: NodeId = src_raw.parse().map_err(|e| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.csv:{line_no}: invalid dense u32 src '{src_raw}': {e}"),
                )
            })?;
            let v: NodeId = dst_raw.parse().map_err(|e| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.csv:{line_no}: invalid dense u32 dst '{dst_raw}': {e}"),
                )
            })?;
            if u >= node_count || v >= node_count {
                if cfg.skip_dangling {
                    continue;
                }
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.csv:{line_no}: dense edge ({u}, {v}) out of bounds for node_count={node_count}"),
                ));
            }
            if u == v {
                continue;
            }
            let et_name = col_type
                .and_then(|c| row.get(c))
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .unwrap_or(cfg.default_edge_type.as_str());
            let et_id = resolve_or_add_edge_type(&mut schema, et_name, infer, cfg.default_weight)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: {e}")))?;
            let weight = parse_csv_edge_weight(col_weight, &row, line_no)?;
            let mut row_ts = None;
            let mut row_amt = None;
            for (col_idx, attr_name, force_str) in &attr_cols {
                if let Some(raw) = row.get(*col_idx) {
                    let val = raw.trim();
                    if !val.is_empty() {
                        let av = if *force_str { AttrValue::String(val.to_string()) } else { parse_attr_auto(val) };
                        if is_timestamp_col(attr_name)
                            && let Some(ts) = attr_to_timestamp(&av)
                        {
                            row_ts = Some(ts);
                        } else if is_amount_col(attr_name)
                            && let Some(amt) = attr_to_amount(&av)
                        {
                            row_amt = Some(amt);
                        }
                        builder.push_edge_attr(u, v, et_id, attr_name, &av)?;
                    }
                }
            }
            builder.push_edge(u, v, et_id, weight, row_ts, row_amt)?;
        }
    } else {
        // Stage 2: partition incoming edges by hash(src_key) % P, then 2-pass partitioned hash-join.
        let num_hp = nodes.num_hp;
        let mask = num_hp - 1;
        let mut src_sinks = PartitionedByteSinks::new(&nodes.work_dir, "edge_src_p", num_hp, nodes.budget);

        while let Some(mut row) = read_csv_record(&mut edges_reader, cfg.delimiter, &mut line_no)
            .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: {e}")))?
        {
            if is_first_row {
                is_first_row = false;
                if let Some(first) = row.first_mut() {
                    *first = first.trim_start_matches('\u{FEFF}').to_string();
                }
            }
            if row.len() == 1 && row[0].trim().is_empty() {
                continue;
            }
            let src_raw = row.get(col_src).map_or("", String::as_str).trim();
            let dst_raw = row.get(col_dst).map_or("", String::as_str).trim();
            let et_name = col_type
                .and_then(|c| row.get(c))
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .unwrap_or(cfg.default_edge_type.as_str());
            let et_id = resolve_or_add_edge_type(&mut schema, et_name, infer, cfg.default_weight)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: {e}")))?;
            let weight = parse_csv_edge_weight(col_weight, &row, line_no)?;

            let mut row_ts = None;
            let mut row_amt = None;
            let mut attrs = Vec::new();
            for (col_idx, attr_name, force_str) in &attr_cols {
                if let Some(raw) = row.get(*col_idx) {
                    let val = raw.trim();
                    if !val.is_empty() {
                        let av = if *force_str { AttrValue::String(val.to_string()) } else { parse_attr_auto(val) };
                        if is_timestamp_col(attr_name)
                            && let Some(ts) = attr_to_timestamp(&av)
                        {
                            row_ts = Some(ts);
                        } else if is_amount_col(attr_name)
                            && let Some(amt) = attr_to_amount(&av)
                        {
                            row_amt = Some(amt);
                        }
                        attrs.push((attr_name.clone(), av));
                    }
                }
            }
            let (_, src_key) = split_endpoint_spec(src_raw, &schema);
            let p = hash_slot(fnv1a_64(src_key.as_bytes()), mask);
            let rec = StagedEdgeRec {
                line_no: line_no as u64,
                src_raw: src_raw.to_string(),
                dst_raw: dst_raw.to_string(),
                et_id,
                weight,
                ts: row_ts,
                amt: row_amt,
                attrs,
            };
            encode_src_edge(&mut src_sinks.bufs[p], &rec);
            src_sinks.maybe_flush(p)?;
        }

        nodes.join_staged_edges(src_sinks, &schema, cfg.skip_dangling, "edges.csv", &mut builder)?;
    }

    ensure_default_profile(&mut schema)?;
    builder.finish_external_to_file(out_path, &schema, nodes, cfg.dataset.clone())
}

/// Disk-spilling edges-only CSV importer deriving unique nodes out-of-core via partitioned hash dedup.
///
/// # Errors
///
/// Returns an I/O error if reading `edges_path`, parsing CSV rows, or writing `out_path` fails.
pub fn external_import_edges_only_csv(
    edges_path: &Path,
    out_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
    ext_cfg: &ExternalBuildConfig,
) -> io::Result<ExternalBuildStats> {
    let file = File::open(edges_path)?;
    let reader = BufReader::with_capacity(1 << 18, file);
    external_import_edges_only_csv_reader(reader, out_path, schema, cfg, ext_cfg)
}

/// Disk-spilling edges-only CSV importer accepting any [`BufRead`] edge stream (e.g. `stdin` or `.gz` shards).
///
/// # Errors
///
/// Returns an I/O error if reading the stream, parsing CSV rows, or writing `out_path` fails.
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
pub fn external_import_edges_only_csv_reader<R: BufRead>(
    mut edges_reader: R,
    out_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
    ext_cfg: &ExternalBuildConfig,
) -> io::Result<ExternalBuildStats> {
    let infer = schema.is_none();
    let mut schema = schema.unwrap_or_else(|| Schema::new(0.5));
    let mut line_no = 0usize;
    let (col_src, col_dst, col_type, col_weight, attr_cols) = if cfg.no_header {
        (0usize, 1usize, Some(2usize), Some(3usize), Vec::new())
    } else {
        let Some(mut headers) = read_csv_record(&mut edges_reader, cfg.delimiter, &mut line_no)? else {
            return Err(io::Error::new(ErrorKind::InvalidData, "edges.csv is empty"));
        };
        if let Some(first) = headers.first_mut() {
            *first = first.trim_start_matches('\u{FEFF}').to_string();
        }
        let col_src = find_col(&headers, &["src", "from", "source"])
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "edges.csv missing required 'src' column"))?;
        let col_dst = find_col(&headers, &["dst", "to", "target"])
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "edges.csv missing required 'dst' column"))?;
        let col_type = find_col(&headers, &["type", "edge_type", "rel", "relation"]);
        let col_weight = find_col(&headers, &["weight", "cost"]);
        let attr_cols: Vec<(usize, String, bool)> = headers
            .iter()
            .enumerate()
            .filter(|&(i, _)| {
                Some(i) != Some(col_src) && Some(i) != Some(col_dst) && Some(i) != col_type && Some(i) != col_weight
            })
            .map(|(i, h)| (i, h.clone(), is_string_col(cfg, h)))
            .collect();
        (col_src, col_dst, col_type, col_weight, attr_cols)
    };

    let mut is_first_row = cfg.no_header;

    if cfg.id_mode == IdMode::DenseU32 {
        // Stream dense edges into a single temporary binary file to discover max_id, then synthesize nodes 0..=max_id.
        let stage_guard = SpillDirGuard::create(&ext_cfg.spill_dir)?;
        let stage_path = stage_guard.path().join("dense_edges.bin");
        let mut max_id = 0u32;
        let mut any_edge = false;
        {
            let mut w = BufWriter::with_capacity(IO_BUF_BYTES, File::create(&stage_path)?);
            let mut rec_buf = Vec::new();
            while let Some(mut row) = read_csv_record(&mut edges_reader, cfg.delimiter, &mut line_no)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: {e}")))?
            {
                if is_first_row {
                    is_first_row = false;
                    if let Some(first) = row.first_mut() {
                        *first = first.trim_start_matches('\u{FEFF}').to_string();
                    }
                }
                if row.len() == 1 && row[0].trim().is_empty() {
                    continue;
                }
                let src_raw = row.get(col_src).map_or("", String::as_str).trim();
                let dst_raw = row.get(col_dst).map_or("", String::as_str).trim();
                let u: NodeId = src_raw.parse().map_err(|e| {
                    io::Error::new(
                        ErrorKind::InvalidData,
                        format!("edges.csv:{line_no}: invalid dense u32 src '{src_raw}': {e}"),
                    )
                })?;
                let v: NodeId = dst_raw.parse().map_err(|e| {
                    io::Error::new(
                        ErrorKind::InvalidData,
                        format!("edges.csv:{line_no}: invalid dense u32 dst '{dst_raw}': {e}"),
                    )
                })?;
                max_id = max_id.max(u).max(v);
                any_edge = true;
                if u == v {
                    continue;
                }
                let et_name = col_type
                    .and_then(|c| row.get(c))
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                    .unwrap_or(cfg.default_edge_type.as_str());
                let et_id = resolve_or_add_edge_type(&mut schema, et_name, infer, cfg.default_weight)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: {e}")))?;
                let weight = parse_csv_edge_weight(col_weight, &row, line_no)?;
                let mut row_ts = None;
                let mut row_amt = None;
                let mut attrs = Vec::new();
                for (col_idx, attr_name, force_str) in &attr_cols {
                    if let Some(raw) = row.get(*col_idx) {
                        let val = raw.trim();
                        if !val.is_empty() {
                            let av = if *force_str { AttrValue::String(val.to_string()) } else { parse_attr_auto(val) };
                            if is_timestamp_col(attr_name)
                                && let Some(ts) = attr_to_timestamp(&av)
                            {
                                row_ts = Some(ts);
                            } else if is_amount_col(attr_name)
                                && let Some(amt) = attr_to_amount(&av)
                            {
                                row_amt = Some(amt);
                            }
                            attrs.push((attr_name.clone(), av));
                        }
                    }
                }
                rec_buf.clear();
                rec_buf.extend_from_slice(&u.to_le_bytes());
                rec_buf.extend_from_slice(&v.to_le_bytes());
                encode_edge_payload(&mut rec_buf, et_id, weight, row_ts, row_amt, &attrs);
                w.write_all(&rec_buf)?;
            }
            w.flush()?;
        }

        let node_count = if any_edge {
            (max_id as usize)
                .checked_add(1)
                .filter(|&n| n < NodeId::MAX as usize)
                .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "dense node_count exceeds u32::MAX - 1"))?
        } else {
            0
        };
        let mut node_builder = ExternalNodeBuilder::new(ext_cfg, true)?;
        if node_count > 0 {
            let def_lid = resolve_or_add_label(&mut schema, &cfg.default_label, infer)?;
            let node_count_u32 = u32::try_from(node_count)
                .map_err(|_| io::Error::new(ErrorKind::InvalidData, "dense node_count exceeds u32::MAX"))?;
            for id in 0..node_count_u32 {
                node_builder.push_node(def_lid, &id.to_string(), "", None, None)?;
            }
        }
        let nodes = node_builder.finalize(false, false)?;
        let mut builder = ExternalCsrBuilder::new(nodes.node_count as usize, ext_cfg.clone())?;
        {
            let mut r = BufReader::with_capacity(IO_BUF_BYTES, File::open(&stage_path)?);
            let mut pair_b = [0u8; 8];
            loop {
                let mut got = 0usize;
                while got < 8 {
                    let n = r.read(&mut pair_b[got..])?;
                    if n == 0 {
                        break;
                    }
                    got += n;
                }
                if got == 0 {
                    break;
                }
                if got != 8 {
                    return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated dense edge stage file"));
                }
                let eof = || io::Error::new(ErrorKind::UnexpectedEof, "truncated dense edge stage file");
                let u = crate::bin_read::read_u32_le(&pair_b, 0).ok_or_else(eof)?;
                let v = crate::bin_read::read_u32_le(&pair_b, 4).ok_or_else(eof)?;
                let (et_id, weight, ts, amt, attrs) = read_edge_payload(&mut r)?;
                for (k, av) in &attrs {
                    builder.push_edge_attr(u, v, et_id, k, av)?;
                }
                builder.push_edge(u, v, et_id, weight, ts, amt)?;
            }
        }
        drop(stage_guard);
        ensure_default_profile(&mut schema)?;
        return builder.finish_external_to_file(out_path, &schema, nodes, cfg.dataset.clone());
    }

    // Key mode edges-only: single-pass edge read discovers node candidates into ExternalNodeBuilder
    // and simultaneously stages edges into `edge_src_p{p}`, then deduplicates nodes + 2-pass joins!
    let mut node_builder = ExternalNodeBuilder::new(ext_cfg, false)?;
    let num_hp = node_builder.num_hash_partitions();
    let mask = num_hp - 1;
    let stage_dir = node_builder.guard.path().to_path_buf();
    let mut src_sinks = PartitionedByteSinks::new(&stage_dir, "edge_src_p", num_hp, ext_cfg.effective_budget());
    let mut default_lid_cache: Option<LabelId> = None;

    while let Some(mut row) = read_csv_record(&mut edges_reader, cfg.delimiter, &mut line_no)
        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: {e}")))?
    {
        if is_first_row {
            is_first_row = false;
            if let Some(first) = row.first_mut() {
                *first = first.trim_start_matches('\u{FEFF}').to_string();
            }
        }
        if row.len() == 1 && row[0].trim().is_empty() {
            continue;
        }
        let src_raw = row.get(col_src).map_or("", String::as_str).trim();
        let dst_raw = row.get(col_dst).map_or("", String::as_str).trim();
        if src_raw.is_empty() || dst_raw.is_empty() {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("edges.csv:{line_no}: empty node reference in edge list"),
            ));
        }

        // Push both endpoints as node candidates (matching NodeArena::resolve_or_insert semantics).
        for endpoint in [src_raw, dst_raw] {
            let (opt_lbl, key) = split_endpoint_for_auto_create(endpoint, &schema);
            let (lid, flags) = if let Some(l) = opt_lbl {
                (l, 0u8)
            } else {
                let dl = if let Some(l) = default_lid_cache {
                    l
                } else {
                    let l = resolve_or_add_label(&mut schema, &cfg.default_label, infer)
                        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: {e}")))?;
                    default_lid_cache = Some(l);
                    l
                };
                (dl, HP_FLAG_BARE)
            };
            node_builder.push_node_with_flags(lid, key, "", None, None, flags)?;
        }

        let et_name = col_type
            .and_then(|c| row.get(c))
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .unwrap_or(cfg.default_edge_type.as_str());
        let et_id = resolve_or_add_edge_type(&mut schema, et_name, infer, cfg.default_weight)
            .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: {e}")))?;
        let weight = parse_csv_edge_weight(col_weight, &row, line_no)?;

        let mut row_ts = None;
        let mut row_amt = None;
        let mut attrs = Vec::new();
        for (col_idx, attr_name, force_str) in &attr_cols {
            if let Some(raw) = row.get(*col_idx) {
                let val = raw.trim();
                if !val.is_empty() {
                    let av = if *force_str { AttrValue::String(val.to_string()) } else { parse_attr_auto(val) };
                    if is_timestamp_col(attr_name)
                        && let Some(ts) = attr_to_timestamp(&av)
                    {
                        row_ts = Some(ts);
                    } else if is_amount_col(attr_name)
                        && let Some(amt) = attr_to_amount(&av)
                    {
                        row_amt = Some(amt);
                    }
                    attrs.push((attr_name.clone(), av));
                }
            }
        }
        let (_, src_key) = split_endpoint_spec(src_raw, &schema);
        let p = hash_slot(fnv1a_64(src_key.as_bytes()), mask);
        let rec = StagedEdgeRec {
            line_no: line_no as u64,
            src_raw: src_raw.to_string(),
            dst_raw: dst_raw.to_string(),
            et_id,
            weight,
            ts: row_ts,
            amt: row_amt,
            attrs,
        };
        encode_src_edge(&mut src_sinks.bufs[p], &rec);
        src_sinks.maybe_flush(p)?;
    }

    let mut nodes = node_builder.finalize(true, true)?;
    let mut builder = ExternalCsrBuilder::new(nodes.node_count as usize, ext_cfg.clone())?;
    nodes.join_staged_edges(src_sinks, &schema, false, "edges.csv", &mut builder)?;
    ensure_default_profile(&mut schema)?;
    builder.finish_external_to_file(out_path, &schema, nodes, cfg.dataset.clone())
}

fn parse_csv_edge_weight(col_weight: Option<usize>, row: &[String], line_no: usize) -> io::Result<Option<f32>> {
    match col_weight.and_then(|c| row.get(c)).map(|s| s.trim()) {
        Some(s) if !s.is_empty() => {
            let w: f32 = s.parse().map_err(|e| {
                io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: invalid weight '{s}': {e}"))
            })?;
            if !w.is_finite() || w <= 0.0 {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.csv:{line_no}: weight must be finite and > 0.0, got {w}"),
                ));
            }
            Ok(Some(w))
        }
        _ => Ok(None),
    }
}

/// Disk-spilling JSONL importer writing directly to `out_path` using [`ExternalNodeBuilder`] +
/// 2-pass partitioned hash-join and [`ExternalCsrBuilder`].
///
/// # Errors
///
/// Returns an I/O error if input files cannot be read, JSONL lines are invalid, or writing `out_path` fails.
pub fn external_import_jsonl(
    nodes_path: &Path,
    edges_path: &Path,
    out_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
    ext_cfg: &ExternalBuildConfig,
) -> io::Result<ExternalBuildStats> {
    let file = File::open(edges_path)?;
    let reader = BufReader::with_capacity(1 << 18, file);
    external_import_jsonl_with_edges_reader(nodes_path, reader, out_path, schema, cfg, ext_cfg)
}

/// Disk-spilling JSONL importer accepting any [`BufRead`] edge stream (e.g. `stdin`).
///
/// # Errors
///
/// Returns an I/O error if reading inputs, parsing JSONL objects, or writing `out_path` fails.
pub fn external_import_jsonl_with_edges_reader<R: BufRead>(
    nodes_path: &Path,
    edges_reader: R,
    out_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
    ext_cfg: &ExternalBuildConfig,
) -> io::Result<ExternalBuildStats> {
    let file = File::open(nodes_path)?;
    let nodes_reader = BufReader::with_capacity(1 << 18, file);
    external_import_jsonl_with_readers(nodes_reader, edges_reader, out_path, schema, cfg, ext_cfg)
}

/// Disk-spilling JSONL importer accepting arbitrary [`BufRead`] streams for both nodes and edges.
///
/// # Errors
///
/// Returns an I/O error if reading streams, parsing JSONL objects, resolving nodes, or writing `out_path` fails.
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
pub fn external_import_jsonl_with_readers<RN: BufRead, RE: BufRead>(
    nodes_reader: RN,
    edges_reader: RE,
    out_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
    ext_cfg: &ExternalBuildConfig,
) -> io::Result<ExternalBuildStats> {
    let infer = schema.is_none();
    let mut schema = schema.unwrap_or_else(|| Schema::new(0.5));
    let dense_mode = cfg.id_mode == IdMode::DenseU32;
    let mut node_builder = ExternalNodeBuilder::new(ext_cfg, dense_mode)?;

    {
        let mut row_attrs: Vec<(String, AttrValue)> = Vec::new();
        for (idx, line_res) in nodes_reader.lines().enumerate() {
            let line_no = idx + 1;
            let raw = line_res?;
            let line = if line_no == 1 { raw.trim_start_matches('\u{FEFF}') } else { raw.as_str() };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let obj = parse_json_object(trimmed)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.jsonl:{line_no}: {e}")))?;
            if dense_mode {
                let id_str = obj.get_key("id").or_else(|| obj.get_key("key")).ok_or_else(|| {
                    io::Error::new(ErrorKind::InvalidData, format!("nodes.jsonl:{line_no}: missing 'id'"))
                })?;
                let parsed_id: u32 = id_str.trim().parse().map_err(|e| {
                    io::Error::new(
                        ErrorKind::InvalidData,
                        format!("nodes.jsonl:{line_no}: invalid dense u32 id '{id_str}': {e}"),
                    )
                })?;
                let expected = node_builder.raw_count();
                if parsed_id != expected {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!(
                            "nodes.jsonl:{line_no}: dense-u32 node IDs must be sequential 0..N-1 (got {parsed_id}, expected {expected})"
                        ),
                    ));
                }
            }
            let key = obj.get_key("key").or_else(|| obj.get_key("id")).ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidData, format!("nodes.jsonl:{line_no}: missing or empty 'key'"))
            })?;
            let lbl_name = obj.get_str("label").unwrap_or(cfg.default_label.as_str());
            let lid = resolve_or_add_label(&mut schema, lbl_name, infer)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.jsonl:{line_no}: {e}")))?;
            let name = obj.get_str("name").unwrap_or("");

            let mut hot_code = None;
            let mut hot_score = None;
            row_attrs.clear();
            for (k, v) in &obj.fields {
                if matches!(k.as_str(), "key" | "id" | "label" | "name") {
                    continue;
                }
                match v {
                    JsonVal::Attr(av) => {
                        let av = coerce_attr_if_string(cfg, k, av);
                        if is_node_code_col(k)
                            && let Some(code) = attr_to_node_code(&av)
                        {
                            hot_code = Some(code);
                        } else if is_node_score_col(k)
                            && let Some(score) = attr_to_node_score(&av)
                        {
                            hot_score = Some(score);
                        }
                        row_attrs.push((k.clone(), av));
                    }
                    JsonVal::Obj(nested) if k == "attrs" || k == "properties" => {
                        for (nk, nv) in nested {
                            let nv = coerce_attr_if_string(cfg, nk, nv);
                            if is_node_code_col(nk)
                                && let Some(code) = attr_to_node_code(&nv)
                            {
                                hot_code = Some(code);
                            } else if is_node_score_col(nk)
                                && let Some(score) = attr_to_node_score(&nv)
                            {
                                hot_score = Some(score);
                            }
                            row_attrs.push((nk.clone(), nv));
                        }
                    }
                    JsonVal::Obj(_) | JsonVal::Null => {}
                }
            }
            let seq_id = node_builder.push_node(lid, &key, name, hot_code, hot_score)?;
            for (k, av) in row_attrs.drain(..) {
                node_builder.push_node_attr(seq_id, &k, &av)?;
            }
        }
    }

    let mut nodes = node_builder.finalize(cfg.dedup_nodes, false)?;
    let mut builder = ExternalCsrBuilder::new(nodes.node_count as usize, ext_cfg.clone())?;

    if dense_mode {
        let node_count = nodes.node_count;
        for (idx, line_res) in edges_reader.lines().enumerate() {
            let line_no = idx + 1;
            let raw = line_res?;
            let line = if line_no == 1 { raw.trim_start_matches('\u{FEFF}') } else { raw.as_str() };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let obj = parse_json_object(trimmed)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: {e}")))?;
            let src_raw =
                obj.get_key("src").or_else(|| obj.get_key("from")).or_else(|| obj.get_key("source")).ok_or_else(
                    || io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: missing 'src'")),
                )?;
            let dst_raw =
                obj.get_key("dst").or_else(|| obj.get_key("to")).or_else(|| obj.get_key("target")).ok_or_else(
                    || io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: missing 'dst'")),
                )?;
            let u: NodeId = src_raw.trim().parse().map_err(|e| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.jsonl:{line_no}: invalid dense u32 src '{src_raw}': {e}"),
                )
            })?;
            let v: NodeId = dst_raw.trim().parse().map_err(|e| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.jsonl:{line_no}: invalid dense u32 dst '{dst_raw}': {e}"),
                )
            })?;
            if u >= node_count || v >= node_count {
                if cfg.skip_dangling {
                    continue;
                }
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.jsonl:{line_no}: dense edge ({u}, {v}) out of bounds for node_count={node_count}"),
                ));
            }
            if u == v {
                continue;
            }
            let (et_id, weight, row_ts, row_amt, attrs) =
                parse_jsonl_edge_fields(&obj, &mut schema, infer, cfg, line_no)?;
            for (k, av) in &attrs {
                builder.push_edge_attr(u, v, et_id, k, av)?;
            }
            builder.push_edge(u, v, et_id, weight, row_ts, row_amt)?;
        }
    } else {
        let num_hp = nodes.num_hp;
        let mask = num_hp - 1;
        let mut src_sinks = PartitionedByteSinks::new(&nodes.work_dir, "edge_src_p", num_hp, nodes.budget);

        for (idx, line_res) in edges_reader.lines().enumerate() {
            let line_no = idx + 1;
            let raw = line_res?;
            let line = if line_no == 1 { raw.trim_start_matches('\u{FEFF}') } else { raw.as_str() };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let obj = parse_json_object(trimmed)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: {e}")))?;
            let src_raw =
                obj.get_key("src").or_else(|| obj.get_key("from")).or_else(|| obj.get_key("source")).ok_or_else(
                    || io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: missing 'src'")),
                )?;
            let dst_raw =
                obj.get_key("dst").or_else(|| obj.get_key("to")).or_else(|| obj.get_key("target")).ok_or_else(
                    || io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: missing 'dst'")),
                )?;
            let (et_id, weight, row_ts, row_amt, attrs) =
                parse_jsonl_edge_fields(&obj, &mut schema, infer, cfg, line_no)?;
            let (_, src_key) = split_endpoint_spec(&src_raw, &schema);
            let p = hash_slot(fnv1a_64(src_key.as_bytes()), mask);
            let rec = StagedEdgeRec {
                line_no: line_no as u64,
                src_raw,
                dst_raw,
                et_id,
                weight,
                ts: row_ts,
                amt: row_amt,
                attrs,
            };
            encode_src_edge(&mut src_sinks.bufs[p], &rec);
            src_sinks.maybe_flush(p)?;
        }

        nodes.join_staged_edges(src_sinks, &schema, cfg.skip_dangling, "edges.jsonl", &mut builder)?;
    }

    ensure_default_profile(&mut schema)?;
    builder.finish_external_to_file(out_path, &schema, nodes, cfg.dataset.clone())
}

/// Disk-spilling edges-only JSONL importer deriving unique nodes out-of-core.
///
/// # Errors
///
/// Returns an I/O error if reading `edges_path`, parsing JSONL lines, or writing `out_path` fails.
pub fn external_import_edges_only_jsonl(
    edges_path: &Path,
    out_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
    ext_cfg: &ExternalBuildConfig,
) -> io::Result<ExternalBuildStats> {
    let file = File::open(edges_path)?;
    let reader = BufReader::with_capacity(1 << 18, file);
    external_import_edges_only_jsonl_reader(reader, out_path, schema, cfg, ext_cfg)
}

/// Disk-spilling edges-only JSONL importer accepting any [`BufRead`] edge stream.
///
/// # Errors
///
/// Returns an I/O error if reading the stream, parsing JSONL lines, or writing `out_path` fails.
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
pub fn external_import_edges_only_jsonl_reader<R: BufRead>(
    edges_reader: R,
    out_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
    ext_cfg: &ExternalBuildConfig,
) -> io::Result<ExternalBuildStats> {
    let infer = schema.is_none();
    let mut schema = schema.unwrap_or_else(|| Schema::new(0.5));

    if cfg.id_mode == IdMode::DenseU32 {
        let stage_guard = SpillDirGuard::create(&ext_cfg.spill_dir)?;
        let stage_path = stage_guard.path().join("dense_edges_jsonl.bin");
        let mut max_id = 0u32;
        let mut any_edge = false;
        {
            let mut w = BufWriter::with_capacity(IO_BUF_BYTES, File::create(&stage_path)?);
            let mut rec_buf = Vec::new();
            for (idx, line_res) in edges_reader.lines().enumerate() {
                let line_no = idx + 1;
                let raw = line_res?;
                let line = if line_no == 1 { raw.trim_start_matches('\u{FEFF}') } else { raw.as_str() };
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let obj = parse_json_object(trimmed)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: {e}")))?;
                let src_raw =
                    obj.get_key("src").or_else(|| obj.get_key("from")).or_else(|| obj.get_key("source")).ok_or_else(
                        || io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: missing 'src'")),
                    )?;
                let dst_raw =
                    obj.get_key("dst").or_else(|| obj.get_key("to")).or_else(|| obj.get_key("target")).ok_or_else(
                        || io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: missing 'dst'")),
                    )?;
                let u: NodeId = src_raw.trim().parse().map_err(|e| {
                    io::Error::new(
                        ErrorKind::InvalidData,
                        format!("edges.jsonl:{line_no}: invalid dense u32 src '{src_raw}': {e}"),
                    )
                })?;
                let v: NodeId = dst_raw.trim().parse().map_err(|e| {
                    io::Error::new(
                        ErrorKind::InvalidData,
                        format!("edges.jsonl:{line_no}: invalid dense u32 dst '{dst_raw}': {e}"),
                    )
                })?;
                max_id = max_id.max(u).max(v);
                any_edge = true;
                if u == v {
                    continue;
                }
                let (et_id, weight, row_ts, row_amt, attrs) =
                    parse_jsonl_edge_fields(&obj, &mut schema, infer, cfg, line_no)?;
                rec_buf.clear();
                rec_buf.extend_from_slice(&u.to_le_bytes());
                rec_buf.extend_from_slice(&v.to_le_bytes());
                encode_edge_payload(&mut rec_buf, et_id, weight, row_ts, row_amt, &attrs);
                w.write_all(&rec_buf)?;
            }
            w.flush()?;
        }

        let node_count = if any_edge {
            (max_id as usize)
                .checked_add(1)
                .filter(|&n| n < NodeId::MAX as usize)
                .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "dense node_count exceeds u32::MAX - 1"))?
        } else {
            0
        };
        let mut node_builder = ExternalNodeBuilder::new(ext_cfg, true)?;
        if node_count > 0 {
            let def_lid = resolve_or_add_label(&mut schema, &cfg.default_label, infer)?;
            let node_count_u32 = u32::try_from(node_count)
                .map_err(|_| io::Error::new(ErrorKind::InvalidData, "dense node_count exceeds u32::MAX"))?;
            for id in 0..node_count_u32 {
                node_builder.push_node(def_lid, &id.to_string(), "", None, None)?;
            }
        }
        let nodes = node_builder.finalize(false, false)?;
        let mut builder = ExternalCsrBuilder::new(nodes.node_count as usize, ext_cfg.clone())?;
        {
            let mut r = BufReader::with_capacity(IO_BUF_BYTES, File::open(&stage_path)?);
            let mut pair_b = [0u8; 8];
            loop {
                let mut got = 0usize;
                while got < 8 {
                    let n = r.read(&mut pair_b[got..])?;
                    if n == 0 {
                        break;
                    }
                    got += n;
                }
                if got == 0 {
                    break;
                }
                if got != 8 {
                    return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated dense edge stage file"));
                }
                let eof = || io::Error::new(ErrorKind::UnexpectedEof, "truncated dense edge stage file");
                let u = crate::bin_read::read_u32_le(&pair_b, 0).ok_or_else(eof)?;
                let v = crate::bin_read::read_u32_le(&pair_b, 4).ok_or_else(eof)?;
                let (et_id, weight, ts, amt, attrs) = read_edge_payload(&mut r)?;
                for (k, av) in &attrs {
                    builder.push_edge_attr(u, v, et_id, k, av)?;
                }
                builder.push_edge(u, v, et_id, weight, ts, amt)?;
            }
        }
        drop(stage_guard);
        ensure_default_profile(&mut schema)?;
        return builder.finish_external_to_file(out_path, &schema, nodes, cfg.dataset.clone());
    }

    let mut node_builder = ExternalNodeBuilder::new(ext_cfg, false)?;
    let num_hp = node_builder.num_hash_partitions();
    let mask = num_hp - 1;
    let stage_dir = node_builder.guard.path().to_path_buf();
    let mut src_sinks = PartitionedByteSinks::new(&stage_dir, "edge_src_p", num_hp, ext_cfg.effective_budget());
    let mut default_lid_cache: Option<LabelId> = None;

    for (idx, line_res) in edges_reader.lines().enumerate() {
        let line_no = idx + 1;
        let raw = line_res?;
        let line = if line_no == 1 { raw.trim_start_matches('\u{FEFF}') } else { raw.as_str() };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let obj = parse_json_object(trimmed)
            .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: {e}")))?;
        let src_raw =
            obj.get_key("src").or_else(|| obj.get_key("from")).or_else(|| obj.get_key("source")).ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: missing 'src'"))
            })?;
        let dst_raw =
            obj.get_key("dst").or_else(|| obj.get_key("to")).or_else(|| obj.get_key("target")).ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: missing 'dst'"))
            })?;

        for endpoint in [&src_raw, &dst_raw] {
            let (opt_lbl, key) = split_endpoint_for_auto_create(endpoint, &schema);
            let (lid, flags) = if let Some(l) = opt_lbl {
                (l, 0u8)
            } else {
                let dl = if let Some(l) = default_lid_cache {
                    l
                } else {
                    let l = resolve_or_add_label(&mut schema, &cfg.default_label, infer)
                        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: {e}")))?;
                    default_lid_cache = Some(l);
                    l
                };
                (dl, HP_FLAG_BARE)
            };
            node_builder.push_node_with_flags(lid, key, "", None, None, flags)?;
        }

        let (et_id, weight, row_ts, row_amt, attrs) = parse_jsonl_edge_fields(&obj, &mut schema, infer, cfg, line_no)?;
        let (_, src_key) = split_endpoint_spec(&src_raw, &schema);
        let p = hash_slot(fnv1a_64(src_key.as_bytes()), mask);
        let rec =
            StagedEdgeRec { line_no: line_no as u64, src_raw, dst_raw, et_id, weight, ts: row_ts, amt: row_amt, attrs };
        encode_src_edge(&mut src_sinks.bufs[p], &rec);
        src_sinks.maybe_flush(p)?;
    }

    let mut nodes = node_builder.finalize(true, true)?;
    let mut builder = ExternalCsrBuilder::new(nodes.node_count as usize, ext_cfg.clone())?;
    nodes.join_staged_edges(src_sinks, &schema, false, "edges.jsonl", &mut builder)?;
    ensure_default_profile(&mut schema)?;
    builder.finish_external_to_file(out_path, &schema, nodes, cfg.dataset.clone())
}

#[expect(clippy::type_complexity, reason = "internal tuple/generic signature avoids one-off wrapper types")]
fn parse_jsonl_edge_fields(
    obj: &crate::ingest::JsonObj,
    schema: &mut Schema,
    infer: bool,
    cfg: &CsvImportConfig,
    line_no: usize,
) -> io::Result<(EdgeTypeId, Option<f32>, Option<i64>, Option<f64>, Vec<(String, AttrValue)>)> {
    let et_name = obj
        .get_str("type")
        .or_else(|| obj.get_str("edge_type"))
        .or_else(|| obj.get_str("rel"))
        .unwrap_or(cfg.default_edge_type.as_str());
    let et_id = resolve_or_add_edge_type(schema, et_name, infer, cfg.default_weight)
        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: {e}")))?;
    let weight = match obj.get_f64("weight").or_else(|| obj.get_f64("cost")) {
        Some(wf) => {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "RGRAPH01 stores edge weights as IEEE-754 f32 with finiteness/positivity check"
            )]
            let w = wf as f32;
            if !w.is_finite() || w <= 0.0 {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.jsonl:{line_no}: weight must be finite and > 0.0, got {w}"),
                ));
            }
            Some(w)
        }
        None => None,
    };

    let mut row_ts = None;
    let mut row_amt = None;
    let mut attrs = Vec::new();
    for (k, val) in &obj.fields {
        if matches!(
            k.as_str(),
            "src" | "from" | "source" | "dst" | "to" | "target" | "type" | "edge_type" | "rel" | "weight" | "cost"
        ) {
            continue;
        }
        match val {
            JsonVal::Attr(av) => {
                let av = coerce_attr_if_string(cfg, k, av);
                if is_timestamp_col(k)
                    && let Some(ts) = attr_to_timestamp(&av)
                {
                    row_ts = Some(ts);
                } else if is_amount_col(k)
                    && let Some(amt) = attr_to_amount(&av)
                {
                    row_amt = Some(amt);
                }
                attrs.push((k.clone(), av));
            }
            JsonVal::Obj(nested) if k == "attrs" || k == "properties" => {
                for (nk, nv) in nested {
                    let nv = coerce_attr_if_string(cfg, nk, nv);
                    if is_timestamp_col(nk)
                        && let Some(ts) = attr_to_timestamp(&nv)
                    {
                        row_ts = Some(ts);
                    } else if is_amount_col(nk)
                        && let Some(amt) = attr_to_amount(&nv)
                    {
                        row_amt = Some(amt);
                    }
                    attrs.push((nk.clone(), nv));
                }
            }
            JsonVal::Obj(_) | JsonVal::Null => {}
        }
    }
    Ok((et_id, weight, row_ts, row_amt, attrs))
}
