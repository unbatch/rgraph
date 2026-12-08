//! Disk-spilling external merge-sort CSR builder and chunked string-dictionary builder.
//!
//! Enables constructing 500M+ node / 5B+ edge `RGRAPH01` snapshots on 32–64 GiB
//! build machines without holding full intermediate edge arrays, unsorted CSR arrays, or full
//! attribute string dictionaries in RAM:
//!
//! - [`ChunkedStringDictBuilder`]: interns strings in RAM-bounded chunks, spills sorted runs to
//!   disk, and performs a streaming k-way merge to emit globally deduplicated `dict.blob` /
//!   `dict.off` files plus compact per-run ID remapping tables.
//! - Disk-spilling node/edge attribute builders: combine [`ChunkedStringDictBuilder`] with bounded
//!   external merge-sort over attribute rows so cold attributes never require full in-memory sorting.
//! - [`ExternalCsrBuilder`]: routes forward and reverse half-arcs into range-partitioned sorted
//!   spill runs on disk and streams a k-way merge per partition directly into checksummed CSR
//!   section files (`csr.off`, `csr.adj`, `csr.etype`, `node.penalty`, optional `arc_weights`,
//!   `arc_timestamps`, `arc_amounts`) before assembling the final snapshot via streaming section
//!   emission.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::fs::{self, File, OpenOptions as FsOpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::attrs::{AttrValue, ValueTag, edge_pair_key, parse_attr_auto};
use crate::csr_codec::{self, RowEncodeScratch};
use crate::graph::{Graph, NodeId, arc_code};
use crate::hash::{FNV1A_64_OFFSET, crc32c_update, fnv1a_64, fnv1a_64_update};
use crate::hot_cols::{
    MISSING_AMOUNT, MISSING_TIMESTAMP, UNSET_NODE_CODE, UNSET_NODE_SCORE, attr_to_amount, attr_to_node_code,
    attr_to_node_score, attr_to_timestamp, is_amount_col, is_node_code_col, is_node_score_col, is_timestamp_col,
};
use crate::ingest::{
    CsvImportConfig, IdMode, JsonVal, NodeArena, coerce_attr_if_string, ensure_default_profile, find_col,
    is_string_col, parse_json_object, read_csv_record, resolve_or_add_edge_type, resolve_or_add_label,
};
use crate::label_index::{LabelIndex, StreamingLabelIndexBuilder};
use crate::pack::{
    COMPAT_FLAG_CHECKSUM_CRC32C, COMPAT_FLAG_SORTED_CSR, ChecksumAlgo, INCOMPAT_FLAG_COMPRESSED_CSR, PackOptions,
    SectionKind, StreamingSnapshotWriter, encode_graph_stats,
};
use crate::region::as_bytes;
use crate::schema::{EdgeTypeId, LabelId, Schema};
use crate::snapshot::{KEY_RADIX_MIN_NODES, KEY_RADIX_STRIDE, Provenance, build_key_radix};

static SPILL_DIR_SEQ: AtomicU64 = AtomicU64::new(1);

const MIN_MEMORY_BUDGET_BYTES: usize = 64 * 1024;
const DEFAULT_MEMORY_BUDGET_BYTES: usize = 256 * 1024 * 1024;
const IO_BUF_BYTES: usize = 256 * 1024;
/// Maximum simultaneous open input run files during any single-worker k-way external merge pass.
/// Keeps OS file descriptor usage strictly bounded even for 5B+ edge / 1000+ run builds.
const MAX_MERGE_FANIN: usize = 64;
/// Maximum number of node-range partitions for external CSR construction.
const MAX_PARTITIONS: usize = 4096;

/// Per-run column presence bitmask stored as a 1-byte prefix before each spilled run slice.
const RUN_COL_WEIGHT: u8 = 1 << 0;
const RUN_COL_TS: u8 = 1 << 1;
const RUN_COL_AMOUNT: u8 = 1 << 2;

/// Configuration for disk-spilling external snapshot construction.
#[derive(Debug, Clone)]
pub struct ExternalBuildConfig {
    /// Directory where temporary spill runs and intermediate section files are created.
    pub spill_dir: PathBuf,
    /// Soft RAM ceiling (in bytes) for in-memory edge staging, string-dict chunks, and sort runs.
    /// Clamped to at least 64 KiB.
    pub memory_budget_bytes: usize,
    /// Number of node-range partitions used for external merge-sort CSR construction (capped at 4096).
    pub partitions: usize,
    /// Output binary format and checksum options (`RGRAPH01` + `CRC32C` by default).
    pub pack_options: PackOptions,
    /// Worker thread count for parallel run sorting and pipelined k-way merge (`0` = auto `available_parallelism().min(8)`).
    pub threads: usize,
    /// When `true`, emit StreamVByte-4 compressed CSR (`CsrCompOff` + `CsrCompData`) directly during merge.
    pub compress_csr: bool,
}

impl Default for ExternalBuildConfig {
    fn default() -> Self {
        Self {
            spill_dir: std::env::temp_dir(),
            memory_budget_bytes: DEFAULT_MEMORY_BUDGET_BYTES,
            partitions: 16,
            pack_options: PackOptions::default(),
            threads: 0,
            compress_csr: false,
        }
    }
}

impl ExternalBuildConfig {
    #[must_use]
    pub fn with_spill_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.spill_dir = dir.into();
        self
    }

    #[must_use]
    pub fn with_memory_budget_bytes(mut self, bytes: usize) -> Self {
        self.memory_budget_bytes = bytes.max(MIN_MEMORY_BUDGET_BYTES);
        self
    }

    #[must_use]
    pub fn with_partitions(mut self, partitions: usize) -> Self {
        self.partitions = partitions.max(1);
        self
    }

    #[must_use]
    pub const fn with_pack_options(mut self, opts: PackOptions) -> Self {
        self.pack_options = opts;
        self
    }

    #[must_use]
    pub const fn with_threads(mut self, threads: usize) -> Self {
        self.threads = threads;
        self
    }

    #[must_use]
    pub const fn with_compress_csr(mut self, compress_csr: bool) -> Self {
        self.compress_csr = compress_csr;
        self
    }

    #[must_use]
    fn effective_budget(&self) -> usize {
        self.memory_budget_bytes.max(MIN_MEMORY_BUDGET_BYTES)
    }

    #[must_use]
    fn effective_threads(&self) -> usize {
        #[cfg(target_family = "wasm")]
        {
            let _ = self.threads;
            1
        }
        #[cfg(not(target_family = "wasm"))]
        {
            if self.threads == 0 {
                std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get).min(8)
            } else {
                self.threads.min(64)
            }
        }
    }
}

/// Summary statistics returned after an external disk-spilling build completes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExternalBuildStats {
    pub node_count: u32,
    pub edge_count: u64,
    pub file_bytes: u64,
    pub arc_spill_runs: usize,
    pub partitions: usize,
    pub dict_spill_runs: usize,
}

/// RAII temporary workspace directory that deletes all spill files when dropped.
#[derive(Debug)]
struct SpillDirGuard {
    path: PathBuf,
}

impl SpillDirGuard {
    fn create(parent: &Path) -> io::Result<Self> {
        fs::create_dir_all(parent)?;
        let seq = SPILL_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = parent.join(format!(".rgraph-spill-{}-{seq}", std::process::id()));
        fs::create_dir_all(&dir)?;
        Ok(Self { path: dir })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for SpillDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// Buffered file writer that computes the streaming section checksum (`CRC32C` or `FNV-1a-64`)
/// on the fly so no second read pass is needed when assembling the snapshot.
struct ChecksumFileWriter {
    path: PathBuf,
    writer: BufWriter<File>,
    algo: ChecksumAlgo,
    crc_state: u32,
    fnv_state: u64,
    bytes_written: u64,
}

impl ChecksumFileWriter {
    fn create(path: PathBuf, algo: ChecksumAlgo) -> io::Result<Self> {
        let file = File::create(&path)?;
        Ok(Self {
            path,
            writer: BufWriter::with_capacity(IO_BUF_BYTES, file),
            algo,
            crc_state: 0,
            fnv_state: FNV1A_64_OFFSET,
            bytes_written: 0,
        })
    }

    #[inline]
    fn write_bytes(&mut self, data: &[u8]) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        self.writer.write_all(data)?;
        match self.algo {
            ChecksumAlgo::Crc32c => self.crc_state = crc32c_update(self.crc_state, data),
            ChecksumAlgo::Fnv1a64 => self.fnv_state = fnv1a_64_update(self.fnv_state, data),
        }
        self.bytes_written += data.len() as u64;
        Ok(())
    }

    fn finish(mut self) -> io::Result<FinishedFileSection> {
        self.writer.flush()?;
        let checksum = match self.algo {
            ChecksumAlgo::Crc32c => u64::from(self.crc_state),
            ChecksumAlgo::Fnv1a64 => self.fnv_state,
        };
        Ok(FinishedFileSection { path: self.path, byte_len: self.bytes_written, checksum })
    }
}

#[derive(Debug)]
struct FinishedFileSection {
    path: PathBuf,
    byte_len: u64,
    checksum: u64,
}

/// Reference to a string interned in a [`ChunkedStringDictBuilder`] before global k-way merge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkedStrRef {
    pub run_id: u32,
    pub local_id: u32,
}

/// Finalized globally deduplicated string dictionary written to disk alongside per-run ID remaps.
#[derive(Debug)]
pub struct FinishedStringDict {
    pub blob_path: PathBuf,
    pub blob_bytes: u64,
    pub blob_checksum: u64,
    pub off_path: PathBuf,
    pub off_elem_len: u64,
    pub off_bytes: u64,
    pub off_checksum: u64,
    pub spill_runs: usize,
    pub unique_count: u32,
    remap: Vec<Vec<u32>>,
}

impl FinishedStringDict {
    /// Translate a pre-merge `(run_id, local_id)` reference to its final global dictionary ID.
    #[must_use]
    #[inline]
    pub fn resolve(&self, r: ChunkedStrRef) -> u32 {
        self.remap[r.run_id as usize][r.local_id as usize]
    }

    /// Release the in-memory per-run ID remapping table once all referencing rows have been resolved.
    pub fn drop_remap(&mut self) {
        self.remap = Vec::new();
    }
}

/// Disk-spilling chunked string-dictionary builder.
///
/// Interns strings in RAM-bounded chunks (`chunk_bytes`), sorts and spills each chunk to a run
/// file under `work_dir`, then merges all sorted runs with a k-way heap to emit a globally
/// deduplicated `dict.blob` and `dict.off` without holding the full dictionary in RAM.
#[derive(Debug)]
pub struct ChunkedStringDictBuilder {
    work_dir: PathBuf,
    prefix: String,
    chunk_bytes: usize,
    cur_map: HashMap<String, u32>,
    cur_bytes: usize,
    run_paths: Vec<PathBuf>,
    run_lens: Vec<usize>,
}

impl ChunkedStringDictBuilder {
    #[must_use]
    pub fn new(work_dir: PathBuf, prefix: impl Into<String>, chunk_bytes: usize) -> Self {
        Self {
            work_dir,
            prefix: prefix.into(),
            chunk_bytes: chunk_bytes.max(1024),
            cur_map: HashMap::new(),
            cur_bytes: 0,
            run_paths: Vec::new(),
            run_lens: Vec::new(),
        }
    }

    /// Intern `s` into the current chunk, spilling to disk automatically if the chunk exceeds budget.
    pub fn intern(&mut self, s: &str) -> io::Result<ChunkedStrRef> {
        let run_id = self.run_paths.len() as u32;
        if let Some(&local_id) = self.cur_map.get(s) {
            return Ok(ChunkedStrRef { run_id, local_id });
        }
        let local_id = self.cur_map.len() as u32;
        self.cur_map.insert(s.to_string(), local_id);
        self.cur_bytes += s.len() + std::mem::size_of::<String>() + 16;
        let ret = ChunkedStrRef { run_id, local_id };
        if self.cur_bytes >= self.chunk_bytes {
            self.flush_chunk()?;
        }
        Ok(ret)
    }

    fn flush_chunk(&mut self) -> io::Result<()> {
        if self.cur_map.is_empty() {
            return Ok(());
        }
        let run_idx = self.run_paths.len();
        let count = self.cur_map.len();
        let path = self.work_dir.join(format!("{}_dict_run_{run_idx}.bin", self.prefix));
        let mut w = BufWriter::with_capacity(IO_BUF_BYTES, File::create(&path)?);

        let mut pairs: Vec<(String, u32)> = self.cur_map.drain().collect();
        self.cur_bytes = 0;
        pairs.sort_unstable_by(|a, b| a.0.cmp(&b.0));

        let run_id_u32 = run_idx as u32;
        for (s, local_id) in pairs {
            write_dict_entry(&mut w, &s, run_id_u32, local_id)?;
        }
        w.flush()?;
        self.run_paths.push(path);
        self.run_lens.push(count);
        Ok(())
    }

    /// Merge all spilled chunks into globally deduplicated `blob_path` and `off_path` files
    /// using multi-pass bounded-fan-in merging (`<= MAX_MERGE_FANIN` open files at once).
    #[allow(clippy::too_many_lines)]
    pub fn finish(
        mut self,
        blob_path: PathBuf,
        off_path: PathBuf,
        algo: ChecksumAlgo,
    ) -> io::Result<FinishedStringDict> {
        let mut blob_w = ChecksumFileWriter::create(blob_path, algo)?;
        let mut off_w = ChecksumFileWriter::create(off_path, algo)?;

        // Fast path: everything fit into a single in-memory chunk (no spill runs created yet).
        if self.run_paths.is_empty() {
            let count = self.cur_map.len();
            if count == 0 {
                let blob = blob_w.finish()?;
                let off = off_w.finish()?;
                return Ok(FinishedStringDict {
                    blob_path: blob.path,
                    blob_bytes: 0,
                    blob_checksum: blob.checksum,
                    off_path: off.path,
                    off_elem_len: 0,
                    off_bytes: 0,
                    off_checksum: off.checksum,
                    spill_runs: 0,
                    unique_count: 0,
                    remap: Vec::new(),
                });
            }
            let mut entries: Vec<(u32, String)> = self.cur_map.into_iter().map(|(s, id)| (id, s)).collect();
            entries.sort_unstable_by_key(|&(id, _)| id);
            let mut off_cursor = 0u64;
            off_w.write_bytes(&off_cursor.to_le_bytes())?;
            let mut remap_vec = vec![0u32; count];
            for (global_id, (local_id, s)) in entries.into_iter().enumerate() {
                remap_vec[local_id as usize] = global_id as u32;
                blob_w.write_bytes(s.as_bytes())?;
                off_cursor += s.len() as u64;
                off_w.write_bytes(&off_cursor.to_le_bytes())?;
            }
            let blob = blob_w.finish()?;
            let off = off_w.finish()?;
            return Ok(FinishedStringDict {
                blob_path: blob.path,
                blob_bytes: blob.byte_len,
                blob_checksum: blob.checksum,
                off_path: off.path,
                off_elem_len: (count + 1) as u64,
                off_bytes: off.byte_len,
                off_checksum: off.checksum,
                spill_runs: 0,
                unique_count: count as u32,
                remap: vec![remap_vec],
            });
        }

        // Flush final non-empty chunk so all chunks are sorted runs on disk.
        self.flush_chunk()?;
        let num_runs = self.run_paths.len();
        let mut remap: Vec<Vec<u32>> = self.run_lens.iter().map(|&len| vec![0u32; len]).collect();

        // Multi-pass fan-in reduction: never open more than `MAX_MERGE_FANIN` files simultaneously.
        let mut active_runs = std::mem::take(&mut self.run_paths);
        let mut merge_pass = 0usize;
        while active_runs.len() > MAX_MERGE_FANIN {
            let mut next_runs = Vec::with_capacity(active_runs.len().div_ceil(MAX_MERGE_FANIN));
            for (batch_idx, batch) in active_runs.chunks(MAX_MERGE_FANIN).enumerate() {
                if batch.len() == 1 {
                    next_runs.push(batch[0].clone());
                    continue;
                }
                let out_path = self.work_dir.join(format!("{}_dict_m{merge_pass}_{batch_idx}.bin", self.prefix));
                merge_dict_run_batch(batch, &out_path)?;
                for old in batch {
                    let _ = fs::remove_file(old);
                }
                next_runs.push(out_path);
            }
            active_runs = next_runs;
            merge_pass += 1;
        }

        let mut readers: Vec<BufReader<File>> = Vec::with_capacity(active_runs.len());
        let mut heap: BinaryHeap<Reverse<(String, u32, u32, usize)>> = BinaryHeap::with_capacity(active_runs.len());

        for (slot, path) in active_runs.iter().enumerate() {
            let mut r = BufReader::with_capacity(64 * 1024, File::open(path)?);
            if let Some((s, orig_run, orig_local)) = read_dict_entry(&mut r)? {
                heap.push(Reverse((s, orig_run, orig_local, slot)));
            }
            readers.push(r);
        }

        let mut off_cursor = 0u64;
        off_w.write_bytes(&off_cursor.to_le_bytes())?;
        let mut prev_str: Option<String> = None;
        let mut unique_count = 0u32;

        while let Some(Reverse((s, orig_run, orig_local, slot))) = heap.pop() {
            if let Some((next_s, next_run, next_local)) = read_dict_entry(&mut readers[slot])? {
                heap.push(Reverse((next_s, next_run, next_local, slot)));
            }
            if prev_str.as_deref() == Some(s.as_str()) {
                remap[orig_run as usize][orig_local as usize] = unique_count - 1;
            } else {
                let global_id = unique_count;
                unique_count = unique_count.checked_add(1).ok_or_else(|| {
                    io::Error::new(ErrorKind::InvalidData, "string dictionary exceeds u32::MAX unique entries")
                })?;
                remap[orig_run as usize][orig_local as usize] = global_id;
                blob_w.write_bytes(s.as_bytes())?;
                off_cursor += s.len() as u64;
                off_w.write_bytes(&off_cursor.to_le_bytes())?;
                prev_str = Some(s);
            }
        }
        drop(readers);
        for path in &active_runs {
            let _ = fs::remove_file(path);
        }

        let blob = blob_w.finish()?;
        let off = off_w.finish()?;
        Ok(FinishedStringDict {
            blob_path: blob.path,
            blob_bytes: blob.byte_len,
            blob_checksum: blob.checksum,
            off_path: off.path,
            off_elem_len: u64::from(unique_count) + 1,
            off_bytes: off.byte_len,
            off_checksum: off.checksum,
            spill_runs: num_runs,
            unique_count,
            remap,
        })
    }
}

fn write_dict_entry<W: Write>(w: &mut W, s: &str, orig_run: u32, orig_local: u32) -> io::Result<()> {
    let b = s.as_bytes();
    let len = u32::try_from(b.len())
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "dictionary string exceeds u32::MAX bytes"))?;
    w.write_all(&len.to_le_bytes())?;
    w.write_all(&orig_run.to_le_bytes())?;
    w.write_all(&orig_local.to_le_bytes())?;
    w.write_all(b)
}

fn read_dict_entry<R: Read>(r: &mut R) -> io::Result<Option<(String, u32, u32)>> {
    let mut hdr = [0u8; 12];
    let mut read = 0usize;
    while read < hdr.len() {
        let n = r.read(&mut hdr[read..])?;
        if n == 0 {
            if read == 0 {
                return Ok(None);
            }
            return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated dict spill run"));
        }
        read += n;
    }
    let len = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
    let orig_run = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
    let orig_local = u32::from_le_bytes(hdr[8..12].try_into().unwrap());
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf)?;
    let s = String::from_utf8(buf).map_err(|_| io::Error::new(ErrorKind::InvalidData, "invalid UTF-8 in dict run"))?;
    Ok(Some((s, orig_run, orig_local)))
}

fn merge_dict_run_batch(batch: &[PathBuf], out_path: &Path) -> io::Result<()> {
    let mut readers: Vec<BufReader<File>> = Vec::with_capacity(batch.len());
    let mut heap: BinaryHeap<Reverse<(String, u32, u32, usize)>> = BinaryHeap::with_capacity(batch.len());
    for (slot, path) in batch.iter().enumerate() {
        let mut r = BufReader::with_capacity(64 * 1024, File::open(path)?);
        if let Some((s, orig_run, orig_local)) = read_dict_entry(&mut r)? {
            heap.push(Reverse((s, orig_run, orig_local, slot)));
        }
        readers.push(r);
    }
    let mut w = BufWriter::with_capacity(IO_BUF_BYTES, File::create(out_path)?);
    while let Some(Reverse((s, orig_run, orig_local, slot))) = heap.pop() {
        if let Some((next_s, next_run, next_local)) = read_dict_entry(&mut readers[slot])? {
            heap.push(Reverse((next_s, next_run, next_local, slot)));
        }
        write_dict_entry(&mut w, &s, orig_run, orig_local)?;
    }
    w.flush()
}

/// Compact N-bit bitmap + prefix-sum rank table mapping pre-dedup sequential node IDs to
/// compacted final `NodeId`s in O(1) time using `3N/16` bytes of RAM.
struct KeepRankMap {
    words: Vec<u64>,
    prefix_ones: Vec<u32>,
    raw_len: u32,
}

impl KeepRankMap {
    fn from_bitmap(words: Vec<u64>, raw_len: u32) -> Self {
        let mut prefix_ones = Vec::with_capacity(words.len());
        let mut acc = 0u32;
        for &w in &words {
            prefix_ones.push(acc);
            acc = acc.saturating_add(w.count_ones());
        }
        Self { words, prefix_ones, raw_len }
    }

    #[inline]
    fn is_kept(&self, raw_id: u32) -> bool {
        if raw_id >= self.raw_len {
            return false;
        }
        let wi = (raw_id >> 6) as usize;
        let bit = raw_id & 63;
        (self.words[wi] & (1u64 << bit)) != 0
    }

    #[inline]
    fn remap(&self, raw_id: u32) -> Option<NodeId> {
        if raw_id >= self.raw_len {
            return None;
        }
        let wi = (raw_id >> 6) as usize;
        let bit = raw_id & 63;
        let word = self.words[wi];
        if (word & (1u64 << bit)) == 0 {
            return None;
        }
        let mask = (1u64 << bit) - 1;
        Some(self.prefix_ones[wi] + (word & mask).count_ones())
    }
}

#[derive(Clone, Copy)]
struct RawNodeAttrRow {
    node: NodeId,
    name_ref: ChunkedStrRef,
    tag: u8,
    raw_val: u64,
    seq: u64,
}

#[derive(Clone, Copy)]
struct ResolvedNodeAttrRow {
    node: NodeId,
    name_id: u32,
    tag: u8,
    val: u64,
    seq: u64,
}

impl ResolvedNodeAttrRow {
    fn write_to<W: Write>(&self, w: &mut W) -> io::Result<()> {
        let mut buf = [0u8; 25];
        buf[0..4].copy_from_slice(&self.node.to_le_bytes());
        buf[4..8].copy_from_slice(&self.name_id.to_le_bytes());
        buf[8] = self.tag;
        buf[9..17].copy_from_slice(&self.val.to_le_bytes());
        buf[17..25].copy_from_slice(&self.seq.to_le_bytes());
        w.write_all(&buf)
    }

    fn read_from<R: Read>(r: &mut R) -> io::Result<Option<Self>> {
        let mut buf = [0u8; 25];
        let mut read = 0usize;
        while read < buf.len() {
            let n = r.read(&mut buf[read..])?;
            if n == 0 {
                if read == 0 {
                    return Ok(None);
                }
                return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated node attr run"));
            }
            read += n;
        }
        Ok(Some(Self {
            node: u32::from_le_bytes(buf[0..4].try_into().unwrap()),
            name_id: u32::from_le_bytes(buf[4..8].try_into().unwrap()),
            tag: buf[8],
            val: u64::from_le_bytes(buf[9..17].try_into().unwrap()),
            seq: u64::from_le_bytes(buf[17..25].try_into().unwrap()),
        }))
    }
}

struct FinishedNodeAttrs {
    dict: FinishedStringDict,
    nodes: FinishedFileSection,
    names: FinishedFileSection,
    tags: FinishedFileSection,
    values: FinishedFileSection,
    row_count: u64,
}

/// Disk-spilling node attribute builder using [`ChunkedStringDictBuilder`] and external merge-sort.
struct ExternalNodeAttrsBuilder {
    work_dir: PathBuf,
    dict: ChunkedStringDictBuilder,
    buf: Vec<RawNodeAttrRow>,
    max_buf_rows: usize,
    raw_runs: Vec<PathBuf>,
    next_seq: u64,
}

impl ExternalNodeAttrsBuilder {
    fn new(work_dir: PathBuf, budget_bytes: usize) -> Self {
        let dict_budget = (budget_bytes / 4).max(2048);
        let row_budget = (budget_bytes / 4).max(4096);
        let max_buf_rows = (row_budget / std::mem::size_of::<RawNodeAttrRow>()).max(64);
        Self {
            work_dir: work_dir.clone(),
            dict: ChunkedStringDictBuilder::new(work_dir, "na", dict_budget),
            buf: Vec::new(),
            max_buf_rows,
            raw_runs: Vec::new(),
            next_seq: 0,
        }
    }

    fn push(&mut self, node: NodeId, key: &str, value: &AttrValue) -> io::Result<()> {
        let name_ref = self.dict.intern(key)?;
        let (tag, raw_val) = match value {
            AttrValue::String(s) => {
                let r = self.dict.intern(s)?;
                (ValueTag::String as u8, (u64::from(r.run_id) << 32) | u64::from(r.local_id))
            }
            AttrValue::Int(i) => (ValueTag::Int as u8, *i as u64),
            AttrValue::Float(f) => (ValueTag::Float as u8, f.to_bits()),
            AttrValue::Bool(b) => (ValueTag::Bool as u8, u64::from(*b)),
        };
        let seq = self.next_seq;
        self.next_seq += 1;
        self.buf.push(RawNodeAttrRow { node, name_ref, tag, raw_val, seq });
        if self.buf.len() >= self.max_buf_rows {
            self.spill_raw_buf()?;
        }
        Ok(())
    }

    fn spill_raw_buf(&mut self) -> io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let idx = self.raw_runs.len();
        let path = self.work_dir.join(format!("na_raw_{idx}.bin"));
        let mut w = BufWriter::with_capacity(IO_BUF_BYTES, File::create(&path)?);
        let mut rec = [0u8; 29];
        for row in self.buf.drain(..) {
            rec[0..4].copy_from_slice(&row.node.to_le_bytes());
            rec[4..8].copy_from_slice(&row.name_ref.run_id.to_le_bytes());
            rec[8..12].copy_from_slice(&row.name_ref.local_id.to_le_bytes());
            rec[12] = row.tag;
            rec[13..21].copy_from_slice(&row.raw_val.to_le_bytes());
            rec[21..29].copy_from_slice(&row.seq.to_le_bytes());
            w.write_all(&rec)?;
        }
        w.flush()?;
        self.raw_runs.push(path);
        Ok(())
    }

    #[allow(clippy::too_many_lines, clippy::type_complexity)]
    fn finish(mut self, algo: ChecksumAlgo, node_remap: Option<&KeepRankMap>) -> io::Result<FinishedNodeAttrs> {
        let mut dict = self.dict.finish(self.work_dir.join("na_dict.blob"), self.work_dir.join("na_dict.off"), algo)?;

        let mut nodes_w = ChecksumFileWriter::create(self.work_dir.join("na_nodes.bin"), algo)?;
        let mut names_w = ChecksumFileWriter::create(self.work_dir.join("na_names.bin"), algo)?;
        let mut tags_w = ChecksumFileWriter::create(self.work_dir.join("na_tags.bin"), algo)?;
        let mut values_w = ChecksumFileWriter::create(self.work_dir.join("na_values.bin"), algo)?;

        let mut sorted_runs: Vec<PathBuf> = Vec::new();
        let mut chunk: Vec<ResolvedNodeAttrRow> = Vec::new();

        for raw_path in self.raw_runs.drain(..) {
            let mut r = BufReader::with_capacity(IO_BUF_BYTES, File::open(&raw_path)?);
            let mut rec = [0u8; 29];
            chunk.clear();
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
                    return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated raw node attr run"));
                }
                let raw_node = u32::from_le_bytes(rec[0..4].try_into().unwrap());
                let mapped_node = match node_remap {
                    Some(map) => match map.remap(raw_node) {
                        Some(nid) => nid,
                        None => continue,
                    },
                    None => raw_node,
                };
                let raw = RawNodeAttrRow {
                    node: mapped_node,
                    name_ref: ChunkedStrRef {
                        run_id: u32::from_le_bytes(rec[4..8].try_into().unwrap()),
                        local_id: u32::from_le_bytes(rec[8..12].try_into().unwrap()),
                    },
                    tag: rec[12],
                    raw_val: u64::from_le_bytes(rec[13..21].try_into().unwrap()),
                    seq: u64::from_le_bytes(rec[21..29].try_into().unwrap()),
                };
                chunk.push(resolve_node_attr_row(&dict, raw));
            }
            drop(r);
            let _ = fs::remove_file(&raw_path);
            if !chunk.is_empty() {
                chunk.sort_unstable_by_key(|r| (r.node, r.name_id, r.seq));
                let spath = self.work_dir.join(format!("na_sorted_{}.bin", sorted_runs.len()));
                let mut w = BufWriter::with_capacity(IO_BUF_BYTES, File::create(&spath)?);
                for row in &chunk {
                    row.write_to(&mut w)?;
                }
                w.flush()?;
                sorted_runs.push(spath);
            }
        }

        if !self.buf.is_empty() {
            chunk.clear();
            for mut raw in self.buf.drain(..) {
                if let Some(map) = node_remap {
                    let Some(nid) = map.remap(raw.node) else {
                        continue;
                    };
                    raw.node = nid;
                }
                chunk.push(resolve_node_attr_row(&dict, raw));
            }
            if !chunk.is_empty() {
                chunk.sort_unstable_by_key(|r| (r.node, r.name_id, r.seq));
                if sorted_runs.is_empty() {
                    dict.drop_remap();
                    // Single in-memory chunk fast path: deduplicate keeping highest seq and stream directly.
                    let mut row_count = 0u64;
                    let mut cur: Option<ResolvedNodeAttrRow> = None;
                    for row in chunk {
                        match cur {
                            Some(prev) if prev.node == row.node && prev.name_id == row.name_id => {
                                cur = Some(row);
                            }
                            Some(prev) => {
                                nodes_w.write_bytes(&prev.node.to_le_bytes())?;
                                names_w.write_bytes(&prev.name_id.to_le_bytes())?;
                                tags_w.write_bytes(&[prev.tag])?;
                                values_w.write_bytes(&prev.val.to_le_bytes())?;
                                row_count += 1;
                                cur = Some(row);
                            }
                            None => cur = Some(row),
                        }
                    }
                    if let Some(prev) = cur {
                        nodes_w.write_bytes(&prev.node.to_le_bytes())?;
                        names_w.write_bytes(&prev.name_id.to_le_bytes())?;
                        tags_w.write_bytes(&[prev.tag])?;
                        values_w.write_bytes(&prev.val.to_le_bytes())?;
                        row_count += 1;
                    }
                    return Ok(FinishedNodeAttrs {
                        dict,
                        nodes: nodes_w.finish()?,
                        names: names_w.finish()?,
                        tags: tags_w.finish()?,
                        values: values_w.finish()?,
                        row_count,
                    });
                }
                let spath = self.work_dir.join(format!("na_sorted_{}.bin", sorted_runs.len()));
                let mut w = BufWriter::with_capacity(IO_BUF_BYTES, File::create(&spath)?);
                for row in &chunk {
                    row.write_to(&mut w)?;
                }
                w.flush()?;
                sorted_runs.push(spath);
            }
        }
        // Release per-run string remap tables before merging sorted runs.
        dict.drop_remap();

        // Multi-pass fan-in reduction so open FDs never exceed `MAX_MERGE_FANIN`.
        let mut merge_pass = 0usize;
        while sorted_runs.len() > MAX_MERGE_FANIN {
            let mut next_runs = Vec::with_capacity(sorted_runs.len().div_ceil(MAX_MERGE_FANIN));
            for (batch_idx, batch) in sorted_runs.chunks(MAX_MERGE_FANIN).enumerate() {
                if batch.len() == 1 {
                    next_runs.push(batch[0].clone());
                    continue;
                }
                let out_path = self.work_dir.join(format!("na_m{merge_pass}_{batch_idx}.bin"));
                merge_node_attr_run_batch(batch, &out_path)?;
                for old in batch {
                    let _ = fs::remove_file(old);
                }
                next_runs.push(out_path);
            }
            sorted_runs = next_runs;
            merge_pass += 1;
        }

        // Final k-way merge over <= MAX_MERGE_FANIN sorted node attribute runs.
        let mut readers: Vec<BufReader<File>> = Vec::with_capacity(sorted_runs.len());
        let mut heap: BinaryHeap<Reverse<(NodeId, u32, u64, usize, u8, u64)>> =
            BinaryHeap::with_capacity(sorted_runs.len());
        for (idx, p) in sorted_runs.iter().enumerate() {
            let mut r = BufReader::with_capacity(64 * 1024, File::open(p)?);
            if let Some(row) = ResolvedNodeAttrRow::read_from(&mut r)? {
                heap.push(Reverse((row.node, row.name_id, row.seq, idx, row.tag, row.val)));
            }
            readers.push(r);
        }

        let mut row_count = 0u64;
        let mut cur: Option<ResolvedNodeAttrRow> = None;
        while let Some(Reverse((node, name_id, seq, idx, tag, val))) = heap.pop() {
            if let Some(next) = ResolvedNodeAttrRow::read_from(&mut readers[idx])? {
                heap.push(Reverse((next.node, next.name_id, next.seq, idx, next.tag, next.val)));
            }
            let row = ResolvedNodeAttrRow { node, name_id, tag, val, seq };
            match cur {
                Some(prev) if prev.node == row.node && prev.name_id == row.name_id => {
                    cur = Some(row);
                }
                Some(prev) => {
                    nodes_w.write_bytes(&prev.node.to_le_bytes())?;
                    names_w.write_bytes(&prev.name_id.to_le_bytes())?;
                    tags_w.write_bytes(&[prev.tag])?;
                    values_w.write_bytes(&prev.val.to_le_bytes())?;
                    row_count += 1;
                    cur = Some(row);
                }
                None => cur = Some(row),
            }
        }
        if let Some(prev) = cur {
            nodes_w.write_bytes(&prev.node.to_le_bytes())?;
            names_w.write_bytes(&prev.name_id.to_le_bytes())?;
            tags_w.write_bytes(&[prev.tag])?;
            values_w.write_bytes(&prev.val.to_le_bytes())?;
            row_count += 1;
        }
        drop(readers);
        for p in &sorted_runs {
            let _ = fs::remove_file(p);
        }

        Ok(FinishedNodeAttrs {
            dict,
            nodes: nodes_w.finish()?,
            names: names_w.finish()?,
            tags: tags_w.finish()?,
            values: values_w.finish()?,
            row_count,
        })
    }
}

fn resolve_node_attr_row(dict: &FinishedStringDict, row: RawNodeAttrRow) -> ResolvedNodeAttrRow {
    let name_id = dict.resolve(row.name_ref);
    let val = if row.tag == ValueTag::String as u8 {
        let r = ChunkedStrRef { run_id: (row.raw_val >> 32) as u32, local_id: row.raw_val as u32 };
        u64::from(dict.resolve(r))
    } else {
        row.raw_val
    };
    ResolvedNodeAttrRow { node: row.node, name_id, tag: row.tag, val, seq: row.seq }
}

#[allow(clippy::type_complexity)]
fn merge_node_attr_run_batch(batch: &[PathBuf], out_path: &Path) -> io::Result<()> {
    let mut readers: Vec<BufReader<File>> = Vec::with_capacity(batch.len());
    let mut heap: BinaryHeap<Reverse<(NodeId, u32, u64, usize, u8, u64)>> = BinaryHeap::with_capacity(batch.len());
    for (idx, p) in batch.iter().enumerate() {
        let mut r = BufReader::with_capacity(64 * 1024, File::open(p)?);
        if let Some(row) = ResolvedNodeAttrRow::read_from(&mut r)? {
            heap.push(Reverse((row.node, row.name_id, row.seq, idx, row.tag, row.val)));
        }
        readers.push(r);
    }
    let mut w = BufWriter::with_capacity(IO_BUF_BYTES, File::create(out_path)?);
    let mut cur: Option<ResolvedNodeAttrRow> = None;
    while let Some(Reverse((node, name_id, seq, idx, tag, val))) = heap.pop() {
        if let Some(next) = ResolvedNodeAttrRow::read_from(&mut readers[idx])? {
            heap.push(Reverse((next.node, next.name_id, next.seq, idx, next.tag, next.val)));
        }
        let row = ResolvedNodeAttrRow { node, name_id, tag, val, seq };
        match cur {
            Some(prev) if prev.node == row.node && prev.name_id == row.name_id => cur = Some(row),
            Some(prev) => {
                prev.write_to(&mut w)?;
                cur = Some(row);
            }
            None => cur = Some(row),
        }
    }
    if let Some(prev) = cur {
        prev.write_to(&mut w)?;
    }
    w.flush()
}

#[derive(Clone, Copy)]
struct RawEdgeAttrRow {
    pair: u64,
    etype: u8,
    name_ref: ChunkedStrRef,
    tag: u8,
    raw_val: u64,
    seq: u64,
}

#[derive(Clone, Copy)]
struct ResolvedEdgeAttrRow {
    pair: u64,
    etype: u8,
    name_id: u32,
    tag: u8,
    val: u64,
    seq: u64,
}

impl ResolvedEdgeAttrRow {
    fn write_to<W: Write>(&self, w: &mut W) -> io::Result<()> {
        let mut buf = [0u8; 30];
        buf[0..8].copy_from_slice(&self.pair.to_le_bytes());
        buf[8] = self.etype;
        buf[9..13].copy_from_slice(&self.name_id.to_le_bytes());
        buf[13] = self.tag;
        buf[14..22].copy_from_slice(&self.val.to_le_bytes());
        buf[22..30].copy_from_slice(&self.seq.to_le_bytes());
        w.write_all(&buf)
    }

    fn read_from<R: Read>(r: &mut R) -> io::Result<Option<Self>> {
        let mut buf = [0u8; 30];
        let mut read = 0usize;
        while read < buf.len() {
            let n = r.read(&mut buf[read..])?;
            if n == 0 {
                if read == 0 {
                    return Ok(None);
                }
                return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated edge attr run"));
            }
            read += n;
        }
        Ok(Some(Self {
            pair: u64::from_le_bytes(buf[0..8].try_into().unwrap()),
            etype: buf[8],
            name_id: u32::from_le_bytes(buf[9..13].try_into().unwrap()),
            tag: buf[13],
            val: u64::from_le_bytes(buf[14..22].try_into().unwrap()),
            seq: u64::from_le_bytes(buf[22..30].try_into().unwrap()),
        }))
    }
}

struct FinishedEdgeAttrs {
    dict: FinishedStringDict,
    pairs: FinishedFileSection,
    etypes: FinishedFileSection,
    names: FinishedFileSection,
    tags: FinishedFileSection,
    values: FinishedFileSection,
    row_count: u64,
}

struct ExternalEdgeAttrsBuilder {
    work_dir: PathBuf,
    dict: ChunkedStringDictBuilder,
    buf: Vec<RawEdgeAttrRow>,
    max_buf_rows: usize,
    raw_runs: Vec<PathBuf>,
    next_seq: u64,
}

impl ExternalEdgeAttrsBuilder {
    fn new(work_dir: PathBuf, budget_bytes: usize) -> Self {
        let dict_budget = (budget_bytes / 4).max(2048);
        let row_budget = (budget_bytes / 4).max(4096);
        let max_buf_rows = (row_budget / std::mem::size_of::<RawEdgeAttrRow>()).max(64);
        Self {
            work_dir: work_dir.clone(),
            dict: ChunkedStringDictBuilder::new(work_dir, "ea", dict_budget),
            buf: Vec::new(),
            max_buf_rows,
            raw_runs: Vec::new(),
            next_seq: 0,
        }
    }

    fn push(&mut self, src: NodeId, dst: NodeId, etype: EdgeTypeId, key: &str, value: &AttrValue) -> io::Result<()> {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.push_with_seq(src, dst, etype, key, value, seq)
    }

    fn push_with_seq(
        &mut self,
        src: NodeId,
        dst: NodeId,
        etype: EdgeTypeId,
        key: &str,
        value: &AttrValue,
        seq: u64,
    ) -> io::Result<()> {
        let name_ref = self.dict.intern(key)?;
        let (tag, raw_val) = match value {
            AttrValue::String(s) => {
                let r = self.dict.intern(s)?;
                (ValueTag::String as u8, (u64::from(r.run_id) << 32) | u64::from(r.local_id))
            }
            AttrValue::Int(i) => (ValueTag::Int as u8, *i as u64),
            AttrValue::Float(f) => (ValueTag::Float as u8, f.to_bits()),
            AttrValue::Bool(b) => (ValueTag::Bool as u8, u64::from(*b)),
        };
        if seq >= self.next_seq {
            self.next_seq = seq.saturating_add(1);
        }
        self.buf.push(RawEdgeAttrRow { pair: edge_pair_key(src, dst), etype, name_ref, tag, raw_val, seq });
        if self.buf.len() >= self.max_buf_rows {
            self.spill_raw_buf()?;
        }
        Ok(())
    }

    fn spill_raw_buf(&mut self) -> io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let idx = self.raw_runs.len();
        let path = self.work_dir.join(format!("ea_raw_{idx}.bin"));
        let mut w = BufWriter::with_capacity(IO_BUF_BYTES, File::create(&path)?);
        let mut rec = [0u8; 34];
        for row in self.buf.drain(..) {
            rec[0..8].copy_from_slice(&row.pair.to_le_bytes());
            rec[8] = row.etype;
            rec[9..13].copy_from_slice(&row.name_ref.run_id.to_le_bytes());
            rec[13..17].copy_from_slice(&row.name_ref.local_id.to_le_bytes());
            rec[17] = row.tag;
            rec[18..26].copy_from_slice(&row.raw_val.to_le_bytes());
            rec[26..34].copy_from_slice(&row.seq.to_le_bytes());
            w.write_all(&rec)?;
        }
        w.flush()?;
        self.raw_runs.push(path);
        Ok(())
    }

    #[allow(clippy::too_many_lines, clippy::type_complexity)]
    fn finish(mut self, algo: ChecksumAlgo) -> io::Result<FinishedEdgeAttrs> {
        let mut dict = self.dict.finish(self.work_dir.join("ea_dict.blob"), self.work_dir.join("ea_dict.off"), algo)?;

        let mut pairs_w = ChecksumFileWriter::create(self.work_dir.join("ea_pairs.bin"), algo)?;
        let mut etypes_w = ChecksumFileWriter::create(self.work_dir.join("ea_etypes.bin"), algo)?;
        let mut names_w = ChecksumFileWriter::create(self.work_dir.join("ea_names.bin"), algo)?;
        let mut tags_w = ChecksumFileWriter::create(self.work_dir.join("ea_tags.bin"), algo)?;
        let mut values_w = ChecksumFileWriter::create(self.work_dir.join("ea_values.bin"), algo)?;

        let mut sorted_runs: Vec<PathBuf> = Vec::new();
        let mut chunk: Vec<ResolvedEdgeAttrRow> = Vec::new();

        for raw_path in self.raw_runs.drain(..) {
            let mut r = BufReader::with_capacity(IO_BUF_BYTES, File::open(&raw_path)?);
            let mut rec = [0u8; 34];
            chunk.clear();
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
                    return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated raw edge attr run"));
                }
                let raw = RawEdgeAttrRow {
                    pair: u64::from_le_bytes(rec[0..8].try_into().unwrap()),
                    etype: rec[8],
                    name_ref: ChunkedStrRef {
                        run_id: u32::from_le_bytes(rec[9..13].try_into().unwrap()),
                        local_id: u32::from_le_bytes(rec[13..17].try_into().unwrap()),
                    },
                    tag: rec[17],
                    raw_val: u64::from_le_bytes(rec[18..26].try_into().unwrap()),
                    seq: u64::from_le_bytes(rec[26..34].try_into().unwrap()),
                };
                chunk.push(resolve_edge_attr_row(&dict, raw));
            }
            drop(r);
            let _ = fs::remove_file(&raw_path);
            if !chunk.is_empty() {
                chunk.sort_unstable_by_key(|r| (r.pair, r.etype, r.name_id, r.seq));
                let spath = self.work_dir.join(format!("ea_sorted_{}.bin", sorted_runs.len()));
                let mut w = BufWriter::with_capacity(IO_BUF_BYTES, File::create(&spath)?);
                for row in &chunk {
                    row.write_to(&mut w)?;
                }
                w.flush()?;
                sorted_runs.push(spath);
            }
        }

        if !self.buf.is_empty() {
            chunk.clear();
            for raw in self.buf.drain(..) {
                chunk.push(resolve_edge_attr_row(&dict, raw));
            }
            chunk.sort_unstable_by_key(|r| (r.pair, r.etype, r.name_id, r.seq));
            if sorted_runs.is_empty() {
                dict.drop_remap();
                let mut row_count = 0u64;
                let mut cur: Option<ResolvedEdgeAttrRow> = None;
                for row in chunk {
                    match cur {
                        Some(prev)
                            if prev.pair == row.pair && prev.etype == row.etype && prev.name_id == row.name_id =>
                        {
                            cur = Some(row);
                        }
                        Some(prev) => {
                            pairs_w.write_bytes(&prev.pair.to_le_bytes())?;
                            etypes_w.write_bytes(&[prev.etype])?;
                            names_w.write_bytes(&prev.name_id.to_le_bytes())?;
                            tags_w.write_bytes(&[prev.tag])?;
                            values_w.write_bytes(&prev.val.to_le_bytes())?;
                            row_count += 1;
                            cur = Some(row);
                        }
                        None => cur = Some(row),
                    }
                }
                if let Some(prev) = cur {
                    pairs_w.write_bytes(&prev.pair.to_le_bytes())?;
                    etypes_w.write_bytes(&[prev.etype])?;
                    names_w.write_bytes(&prev.name_id.to_le_bytes())?;
                    tags_w.write_bytes(&[prev.tag])?;
                    values_w.write_bytes(&prev.val.to_le_bytes())?;
                    row_count += 1;
                }
                return Ok(FinishedEdgeAttrs {
                    dict,
                    pairs: pairs_w.finish()?,
                    etypes: etypes_w.finish()?,
                    names: names_w.finish()?,
                    tags: tags_w.finish()?,
                    values: values_w.finish()?,
                    row_count,
                });
            }
            let spath = self.work_dir.join(format!("ea_sorted_{}.bin", sorted_runs.len()));
            let mut w = BufWriter::with_capacity(IO_BUF_BYTES, File::create(&spath)?);
            for row in &chunk {
                row.write_to(&mut w)?;
            }
            w.flush()?;
            sorted_runs.push(spath);
        }
        dict.drop_remap();

        // Multi-pass fan-in reduction so open FDs never exceed `MAX_MERGE_FANIN`.
        let mut merge_pass = 0usize;
        while sorted_runs.len() > MAX_MERGE_FANIN {
            let mut next_runs = Vec::with_capacity(sorted_runs.len().div_ceil(MAX_MERGE_FANIN));
            for (batch_idx, batch) in sorted_runs.chunks(MAX_MERGE_FANIN).enumerate() {
                if batch.len() == 1 {
                    next_runs.push(batch[0].clone());
                    continue;
                }
                let out_path = self.work_dir.join(format!("ea_m{merge_pass}_{batch_idx}.bin"));
                merge_edge_attr_run_batch(batch, &out_path)?;
                for old in batch {
                    let _ = fs::remove_file(old);
                }
                next_runs.push(out_path);
            }
            sorted_runs = next_runs;
            merge_pass += 1;
        }

        let mut readers: Vec<BufReader<File>> = Vec::with_capacity(sorted_runs.len());
        let mut heap: BinaryHeap<Reverse<(u64, u8, u32, u64, usize, u8, u64)>> =
            BinaryHeap::with_capacity(sorted_runs.len());
        for (idx, p) in sorted_runs.iter().enumerate() {
            let mut r = BufReader::with_capacity(64 * 1024, File::open(p)?);
            if let Some(row) = ResolvedEdgeAttrRow::read_from(&mut r)? {
                heap.push(Reverse((row.pair, row.etype, row.name_id, row.seq, idx, row.tag, row.val)));
            }
            readers.push(r);
        }

        let mut row_count = 0u64;
        let mut cur: Option<ResolvedEdgeAttrRow> = None;
        while let Some(Reverse((pair, etype, name_id, seq, idx, tag, val))) = heap.pop() {
            if let Some(next) = ResolvedEdgeAttrRow::read_from(&mut readers[idx])? {
                heap.push(Reverse((next.pair, next.etype, next.name_id, next.seq, idx, next.tag, next.val)));
            }
            let row = ResolvedEdgeAttrRow { pair, etype, name_id, tag, val, seq };
            match cur {
                Some(prev) if prev.pair == row.pair && prev.etype == row.etype && prev.name_id == row.name_id => {
                    cur = Some(row);
                }
                Some(prev) => {
                    pairs_w.write_bytes(&prev.pair.to_le_bytes())?;
                    etypes_w.write_bytes(&[prev.etype])?;
                    names_w.write_bytes(&prev.name_id.to_le_bytes())?;
                    tags_w.write_bytes(&[prev.tag])?;
                    values_w.write_bytes(&prev.val.to_le_bytes())?;
                    row_count += 1;
                    cur = Some(row);
                }
                None => cur = Some(row),
            }
        }
        if let Some(prev) = cur {
            pairs_w.write_bytes(&prev.pair.to_le_bytes())?;
            etypes_w.write_bytes(&[prev.etype])?;
            names_w.write_bytes(&prev.name_id.to_le_bytes())?;
            tags_w.write_bytes(&[prev.tag])?;
            values_w.write_bytes(&prev.val.to_le_bytes())?;
            row_count += 1;
        }
        drop(readers);
        for p in &sorted_runs {
            let _ = fs::remove_file(p);
        }

        Ok(FinishedEdgeAttrs {
            dict,
            pairs: pairs_w.finish()?,
            etypes: etypes_w.finish()?,
            names: names_w.finish()?,
            tags: tags_w.finish()?,
            values: values_w.finish()?,
            row_count,
        })
    }
}

fn resolve_edge_attr_row(dict: &FinishedStringDict, row: RawEdgeAttrRow) -> ResolvedEdgeAttrRow {
    let name_id = dict.resolve(row.name_ref);
    let val = if row.tag == ValueTag::String as u8 {
        let r = ChunkedStrRef { run_id: (row.raw_val >> 32) as u32, local_id: row.raw_val as u32 };
        u64::from(dict.resolve(r))
    } else {
        row.raw_val
    };
    ResolvedEdgeAttrRow { pair: row.pair, etype: row.etype, name_id, tag: row.tag, val, seq: row.seq }
}

#[allow(clippy::type_complexity)]
fn merge_edge_attr_run_batch(batch: &[PathBuf], out_path: &Path) -> io::Result<()> {
    let mut readers: Vec<BufReader<File>> = Vec::with_capacity(batch.len());
    let mut heap: BinaryHeap<Reverse<(u64, u8, u32, u64, usize, u8, u64)>> = BinaryHeap::with_capacity(batch.len());
    for (idx, p) in batch.iter().enumerate() {
        let mut r = BufReader::with_capacity(64 * 1024, File::open(p)?);
        if let Some(row) = ResolvedEdgeAttrRow::read_from(&mut r)? {
            heap.push(Reverse((row.pair, row.etype, row.name_id, row.seq, idx, row.tag, row.val)));
        }
        readers.push(r);
    }
    let mut w = BufWriter::with_capacity(IO_BUF_BYTES, File::create(out_path)?);
    let mut cur: Option<ResolvedEdgeAttrRow> = None;
    while let Some(Reverse((pair, etype, name_id, seq, idx, tag, val))) = heap.pop() {
        if let Some(next) = ResolvedEdgeAttrRow::read_from(&mut readers[idx])? {
            heap.push(Reverse((next.pair, next.etype, next.name_id, next.seq, idx, next.tag, next.val)));
        }
        let row = ResolvedEdgeAttrRow { pair, etype, name_id, tag, val, seq };
        match cur {
            Some(prev) if prev.pair == row.pair && prev.etype == row.etype && prev.name_id == row.name_id => {
                cur = Some(row);
            }
            Some(prev) => {
                prev.write_to(&mut w)?;
                cur = Some(row);
            }
            None => cur = Some(row),
        }
    }
    if let Some(prev) = cur {
        prev.write_to(&mut w)?;
    }
    w.flush()
}

#[derive(Clone, Copy)]
struct SpillArcBase {
    src: NodeId,
    dst: NodeId,
    code: u8,
}

const _: () = assert!(std::mem::size_of::<SpillArcBase>() == 12);

impl SpillArcBase {
    #[inline]
    fn write_to<W: Write>(&self, w: &mut W) -> io::Result<()> {
        let mut buf = [0u8; 9];
        buf[0..4].copy_from_slice(&self.src.to_le_bytes());
        buf[4..8].copy_from_slice(&self.dst.to_le_bytes());
        buf[8] = self.code;
        w.write_all(&buf)
    }
}

#[derive(Clone, Copy)]
struct SpillArc {
    src: NodeId,
    dst: NodeId,
    code: u8,
    weight: f32,
    ts: i64,
    amount: f64,
}

#[inline]
const fn run_record_bytes(flags: u8) -> usize {
    9 + if (flags & RUN_COL_WEIGHT) != 0 { 4 } else { 0 }
        + if (flags & RUN_COL_TS) != 0 { 8 } else { 0 }
        + if (flags & RUN_COL_AMOUNT) != 0 { 8 } else { 0 }
}

impl SpillArc {
    #[inline]
    fn write_with_flags<W: Write>(&self, flags: u8, w: &mut W) -> io::Result<()> {
        let mut buf = [0u8; 29];
        buf[0..4].copy_from_slice(&self.src.to_le_bytes());
        buf[4..8].copy_from_slice(&self.dst.to_le_bytes());
        buf[8] = self.code;
        let mut off = 9usize;
        if (flags & RUN_COL_WEIGHT) != 0 {
            buf[off..off + 4].copy_from_slice(&self.weight.to_le_bytes());
            off += 4;
        }
        if (flags & RUN_COL_TS) != 0 {
            buf[off..off + 8].copy_from_slice(&self.ts.to_le_bytes());
            off += 8;
        }
        if (flags & RUN_COL_AMOUNT) != 0 {
            buf[off..off + 8].copy_from_slice(&self.amount.to_le_bytes());
            off += 8;
        }
        w.write_all(&buf[..off])
    }

    #[inline]
    fn decode_from_bytes(flags: u8, buf: &[u8]) -> Self {
        let src = u32::from_le_bytes(buf[0..4].try_into().unwrap());
        let dst = u32::from_le_bytes(buf[4..8].try_into().unwrap());
        let code = buf[8];
        let mut off = 9usize;
        let weight = if (flags & RUN_COL_WEIGHT) != 0 {
            let v = f32::from_le_bytes(buf[off..off + 4].try_into().unwrap());
            off += 4;
            v
        } else {
            f32::NAN
        };
        let ts = if (flags & RUN_COL_TS) != 0 {
            let v = i64::from_le_bytes(buf[off..off + 8].try_into().unwrap());
            off += 8;
            v
        } else {
            MISSING_TIMESTAMP
        };
        let amount = if (flags & RUN_COL_AMOUNT) != 0 {
            f64::from_le_bytes(buf[off..off + 8].try_into().unwrap())
        } else {
            MISSING_AMOUNT
        };
        Self { src, dst, code, weight, ts, amount }
    }
}

/// Adaptive arc staging buffer: stays in compact 12 B/arc [`SpillArcBase`] form while edges
/// carry no explicit weights/timestamps/amounts, promoting automatically on first hot column.
enum ArcBuf {
    Base(Vec<SpillArcBase>),
    Full(Vec<SpillArc>),
}

impl ArcBuf {
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Base(v) => v.len(),
            Self::Full(v) => v.len(),
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    fn clear(&mut self) {
        match self {
            Self::Base(v) => v.clear(),
            Self::Full(v) => v.clear(),
        }
    }

    fn shrink_to_fit(&mut self) {
        match self {
            Self::Base(v) => v.shrink_to_fit(),
            Self::Full(v) => v.shrink_to_fit(),
        }
    }
}

/// Slice metadata for one sorted run appended inside a partition container file `csr_p{p}.runs`.
#[derive(Debug, Clone, Copy)]
struct RunSlice {
    offset: u64,
    byte_len: u64,
    flags: u8,
}

#[derive(Debug)]
struct PartContainer {
    path: PathBuf,
    len: u64,
    runs: Vec<RunSlice>,
}

struct RunSliceReader {
    reader: BufReader<File>,
    remaining: u64,
    flags: u8,
    rec_bytes: usize,
}

impl RunSliceReader {
    fn open(container_path: &Path, slice: RunSlice, buf_cap: usize) -> io::Result<Self> {
        if slice.byte_len == 0 {
            return Err(io::Error::new(ErrorKind::InvalidData, "empty run slice missing column bitmask"));
        }
        let mut file = File::open(container_path)?;
        file.seek(SeekFrom::Start(slice.offset))?;
        let mut reader = BufReader::with_capacity(buf_cap.clamp(4 * 1024, 64 * 1024), file);
        let mut prefix = [0u8; 1];
        reader.read_exact(&mut prefix)?;
        if prefix[0] != slice.flags {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("corrupted CSR run bitmask: header {:#x} != slice {:#x}", prefix[0], slice.flags),
            ));
        }
        let rec_bytes = run_record_bytes(slice.flags);
        let payload_len = slice.byte_len - 1;
        if !payload_len.is_multiple_of(rec_bytes as u64) {
            return Err(io::Error::new(ErrorKind::InvalidData, "unaligned CSR run slice byte length"));
        }
        Ok(Self { reader, remaining: payload_len, flags: slice.flags, rec_bytes })
    }

    #[inline]
    fn next_arc(&mut self) -> io::Result<Option<SpillArc>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let mut buf = [0u8; 29];
        self.reader.read_exact(&mut buf[..self.rec_bytes])?;
        self.remaining -= self.rec_bytes as u64;
        Ok(Some(SpillArc::decode_from_bytes(self.flags, &buf[..self.rec_bytes])))
    }
}

/// In-place parallel MSB/range bucket sort for arc buffers (zero extra heap allocation).
fn parallel_sort_slice<T: Copy + Send>(
    buf: &mut [T],
    threads: usize,
    src_of: fn(&T) -> NodeId,
    key_of: fn(&T) -> (NodeId, u8, NodeId),
) {
    #[cfg(target_family = "wasm")]
    {
        let _ = (threads, src_of);
        buf.sort_unstable_by_key(&key_of);
    }
    #[cfg(not(target_family = "wasm"))]
    {
        if threads <= 1 || buf.len() < 16_384 {
            buf.sort_unstable_by_key(&key_of);
            return;
        }
        let mut min_src = u32::MAX;
        let mut max_src = 0u32;
        for item in buf.iter() {
            let s = src_of(item);
            if s < min_src {
                min_src = s;
            }
            if s > max_src {
                max_src = s;
            }
        }
        let span = u64::from(max_src) - u64::from(min_src) + 1;
        if span <= 1 {
            buf.sort_unstable_by_key(&key_of);
            return;
        }
        let num_buckets = (threads * 4).clamp(4, 256).min(span as usize);
        let bucket_of = |s: NodeId| -> usize {
            let rel = u64::from(s - min_src);
            ((rel * (num_buckets as u64)) / span) as usize
        };

        let mut counts = [0usize; 256];
        for item in buf.iter() {
            counts[bucket_of(src_of(item))] += 1;
        }
        let mut starts = [0usize; 256];
        let mut ends = [0usize; 256];
        let mut acc = 0usize;
        for b in 0..num_buckets {
            starts[b] = acc;
            acc += counts[b];
            ends[b] = acc;
        }
        let mut cursors = starts;
        // In-place American Flag cycle-chase partitioning (O(N), zero extra allocation).
        for b in 0..num_buckets {
            while cursors[b] < ends[b] {
                let mut cur = buf[cursors[b]];
                let mut target = bucket_of(src_of(&cur));
                while target != b {
                    let dst_pos = cursors[target];
                    cursors[target] += 1;
                    std::mem::swap(&mut cur, &mut buf[dst_pos]);
                    target = bucket_of(src_of(&cur));
                }
                buf[cursors[b]] = cur;
                cursors[b] += 1;
            }
        }

        // Split into disjoint mutable bucket slices and sort in parallel via std::thread::scope.
        let mut slices: Vec<&mut [T]> = Vec::with_capacity(num_buckets);
        let mut rest = buf;
        for b in 0..num_buckets {
            let len = ends[b] - starts[b];
            let (head, tail) = rest.split_at_mut(len);
            if len > 1 {
                slices.push(head);
            }
            rest = tail;
        }
        let queue = std::sync::Mutex::new(slices);
        let workers = threads.min(num_buckets);
        std::thread::scope(|scope| {
            for _ in 0..workers {
                let q = &queue;
                scope.spawn(move || {
                    loop {
                        let next_slice = { q.lock().unwrap().pop() };
                        let Some(slice) = next_slice else {
                            break;
                        };
                        slice.sort_unstable_by_key(&key_of);
                    }
                });
            }
        });
    }
}

/// Standalone disk-spilling node attribute accumulator that can be populated during a node
/// streaming pass (before total `node_count` is known) and handed to
/// [`ExternalCsrBuilder::new_with_staged_node_attrs`].
pub struct StagedNodeAttrs {
    guard: SpillDirGuard,
    builder: ExternalNodeAttrsBuilder,
    has_rows: bool,
}

impl std::fmt::Debug for StagedNodeAttrs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StagedNodeAttrs").field("has_rows", &self.has_rows).finish_non_exhaustive()
    }
}

impl StagedNodeAttrs {
    /// Create a disk-spilling node attribute accumulator using `cfg.spill_dir` and
    /// `cfg.memory_budget_bytes`.
    pub fn new(cfg: &ExternalBuildConfig) -> io::Result<Self> {
        let guard = SpillDirGuard::create(&cfg.spill_dir)?;
        let builder = ExternalNodeAttrsBuilder::new(guard.path().to_path_buf(), cfg.effective_budget());
        Ok(Self { guard, builder, has_rows: false })
    }

    /// Record a node attribute row (automatically spilled when memory budget fills).
    pub fn push(&mut self, node: NodeId, key: &str, value: &AttrValue) -> io::Result<()> {
        self.has_rows = true;
        self.builder.push(node, key, value)
    }
}

/// Partitioned external merge-sort CSR builder that keeps peak RAM bounded by
/// [`ExternalBuildConfig::memory_budget_bytes`] while emitting sorted (optionally compressed) CSR
/// snapshots via parallel run sort and pipelined ordered-drain k-way merge.
pub struct ExternalCsrBuilder {
    guard: SpillDirGuard,
    staged_na_guard: Option<SpillDirGuard>,
    cfg: ExternalBuildConfig,
    node_count: usize,
    num_parts: usize,
    nodes_per_part: usize,
    arc_budget: usize,
    max_buf_arcs: usize,
    arc_buf: ArcBuf,
    part_containers: Vec<PartContainer>,
    total_arcs: u64,
    spill_runs: usize,
    has_weights: bool,
    has_timestamps: bool,
    has_amounts: bool,
    #[cfg(test)]
    force_large_arcs_layout: bool,
    node_attrs: ExternalNodeAttrsBuilder,
    edge_attrs: ExternalEdgeAttrsBuilder,
}

impl std::fmt::Debug for ExternalCsrBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExternalCsrBuilder")
            .field("node_count", &self.node_count)
            .field("num_parts", &self.num_parts)
            .field("total_arcs", &self.total_arcs)
            .field("spill_runs", &self.spill_runs)
            .finish_non_exhaustive()
    }
}

enum LabelStream<'a> {
    Slice(&'a [u8], usize),
    File(BufReader<File>),
}

impl LabelStream<'_> {
    #[inline]
    fn next_label(&mut self) -> io::Result<u8> {
        match self {
            Self::Slice(s, pos) => {
                let v =
                    *s.get(*pos).ok_or_else(|| io::Error::new(ErrorKind::UnexpectedEof, "label slice exhausted"))?;
                *pos += 1;
                Ok(v)
            }
            Self::File(r) => {
                let mut b = [0u8; 1];
                r.read_exact(&mut b)?;
                Ok(b[0])
            }
        }
    }
}

struct ArenaNodeParts {
    key_blob: Vec<u8>,
    key_off: Vec<u64>,
    key_hashes: Vec<u64>,
    key_nodes: Vec<NodeId>,
    key_radix: Vec<u64>,
    name_blob: Vec<u8>,
    name_off: Vec<u64>,
    labels: Vec<u8>,
    node_codes: Option<Vec<u32>>,
    node_scores: Option<Vec<f32>>,
    label_index: Option<LabelIndex>,
}

enum NodeSectionSource {
    InMemory(Box<ArenaNodeParts>),
    External(Box<FinalizedExternalNodes>),
}

enum MergeMsg {
    FlatChunk {
        adj_bytes: Vec<u8>,
        etype: Vec<u8>,
        weights_bytes: Vec<u8>,
        ts_bytes: Vec<u8>,
        amt_bytes: Vec<u8>,
        node_degrees: Vec<u32>,
        min_weight: f64,
    },
    CompChunk {
        comp_data: Vec<u8>,
        row_byte_lens: Vec<u64>,
        row_degrees: Vec<u32>,
        weights_bytes: Vec<u8>,
        ts_bytes: Vec<u8>,
        amt_bytes: Vec<u8>,
        min_weight: f64,
    },
    #[cfg(not(target_family = "wasm"))]
    PartDone,
}

#[derive(Clone, Copy)]
struct MergeColFlags {
    has_weights: bool,
    has_timestamps: bool,
    has_amounts: bool,
    compress_csr: bool,
}

impl ExternalCsrBuilder {
    /// Create a new disk-spilling CSR + attribute builder for a graph with `node_count` nodes.
    pub fn new(node_count: usize, cfg: ExternalBuildConfig) -> io::Result<Self> {
        if node_count >= NodeId::MAX as usize {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("node_count {node_count} exceeds maximum supported {}", NodeId::MAX as usize - 1),
            ));
        }
        let guard = SpillDirGuard::create(&cfg.spill_dir)?;
        let budget = cfg.effective_budget();
        let num_parts = if node_count == 0 { 1 } else { cfg.partitions.max(1).min(node_count).min(MAX_PARTITIONS) };
        let nodes_per_part = if node_count == 0 { 1 } else { node_count.div_ceil(num_parts).max(1) };
        let arc_budget = (budget / 2).max(16 * 1024);
        let max_buf_arcs = (arc_budget / std::mem::size_of::<SpillArcBase>()).max(128);
        let work_dir = guard.path().to_path_buf();
        let part_containers = (0..num_parts)
            .map(|p| PartContainer { path: work_dir.join(format!("csr_p{p}.runs")), len: 0, runs: Vec::new() })
            .collect();
        Ok(Self {
            guard,
            staged_na_guard: None,
            cfg,
            node_count,
            num_parts,
            nodes_per_part,
            arc_budget,
            max_buf_arcs,
            arc_buf: ArcBuf::Base(Vec::with_capacity(max_buf_arcs.min(65_536))),
            part_containers,
            total_arcs: 0,
            spill_runs: 0,
            has_weights: false,
            has_timestamps: false,
            has_amounts: false,
            #[cfg(test)]
            force_large_arcs_layout: false,
            node_attrs: ExternalNodeAttrsBuilder::new(work_dir.clone(), budget),
            edge_attrs: ExternalEdgeAttrsBuilder::new(work_dir, budget),
        })
    }

    /// Create a disk-spilling builder adopting node attributes already spilled into `staged`.
    pub fn new_with_staged_node_attrs(
        node_count: usize,
        cfg: ExternalBuildConfig,
        staged: StagedNodeAttrs,
    ) -> io::Result<Self> {
        let mut this = Self::new(node_count, cfg)?;
        if staged.has_rows {
            this.node_attrs = staged.builder;
            this.staged_na_guard = Some(staged.guard);
        }
        let _ = &this.staged_na_guard;
        Ok(this)
    }

    /// Push one directed edge `(u -> v)` with optional explicit weight, timestamp, and amount.
    ///
    /// Self-loops (`u == v`) are skipped to match [`crate::graph::build_csr`].
    pub fn push_edge(
        &mut self,
        u: NodeId,
        v: NodeId,
        edge_type: EdgeTypeId,
        weight: Option<f32>,
        timestamp: Option<i64>,
        amount: Option<f64>,
    ) -> io::Result<()> {
        if u == v {
            return Ok(());
        }
        if (u as usize) >= self.node_count || (v as usize) >= self.node_count {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("edge ({u}, {v}) out of bounds for node_count={}", self.node_count),
            ));
        }
        if usize::from(edge_type) >= crate::schema::MAX_EDGE_TYPES {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("edge_type {edge_type} exceeds maximum {}", crate::schema::MAX_EDGE_TYPES - 1),
            ));
        }
        let mut need_full = false;
        let w = match weight {
            Some(val) => {
                if !val.is_finite() || val <= 0.0 {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("explicit edge weight must be finite and > 0.0, got {val}"),
                    ));
                }
                self.has_weights = true;
                need_full = true;
                val
            }
            None => f32::NAN,
        };
        let ts = match timestamp {
            Some(t) if t != MISSING_TIMESTAMP => {
                self.has_timestamps = true;
                need_full = true;
                t
            }
            _ => MISSING_TIMESTAMP,
        };
        let amt = match amount {
            Some(a) if a.is_finite() => {
                self.has_amounts = true;
                need_full = true;
                a
            }
            _ => MISSING_AMOUNT,
        };

        if need_full && matches!(self.arc_buf, ArcBuf::Base(_)) {
            // Flush prior unweighted arcs as a compact 9 B/arc run BEFORE promoting to `Full`,
            // eliminating the ~3.7x transient RAM spike of in-place Vec conversion.
            if !self.arc_buf.is_empty() {
                self.flush_arc_runs()?;
            }
            self.arc_buf = ArcBuf::Full(Vec::new());
            self.max_buf_arcs = (self.arc_budget / std::mem::size_of::<SpillArc>()).max(128);
        }

        match &mut self.arc_buf {
            ArcBuf::Base(v_buf) => {
                v_buf.push(SpillArcBase { src: u, dst: v, code: arc_code(edge_type, true) });
                v_buf.push(SpillArcBase { src: v, dst: u, code: arc_code(edge_type, false) });
            }
            ArcBuf::Full(v_buf) => {
                v_buf.push(SpillArc { src: u, dst: v, code: arc_code(edge_type, true), weight: w, ts, amount: amt });
                v_buf.push(SpillArc { src: v, dst: u, code: arc_code(edge_type, false), weight: w, ts, amount: amt });
            }
        }
        self.total_arcs += 2;

        if self.arc_buf.len() >= self.max_buf_arcs {
            self.flush_arc_runs()?;
        }
        Ok(())
    }

    /// Record a columnar node attribute (spilled via chunked string dictionary when budget fills).
    pub fn push_node_attr(&mut self, node: NodeId, key: &str, value: &AttrValue) -> io::Result<()> {
        if (node as usize) >= self.node_count {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("node attribute id {node} out of bounds for node_count={}", self.node_count),
            ));
        }
        self.node_attrs.push(node, key, value)
    }

    /// Record a columnar edge attribute (spilled via chunked string dictionary when budget fills).
    pub fn push_edge_attr(
        &mut self,
        src: NodeId,
        dst: NodeId,
        edge_type: EdgeTypeId,
        key: &str,
        value: &AttrValue,
    ) -> io::Result<()> {
        self.validate_edge_attr_target(src, dst, edge_type)?;
        self.edge_attrs.push(src, dst, edge_type, key, value)
    }

    fn push_edge_attr_with_seq(
        &mut self,
        src: NodeId,
        dst: NodeId,
        edge_type: EdgeTypeId,
        key: &str,
        value: &AttrValue,
        seq: u64,
    ) -> io::Result<()> {
        self.validate_edge_attr_target(src, dst, edge_type)?;
        self.edge_attrs.push_with_seq(src, dst, edge_type, key, value, seq)
    }

    fn validate_edge_attr_target(&self, src: NodeId, dst: NodeId, edge_type: EdgeTypeId) -> io::Result<()> {
        if (src as usize) >= self.node_count || (dst as usize) >= self.node_count {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("edge attribute endpoints ({src}, {dst}) out of bounds for node_count={}", self.node_count),
            ));
        }
        if usize::from(edge_type) >= crate::schema::MAX_EDGE_TYPES {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("edge attribute edge_type {edge_type} exceeds maximum {}", crate::schema::MAX_EDGE_TYPES - 1),
            ));
        }
        Ok(())
    }

    #[inline]
    fn current_run_flags(&self) -> u8 {
        let mut f = 0u8;
        if self.has_weights {
            f |= RUN_COL_WEIGHT;
        }
        if self.has_timestamps {
            f |= RUN_COL_TS;
        }
        if self.has_amounts {
            f |= RUN_COL_AMOUNT;
        }
        f
    }

    /// Parallel-sort the in-memory arc staging buffer by `(src, code, dst)` and append
    /// range-partitioned runs into per-partition container files (`csr_p{p}.runs`).
    fn flush_arc_runs(&mut self) -> io::Result<()> {
        if self.arc_buf.is_empty() {
            return Ok(());
        }
        let threads = self.cfg.effective_threads();
        let nodes_per_part = self.nodes_per_part;
        let num_parts = self.num_parts;
        let node_count = self.node_count;
        let run_flags = self.current_run_flags();

        match &mut self.arc_buf {
            ArcBuf::Base(buf) => {
                parallel_sort_slice(buf, threads, |a| a.src, |a| (a.src, a.code, a.dst));
                let mut pos = 0usize;
                while pos < buf.len() {
                    let part = ((buf[pos].src as usize) / nodes_per_part).min(num_parts - 1);
                    let part_end_node = ((part + 1) * nodes_per_part).min(node_count);
                    let mut end = pos + 1;
                    while end < buf.len() && (buf[end].src as usize) < part_end_node {
                        end += 1;
                    }
                    let cont = &mut self.part_containers[part];
                    let file = FsOpenOptions::new().create(true).append(true).open(&cont.path)?;
                    let mut w = BufWriter::with_capacity(IO_BUF_BYTES.min(64 * 1024), file);
                    w.write_all(&[0u8])?;
                    for arc in &buf[pos..end] {
                        arc.write_to(&mut w)?;
                    }
                    w.flush()?;
                    let byte_len = 1 + ((end - pos) as u64) * 9;
                    let offset = cont.len;
                    cont.len += byte_len;
                    cont.runs.push(RunSlice { offset, byte_len, flags: 0 });
                    self.spill_runs += 1;
                    pos = end;
                }
            }
            ArcBuf::Full(buf) => {
                let flags = run_flags;
                let rec_bytes = run_record_bytes(flags) as u64;
                parallel_sort_slice(buf, threads, |a| a.src, |a| (a.src, a.code, a.dst));
                let mut pos = 0usize;
                while pos < buf.len() {
                    let part = ((buf[pos].src as usize) / nodes_per_part).min(num_parts - 1);
                    let part_end_node = ((part + 1) * nodes_per_part).min(node_count);
                    let mut end = pos + 1;
                    while end < buf.len() && (buf[end].src as usize) < part_end_node {
                        end += 1;
                    }
                    let cont = &mut self.part_containers[part];
                    let file = FsOpenOptions::new().create(true).append(true).open(&cont.path)?;
                    let mut w = BufWriter::with_capacity(IO_BUF_BYTES.min(64 * 1024), file);
                    w.write_all(&[flags])?;
                    for arc in &buf[pos..end] {
                        arc.write_with_flags(flags, &mut w)?;
                    }
                    w.flush()?;
                    let byte_len = 1 + ((end - pos) as u64) * rec_bytes;
                    let offset = cont.len;
                    cont.len += byte_len;
                    cont.runs.push(RunSlice { offset, byte_len, flags });
                    self.spill_runs += 1;
                    pos = end;
                }
            }
        }
        self.arc_buf.clear();
        Ok(())
    }

    /// K-way merge all partitioned CSR runs and chunked attribute dictionaries and atomically stream
    /// the finalized `RGRAPH01` snapshot file to `out_path` from an in-memory [`NodeArena`].
    pub fn finish_to_file(
        self,
        out_path: &Path,
        schema: &Schema,
        arena: NodeArena,
        dataset: String,
    ) -> io::Result<ExternalBuildStats> {
        schema.validate()?;
        if arena.len() != self.node_count {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!(
                    "NodeArena len {} does not match ExternalCsrBuilder node_count {}",
                    arena.len(),
                    self.node_count
                ),
            ));
        }

        let opts = self.cfg.pack_options;
        let (key_blob, key_off, name_blob, name_off, labels, node_codes, node_scores) = arena.into_raw_parts();

        let mut key_pairs: Vec<(u64, NodeId)> = Vec::with_capacity(self.node_count);
        for i in 0..self.node_count {
            let s = key_off[i] as usize;
            let e = key_off[i + 1] as usize;
            if e > s {
                key_pairs.push((fnv1a_64(&key_blob[s..e]), i as NodeId));
            }
        }
        key_pairs.sort_unstable();
        let mut key_hashes = Vec::with_capacity(key_pairs.len());
        let mut key_nodes = Vec::with_capacity(key_pairs.len());
        for (h, id) in key_pairs {
            key_hashes.push(h);
            key_nodes.push(id);
        }
        let label_index =
            if opts.write_label_index && !labels.is_empty() { Some(LabelIndex::build(&labels)) } else { None };
        let key_radix = if self.node_count >= KEY_RADIX_MIN_NODES && !key_hashes.is_empty() {
            build_key_radix(&key_hashes)
        } else {
            Vec::new()
        };

        let parts = ArenaNodeParts {
            key_blob,
            key_off,
            key_hashes,
            key_nodes,
            key_radix,
            name_blob,
            name_off,
            labels,
            node_codes,
            node_scores,
            label_index,
        };
        self.finish_with_node_source(out_path, schema, NodeSectionSource::InMemory(Box::new(parts)), dataset)
    }

    /// K-way merge all partitioned CSR runs and stream the finalized `RGRAPH01` snapshot directly
    /// from disk-spilled [`FinalizedExternalNodes`] (zero in-RAM `NodeArena`, zero `labels: Vec<u8>`).
    pub fn finish_external_to_file(
        self,
        out_path: &Path,
        schema: &Schema,
        nodes: FinalizedExternalNodes,
        dataset: String,
    ) -> io::Result<ExternalBuildStats> {
        schema.validate()?;
        if (nodes.node_count as usize) != self.node_count {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!(
                    "ExternalNodeBuilder node_count {} does not match ExternalCsrBuilder node_count {}",
                    nodes.node_count, self.node_count
                ),
            ));
        }
        self.finish_with_node_source(out_path, schema, NodeSectionSource::External(Box::new(nodes)), dataset)
    }

    #[allow(clippy::too_many_lines, clippy::similar_names)]
    fn finish_with_node_source(
        mut self,
        out_path: &Path,
        schema: &Schema,
        mut node_source: NodeSectionSource,
        dataset: String,
    ) -> io::Result<ExternalBuildStats> {
        // Flush any remaining arcs to partitioned sorted runs.
        self.flush_arc_runs()?;
        self.arc_buf.shrink_to_fit();

        let opts = self.cfg.pack_options;
        let algo = opts.checksum;
        let work_dir = self.guard.path().to_path_buf();
        let compress_csr = self.cfg.compress_csr;

        let has_per_arc = self.has_weights || self.has_timestamps || self.has_amounts;
        #[cfg(test)]
        let force_large = self.force_large_arcs_layout;
        #[cfg(not(test))]
        let force_large = false;
        let arcs_fit_u32 = !force_large && u32::try_from(self.total_arcs).is_ok();
        let emit_csr_off = !compress_csr || arcs_fit_u32 || has_per_arc;
        let use_u32_off = arcs_fit_u32;
        let off_elem_size: u32 = if use_u32_off { 4 } else { 8 };
        let emit_degree = compress_csr && !emit_csr_off && self.node_count > 0;

        let alpha = schema.degree_penalty_alpha;
        let any_penalized_label = alpha > 0.0 && schema.labels.iter().any(|l| l.penalized);
        let emit_penalty = alpha > 0.0;

        let mut header_flags = COMPAT_FLAG_SORTED_CSR;
        if compress_csr {
            header_flags |= INCOMPAT_FLAG_COMPRESSED_CSR;
        }
        if algo == ChecksumAlgo::Crc32c {
            header_flags |= COMPAT_FLAG_CHECKSUM_CRC32C;
        }

        let schema_bytes = schema.to_bytes();

        // Reserve space for up to 36 sections at offset 0 of `.tmp` for single-pass `seek(0)` backfill.
        let mut snap_w = StreamingSnapshotWriter::create(out_path, dataset.len(), header_flags, algo, 36)?;
        snap_w.write_bytes_section(SectionKind::SchemaBlob, 1, schema_bytes.len() as u64, &schema_bytes)?;

        // Sidecar writers for secondary CSR sections; primary CSR payload (`CsrAdj` or `CsrCompData`)
        // streams directly inline into `.tmp` with zero temp file!
        let mut off_w =
            if emit_csr_off { Some(ChecksumFileWriter::create(work_dir.join("csr.off"), algo)?) } else { None };
        let mut etype_w =
            if compress_csr { None } else { Some(ChecksumFileWriter::create(work_dir.join("csr.etype"), algo)?) };
        let mut comp_off_u64_w =
            if compress_csr { Some(ChecksumFileWriter::create(work_dir.join("csr.comp_off64"), algo)?) } else { None };
        let mut degree_w =
            if emit_degree { Some(ChecksumFileWriter::create(work_dir.join("node.degree"), algo)?) } else { None };
        let mut penalty_w =
            if emit_penalty { Some(ChecksumFileWriter::create(work_dir.join("node.penalty"), algo)?) } else { None };
        let mut weights_w = if self.has_weights {
            Some(ChecksumFileWriter::create(work_dir.join("csr.arc_weights"), algo)?)
        } else {
            None
        };
        let mut ts_w = if self.has_timestamps {
            Some(ChecksumFileWriter::create(work_dir.join("csr.arc_timestamps"), algo)?)
        } else {
            None
        };
        let mut amt_w = if self.has_amounts {
            Some(ChecksumFileWriter::create(work_dir.join("csr.arc_amounts"), algo)?)
        } else {
            None
        };

        let mut arc_cursor = 0u64;
        let mut comp_cursor = 0u64;
        let mut min_explicit_weight = f64::INFINITY;

        let col_flags = MergeColFlags {
            has_weights: self.has_weights,
            has_timestamps: self.has_timestamps,
            has_amounts: self.has_amounts,
            compress_csr,
        };
        let num_parts = self.num_parts;
        let nodes_per_part = self.nodes_per_part;
        let node_count = self.node_count;
        let budget = self.cfg.effective_budget();
        let requested_threads = self.cfg.effective_threads();
        let effective_threads = requested_threads.min(num_parts).max(1);
        let per_worker_fanin = MAX_MERGE_FANIN.min((256 / effective_threads).max(8));
        let reader_buf_cap = (budget / (effective_threads * per_worker_fanin * 4)).clamp(4 * 1024, 64 * 1024);
        let chunk_target_bytes = (budget / (effective_threads * 6).max(4)).clamp(32 * 1024, 8 * 1024 * 1024);

        let mut label_stream = if emit_penalty {
            Some(match &node_source {
                NodeSectionSource::InMemory(p) => LabelStream::Slice(&p.labels, 0),
                NodeSectionSource::External(ext) => {
                    LabelStream::File(BufReader::with_capacity(IO_BUF_BYTES, File::open(&ext.label.path)?))
                }
            })
        } else {
            None
        };

        let primary_kind = if compress_csr { SectionKind::CsrCompData } else { SectionKind::CsrAdj };
        let primary_elem_size = if compress_csr { 1 } else { 4 };
        let mut primary_inline = snap_w.begin_inline_section(primary_kind, primary_elem_size)?;

        let mut consume_msg = |msg: MergeMsg| -> io::Result<bool> {
            match msg {
                #[cfg(not(target_family = "wasm"))]
                MergeMsg::PartDone => return Ok(true),
                MergeMsg::FlatChunk {
                    adj_bytes,
                    etype,
                    weights_bytes,
                    ts_bytes,
                    amt_bytes,
                    node_degrees,
                    min_weight,
                } => {
                    primary_inline.write_bytes(&adj_bytes)?;
                    if let Some(ref mut ew) = etype_w {
                        ew.write_bytes(&etype)?;
                    }
                    if let Some(ref mut ww) = weights_w {
                        ww.write_bytes(&weights_bytes)?;
                        if min_weight < min_explicit_weight {
                            min_explicit_weight = min_weight;
                        }
                    }
                    if let Some(ref mut tw) = ts_w {
                        tw.write_bytes(&ts_bytes)?;
                    }
                    if let Some(ref mut aw) = amt_w {
                        aw.write_bytes(&amt_bytes)?;
                    }
                    for deg in node_degrees {
                        if let Some(ref mut ow) = off_w {
                            if use_u32_off {
                                ow.write_bytes(&(arc_cursor as u32).to_le_bytes())?;
                            } else {
                                ow.write_bytes(&arc_cursor.to_le_bytes())?;
                            }
                        }
                        arc_cursor += u64::from(deg);
                        if let Some(ref mut pw) = penalty_w {
                            let lbl = label_stream.as_mut().unwrap().next_label()?;
                            let pen = if any_penalized_label && schema.label_is_penalized(lbl) {
                                Graph::penalty_of(alpha, deg)
                            } else {
                                0.0f32
                            };
                            pw.write_bytes(&pen.to_le_bytes())?;
                        }
                    }
                }
                MergeMsg::CompChunk {
                    comp_data,
                    row_byte_lens,
                    row_degrees,
                    weights_bytes,
                    ts_bytes,
                    amt_bytes,
                    min_weight,
                } => {
                    primary_inline.write_bytes(&comp_data)?;
                    if let Some(ref mut ww) = weights_w {
                        ww.write_bytes(&weights_bytes)?;
                        if min_weight < min_explicit_weight {
                            min_explicit_weight = min_weight;
                        }
                    }
                    if let Some(ref mut tw) = ts_w {
                        tw.write_bytes(&ts_bytes)?;
                    }
                    if let Some(ref mut aw) = amt_w {
                        aw.write_bytes(&amt_bytes)?;
                    }
                    for (rbytes, deg) in row_byte_lens.into_iter().zip(row_degrees) {
                        if let Some(ref mut cow) = comp_off_u64_w {
                            cow.write_bytes(&comp_cursor.to_le_bytes())?;
                        }
                        comp_cursor += rbytes;
                        if let Some(ref mut ow) = off_w {
                            if use_u32_off {
                                ow.write_bytes(&(arc_cursor as u32).to_le_bytes())?;
                            } else {
                                ow.write_bytes(&arc_cursor.to_le_bytes())?;
                            }
                        }
                        if let Some(ref mut dw) = degree_w {
                            dw.write_bytes(&deg.to_le_bytes())?;
                        }
                        arc_cursor += u64::from(deg);
                        if let Some(ref mut pw) = penalty_w {
                            let lbl = label_stream.as_mut().unwrap().next_label()?;
                            let pen = if any_penalized_label && schema.label_is_penalized(lbl) {
                                Graph::penalty_of(alpha, deg)
                            } else {
                                0.0f32
                            };
                            pw.write_bytes(&pen.to_le_bytes())?;
                        }
                    }
                }
            }
            Ok(false)
        };

        let mut containers = std::mem::take(&mut self.part_containers);

        #[cfg(not(target_family = "wasm"))]
        if effective_threads > 1 && num_parts > 1 {
            // Partition worker i owns partitions p = i, i + T, i + 2T, ... and pushes bounded chunks
            // into its dedicated sync_channel(2). The writer drains partitions 0..num_parts in
            // strict order, so peak merge RAM is bounded and deadlock is impossible.
            let mut per_worker_parts: Vec<Vec<(usize, PartContainer)>> =
                (0..effective_threads).map(|_| Vec::new()).collect();
            for (part, cont) in containers.into_iter().enumerate() {
                per_worker_parts[part % effective_threads].push((part, cont));
            }
            let mut txs = Vec::with_capacity(effective_threads);
            let mut rxs = Vec::with_capacity(effective_threads);
            for _ in 0..effective_threads {
                let (tx, rx) = std::sync::mpsc::sync_channel::<io::Result<MergeMsg>>(2);
                txs.push(tx);
                rxs.push(rx);
            }

            let work_dir_ref = &work_dir;
            std::thread::scope(|scope| -> io::Result<()> {
                let mut handles = Vec::with_capacity(effective_threads);
                for (assigned, tx) in per_worker_parts.into_iter().zip(txs) {
                    handles.push(scope.spawn(move || {
                        for (part, cont) in assigned {
                            let res = merge_partition_stream(
                                work_dir_ref,
                                part,
                                cont,
                                nodes_per_part,
                                node_count,
                                per_worker_fanin,
                                reader_buf_cap,
                                chunk_target_bytes,
                                col_flags,
                                |msg| {
                                    tx.send(Ok(msg))
                                        .map_err(|_| io::Error::new(ErrorKind::BrokenPipe, "merge writer closed"))
                                },
                            );
                            match res {
                                Ok(()) => {
                                    if tx.send(Ok(MergeMsg::PartDone)).is_err() {
                                        break;
                                    }
                                }
                                Err(e) => {
                                    let _ = tx.send(Err(e));
                                    break;
                                }
                            }
                        }
                    }));
                }

                let mut drain_err: Option<io::Error> = None;
                'parts: for part in 0..num_parts {
                    let rx = &rxs[part % effective_threads];
                    loop {
                        match rx.recv() {
                            Ok(Ok(msg)) => match consume_msg(msg) {
                                Ok(true) => break,
                                Ok(false) => {}
                                Err(e) => {
                                    drain_err = Some(e);
                                    break 'parts;
                                }
                            },
                            Ok(Err(e)) => {
                                drain_err = Some(e);
                                break 'parts;
                            }
                            Err(_) => {
                                drain_err = Some(io::Error::other("CSR merge worker terminated unexpectedly"));
                                break 'parts;
                            }
                        }
                    }
                }
                // Drop receivers before joining so any worker blocked on send unblocks immediately.
                drop(rxs);
                for h in handles {
                    if h.join().is_err() && drain_err.is_none() {
                        drain_err = Some(io::Error::other("CSR merge worker panicked"));
                    }
                }
                if let Some(e) = drain_err {
                    return Err(e);
                }
                Ok(())
            })?;
        } else {
            for (part, cont) in containers.drain(..).enumerate() {
                merge_partition_stream(
                    &work_dir,
                    part,
                    cont,
                    nodes_per_part,
                    node_count,
                    per_worker_fanin,
                    reader_buf_cap,
                    chunk_target_bytes,
                    col_flags,
                    |msg| {
                        let _ = consume_msg(msg)?;
                        Ok(())
                    },
                )?;
            }
        }

        #[cfg(target_family = "wasm")]
        {
            for (part, cont) in containers.drain(..).enumerate() {
                merge_partition_stream(
                    &work_dir,
                    part,
                    cont,
                    nodes_per_part,
                    node_count,
                    per_worker_fanin,
                    reader_buf_cap,
                    chunk_target_bytes,
                    col_flags,
                    |msg| {
                        let _ = consume_msg(msg)?;
                        Ok(())
                    },
                )?;
            }
        }

        // Release label file reader handle before unlinking `node.label` on Windows.
        drop(label_stream);

        let primary_elem_len = if compress_csr { comp_cursor } else { arc_cursor };
        let _ = primary_inline.finish(primary_elem_len);

        // Write sentinel final offsets off[node_count] == arc_cursor / comp_off[node_count] == comp_cursor.
        if let Some(ref mut ow) = off_w {
            if use_u32_off {
                ow.write_bytes(&(arc_cursor as u32).to_le_bytes())?;
            } else {
                ow.write_bytes(&arc_cursor.to_le_bytes())?;
            }
        }
        if let Some(ref mut cow) = comp_off_u64_w {
            cow.write_bytes(&comp_cursor.to_le_bytes())?;
        }

        let sec_off = match off_w {
            Some(w) => Some(w.finish()?),
            None => None,
        };
        let sec_etype = match etype_w {
            Some(w) => Some(w.finish()?),
            None => None,
        };
        let sec_comp_off_u64 = match comp_off_u64_w {
            Some(w) => Some(w.finish()?),
            None => None,
        };
        let sec_degree = match degree_w {
            Some(w) => Some(w.finish()?),
            None => None,
        };
        let sec_penalty = match penalty_w {
            Some(w) => Some(w.finish()?),
            None => None,
        };
        let sec_weights = match weights_w {
            Some(w) => Some(w.finish()?),
            None => None,
        };
        let sec_ts = match ts_w {
            Some(w) => Some(w.finish()?),
            None => None,
        };
        let sec_amt = match amt_w {
            Some(w) => Some(w.finish()?),
            None => None,
        };

        // Finish node/edge attribute external merge-sorts.
        let fin_na = match &mut node_source {
            NodeSectionSource::External(ext) if ext.staged_na.is_some() => {
                if self.node_attrs.next_seq > 0 {
                    return Err(io::Error::new(
                        ErrorKind::InvalidInput,
                        "node attributes were pushed to both ExternalNodeBuilder and ExternalCsrBuilder; push to only one",
                    ));
                }
                let na = ext.staged_na.take().unwrap();
                na.finish(algo, ext.keep_rank.as_ref())?
            }
            _ => self.node_attrs.finish(algo, None)?,
        };
        let fin_ea = self.edge_attrs.finish(algo)?;
        let dict_spill_runs = fin_na.dict.spill_runs + fin_ea.dict.spill_runs;

        // Emit remaining CSR sections, unlinking each temp sidecar immediately after appending!
        if let Some(ref foff) = sec_off {
            snap_w.write_file_section(
                SectionKind::CsrOff,
                off_elem_size,
                (self.node_count + 1) as u64,
                foff.byte_len,
                foff.checksum,
                &foff.path,
                true,
            )?;
        }
        if let Some(ref fet) = sec_etype {
            snap_w.write_file_section(
                SectionKind::CsrEtype,
                1,
                arc_cursor,
                fet.byte_len,
                fet.checksum,
                &fet.path,
                true,
            )?;
        }
        if let Some(ref fco) = sec_comp_off_u64 {
            let off_count = (self.node_count + 1) as u64;
            if !force_large && u32::try_from(comp_cursor).is_ok() {
                // Stream-narrow u64 -> u32 directly into `.tmp` inline section (zero comp_off32 temp file!).
                let mut inline = snap_w.begin_inline_section(SectionKind::CsrCompOff, 4)?;
                {
                    let mut r = BufReader::with_capacity(IO_BUF_BYTES, File::open(&fco.path)?);
                    let mut in_buf = vec![0u8; IO_BUF_BYTES];
                    let mut out_buf = Vec::with_capacity(IO_BUF_BYTES / 2);
                    let mut rem = off_count;
                    while rem > 0 {
                        let elems = rem.min((in_buf.len() / 8) as u64) as usize;
                        r.read_exact(&mut in_buf[..elems * 8])?;
                        out_buf.clear();
                        for &c in in_buf[..elems * 8].as_chunks::<8>().0 {
                            let v = u64::from_le_bytes(c) as u32;
                            out_buf.extend_from_slice(&v.to_le_bytes());
                        }
                        inline.write_bytes(&out_buf)?;
                        rem -= elems as u64;
                    }
                }
                let _ = fs::remove_file(&fco.path);
                let _ = inline.finish(off_count);
            } else {
                snap_w.write_file_section(
                    SectionKind::CsrCompOff,
                    8,
                    off_count,
                    fco.byte_len,
                    fco.checksum,
                    &fco.path,
                    true,
                )?;
            }
        }
        if let Some(ref fw) = sec_weights {
            snap_w.write_file_section(
                SectionKind::CsrArcWeights,
                4,
                arc_cursor,
                fw.byte_len,
                fw.checksum,
                &fw.path,
                true,
            )?;
        } else {
            snap_w.write_bytes_section(SectionKind::CsrArcWeights, 4, 0, &[])?;
        }
        if let Some(ref fd) = sec_degree {
            snap_w.write_file_section(
                SectionKind::NodeDegree,
                4,
                self.node_count as u64,
                fd.byte_len,
                fd.checksum,
                &fd.path,
                true,
            )?;
        } else {
            snap_w.write_bytes_section(SectionKind::NodeDegree, 4, 0, &[])?;
        }

        // Emit NodeLabel, NodePenalty, Key*, Name* from either NodeArena or disk-spilled ExternalNodeBuilder.
        match &node_source {
            NodeSectionSource::InMemory(p) => {
                snap_w.write_bytes_section(SectionKind::NodeLabel, 1, p.labels.len() as u64, &p.labels)?;
            }
            NodeSectionSource::External(ext) => {
                snap_w.write_file_section(
                    SectionKind::NodeLabel,
                    1,
                    u64::from(ext.node_count),
                    ext.label.byte_len,
                    ext.label.checksum,
                    &ext.label.path,
                    true,
                )?;
            }
        }
        if let Some(ref fp) = sec_penalty {
            snap_w.write_file_section(
                SectionKind::NodePenalty,
                4,
                self.node_count as u64,
                fp.byte_len,
                fp.checksum,
                &fp.path,
                true,
            )?;
        } else {
            snap_w.write_bytes_section(SectionKind::NodePenalty, 4, 0, &[])?;
        }

        match &node_source {
            NodeSectionSource::InMemory(p) => {
                snap_w.write_bytes_section(SectionKind::KeyBlob, 1, p.key_blob.len() as u64, &p.key_blob)?;
                snap_w.write_bytes_section(SectionKind::KeyOff, 8, p.key_off.len() as u64, as_bytes(&p.key_off))?;
                snap_w.write_bytes_section(
                    SectionKind::KeyHashes,
                    8,
                    p.key_hashes.len() as u64,
                    as_bytes(&p.key_hashes),
                )?;
                snap_w.write_bytes_section(
                    SectionKind::KeyNodes,
                    4,
                    p.key_nodes.len() as u64,
                    as_bytes(&p.key_nodes),
                )?;
                snap_w.write_bytes_section(SectionKind::NameBlob, 1, p.name_blob.len() as u64, &p.name_blob)?;
                snap_w.write_bytes_section(SectionKind::NameOff, 8, p.name_off.len() as u64, as_bytes(&p.name_off))?;
            }
            NodeSectionSource::External(ext) => {
                snap_w.write_file_section(
                    SectionKind::KeyBlob,
                    1,
                    ext.key_blob.byte_len,
                    ext.key_blob.byte_len,
                    ext.key_blob.checksum,
                    &ext.key_blob.path,
                    true,
                )?;
                snap_w.write_file_section(
                    SectionKind::KeyOff,
                    8,
                    u64::from(ext.node_count) + 1,
                    ext.key_off.byte_len,
                    ext.key_off.checksum,
                    &ext.key_off.path,
                    true,
                )?;
                snap_w.write_file_section(
                    SectionKind::KeyHashes,
                    8,
                    ext.key_hash_count,
                    ext.key_hashes.byte_len,
                    ext.key_hashes.checksum,
                    &ext.key_hashes.path,
                    true,
                )?;
                snap_w.write_file_section(
                    SectionKind::KeyNodes,
                    4,
                    ext.key_hash_count,
                    ext.key_nodes.byte_len,
                    ext.key_nodes.checksum,
                    &ext.key_nodes.path,
                    true,
                )?;
                if let (Some(nb), Some(no)) = (&ext.name_blob, &ext.name_off) {
                    snap_w.write_file_section(
                        SectionKind::NameBlob,
                        1,
                        nb.byte_len,
                        nb.byte_len,
                        nb.checksum,
                        &nb.path,
                        true,
                    )?;
                    snap_w.write_file_section(
                        SectionKind::NameOff,
                        8,
                        u64::from(ext.node_count) + 1,
                        no.byte_len,
                        no.checksum,
                        &no.path,
                        true,
                    )?;
                } else {
                    snap_w.write_bytes_section(SectionKind::NameBlob, 1, 0, &[])?;
                    snap_w.write_bytes_section(SectionKind::NameOff, 8, 0, &[])?;
                }
            }
        }

        // Emit NodeAttrs & EdgeAttrs sections, unlinking each temp sidecar immediately!
        snap_w.write_file_section(
            SectionKind::NodeAttrDictBlob,
            1,
            fin_na.dict.blob_bytes,
            fin_na.dict.blob_bytes,
            fin_na.dict.blob_checksum,
            &fin_na.dict.blob_path,
            true,
        )?;
        snap_w.write_file_section(
            SectionKind::NodeAttrDictOff,
            8,
            fin_na.dict.off_elem_len,
            fin_na.dict.off_bytes,
            fin_na.dict.off_checksum,
            &fin_na.dict.off_path,
            true,
        )?;
        snap_w.write_file_section(
            SectionKind::NodeAttrNodes,
            4,
            fin_na.row_count,
            fin_na.nodes.byte_len,
            fin_na.nodes.checksum,
            &fin_na.nodes.path,
            true,
        )?;
        snap_w.write_file_section(
            SectionKind::NodeAttrNames,
            4,
            fin_na.row_count,
            fin_na.names.byte_len,
            fin_na.names.checksum,
            &fin_na.names.path,
            true,
        )?;
        snap_w.write_file_section(
            SectionKind::NodeAttrTags,
            1,
            fin_na.row_count,
            fin_na.tags.byte_len,
            fin_na.tags.checksum,
            &fin_na.tags.path,
            true,
        )?;
        snap_w.write_file_section(
            SectionKind::NodeAttrValues,
            8,
            fin_na.row_count,
            fin_na.values.byte_len,
            fin_na.values.checksum,
            &fin_na.values.path,
            true,
        )?;

        snap_w.write_file_section(
            SectionKind::EdgeAttrDictBlob,
            1,
            fin_ea.dict.blob_bytes,
            fin_ea.dict.blob_bytes,
            fin_ea.dict.blob_checksum,
            &fin_ea.dict.blob_path,
            true,
        )?;
        snap_w.write_file_section(
            SectionKind::EdgeAttrDictOff,
            8,
            fin_ea.dict.off_elem_len,
            fin_ea.dict.off_bytes,
            fin_ea.dict.off_checksum,
            &fin_ea.dict.off_path,
            true,
        )?;
        snap_w.write_file_section(
            SectionKind::EdgeAttrPairs,
            8,
            fin_ea.row_count,
            fin_ea.pairs.byte_len,
            fin_ea.pairs.checksum,
            &fin_ea.pairs.path,
            true,
        )?;
        snap_w.write_file_section(
            SectionKind::EdgeAttrEtypes,
            1,
            fin_ea.row_count,
            fin_ea.etypes.byte_len,
            fin_ea.etypes.checksum,
            &fin_ea.etypes.path,
            true,
        )?;
        snap_w.write_file_section(
            SectionKind::EdgeAttrNames,
            4,
            fin_ea.row_count,
            fin_ea.names.byte_len,
            fin_ea.names.checksum,
            &fin_ea.names.path,
            true,
        )?;
        snap_w.write_file_section(
            SectionKind::EdgeAttrTags,
            1,
            fin_ea.row_count,
            fin_ea.tags.byte_len,
            fin_ea.tags.checksum,
            &fin_ea.tags.path,
            true,
        )?;
        snap_w.write_file_section(
            SectionKind::EdgeAttrValues,
            8,
            fin_ea.row_count,
            fin_ea.values.byte_len,
            fin_ea.values.checksum,
            &fin_ea.values.path,
            true,
        )?;

        // Optional hot columns, LabelIndex, KeyRadixIndex, GraphStats.
        if let Some(ref fts) = sec_ts {
            snap_w.write_file_section(
                SectionKind::CsrArcTimestamps,
                8,
                arc_cursor,
                fts.byte_len,
                fts.checksum,
                &fts.path,
                true,
            )?;
        }
        if let Some(ref famt) = sec_amt {
            snap_w.write_file_section(
                SectionKind::CsrArcAmounts,
                8,
                arc_cursor,
                famt.byte_len,
                famt.checksum,
                &famt.path,
                true,
            )?;
        }
        match &node_source {
            NodeSectionSource::InMemory(p) => {
                if let Some(ref codes) = p.node_codes
                    && !codes.is_empty()
                {
                    snap_w.write_bytes_section(SectionKind::NodeHotCodes, 4, codes.len() as u64, as_bytes(codes))?;
                }
                if let Some(ref scores) = p.node_scores
                    && !scores.is_empty()
                {
                    snap_w.write_bytes_section(SectionKind::NodeHotScores, 4, scores.len() as u64, as_bytes(scores))?;
                }
                if let Some(ref lidx) = p.label_index
                    && !lidx.is_empty()
                {
                    snap_w.write_bytes_section(
                        SectionKind::LabelIndex,
                        1,
                        lidx.as_bytes().len() as u64,
                        lidx.as_bytes(),
                    )?;
                }
                if !p.key_radix.is_empty() {
                    snap_w.write_bytes_section(
                        SectionKind::KeyRadixIndex,
                        8,
                        p.key_radix.len() as u64,
                        as_bytes(&p.key_radix),
                    )?;
                }
            }
            NodeSectionSource::External(ext) => {
                if let Some(ref hc) = ext.hot_codes {
                    snap_w.write_file_section(
                        SectionKind::NodeHotCodes,
                        4,
                        u64::from(ext.node_count),
                        hc.byte_len,
                        hc.checksum,
                        &hc.path,
                        true,
                    )?;
                }
                if let Some(ref hs) = ext.hot_scores {
                    snap_w.write_file_section(
                        SectionKind::NodeHotScores,
                        4,
                        u64::from(ext.node_count),
                        hs.byte_len,
                        hs.checksum,
                        &hs.path,
                        true,
                    )?;
                }
                if let Some(ref lidx) = ext.label_index
                    && !lidx.is_empty()
                {
                    snap_w.write_bytes_section(
                        SectionKind::LabelIndex,
                        1,
                        lidx.as_bytes().len() as u64,
                        lidx.as_bytes(),
                    )?;
                }
                if !ext.key_radix.is_empty() {
                    snap_w.write_bytes_section(
                        SectionKind::KeyRadixIndex,
                        8,
                        ext.key_radix.len() as u64,
                        as_bytes(&ext.key_radix),
                    )?;
                }
            }
        }
        let graph_stats_bytes = encode_graph_stats(min_explicit_weight);
        snap_w.write_bytes_section(SectionKind::GraphStats, 1, graph_stats_bytes.len() as u64, &graph_stats_bytes)?;

        let provenance = Provenance {
            node_count: self.node_count as u32,
            edge_count: arc_cursor / 2,
            created_at: Provenance::now_unix(),
            dataset,
        };
        let file_bytes = snap_w.finish(&provenance)?;
        Ok(ExternalBuildStats {
            node_count: provenance.node_count,
            edge_count: provenance.edge_count,
            file_bytes,
            arc_spill_runs: self.spill_runs,
            partitions: self.num_parts,
            dict_spill_runs,
        })
    }
}

#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
fn merge_partition_stream(
    work_dir: &Path,
    part: usize,
    mut container: PartContainer,
    nodes_per_part: usize,
    node_count: usize,
    per_worker_fanin: usize,
    reader_buf_cap: usize,
    chunk_target_bytes: usize,
    cols: MergeColFlags,
    mut emit: impl FnMut(MergeMsg) -> io::Result<()>,
) -> io::Result<()> {
    let u_start = part * nodes_per_part;
    let u_end = ((part + 1) * nodes_per_part).min(node_count);
    if u_start >= u_end {
        let _ = fs::remove_file(&container.path);
        return Ok(());
    }

    // Multi-pass bounded-fan-in reduction inside a single per-pass container file.
    let mut merge_pass = 0usize;
    while container.runs.len() > per_worker_fanin {
        let next_path = work_dir.join(format!("csr_p{part}_m{merge_pass}.runs"));
        let mut next_runs = Vec::with_capacity(container.runs.len().div_ceil(per_worker_fanin));
        let mut next_len = 0u64;
        {
            let mut w = BufWriter::with_capacity(IO_BUF_BYTES, File::create(&next_path)?);
            for batch in container.runs.chunks(per_worker_fanin) {
                let out_flags = batch.iter().fold(0u8, |acc, s| acc | s.flags);
                let rec_bytes = run_record_bytes(out_flags) as u64;
                let offset = next_len;
                w.write_all(&[out_flags])?;
                let mut count = 0u64;
                {
                    let mut readers = Vec::with_capacity(batch.len());
                    let mut heads: Vec<Option<SpillArc>> = vec![None; batch.len()];
                    let mut heap: BinaryHeap<Reverse<(NodeId, u8, NodeId, usize)>> =
                        BinaryHeap::with_capacity(batch.len());
                    for (ridx, &slice) in batch.iter().enumerate() {
                        let mut r = RunSliceReader::open(&container.path, slice, reader_buf_cap)?;
                        if let Some(arc) = r.next_arc()? {
                            heap.push(Reverse((arc.src, arc.code, arc.dst, ridx)));
                            heads[ridx] = Some(arc);
                        }
                        readers.push(r);
                    }
                    while let Some(Reverse((_, _, _, ridx))) = heap.pop() {
                        let arc = heads[ridx].take().unwrap();
                        if let Some(next_arc) = readers[ridx].next_arc()? {
                            heap.push(Reverse((next_arc.src, next_arc.code, next_arc.dst, ridx)));
                            heads[ridx] = Some(next_arc);
                        }
                        arc.write_with_flags(out_flags, &mut w)?;
                        count += 1;
                    }
                }
                let byte_len = 1 + count * rec_bytes;
                next_len += byte_len;
                next_runs.push(RunSlice { offset, byte_len, flags: out_flags });
            }
            w.flush()?;
        }
        let _ = fs::remove_file(&container.path);
        container = PartContainer { path: next_path, len: next_len, runs: next_runs };
        merge_pass += 1;
    }

    // Final k-way merge for partition `part` producing bounded chunks.
    {
        let mut readers: Vec<RunSliceReader> = Vec::with_capacity(container.runs.len());
        let mut heads: Vec<Option<SpillArc>> = vec![None; container.runs.len()];
        let mut heap: BinaryHeap<Reverse<(NodeId, u8, NodeId, usize)>> =
            BinaryHeap::with_capacity(container.runs.len());

        for (ridx, &slice) in container.runs.iter().enumerate() {
            let mut r = RunSliceReader::open(&container.path, slice, reader_buf_cap)?;
            if let Some(arc) = r.next_arc()? {
                heap.push(Reverse((arc.src, arc.code, arc.dst, ridx)));
                heads[ridx] = Some(arc);
            }
            readers.push(r);
        }

        if cols.compress_csr {
            let mut comp_data = Vec::new();
            let mut row_byte_lens = Vec::new();
            let mut row_degrees = Vec::new();
            let mut weights_bytes = Vec::new();
            let mut ts_bytes = Vec::new();
            let mut amt_bytes = Vec::new();
            let mut min_weight = f64::INFINITY;
            let mut row_etype: Vec<u8> = Vec::new();
            let mut row_adj: Vec<NodeId> = Vec::new();
            let mut scratch = RowEncodeScratch::default();

            for u in u_start..u_end {
                let u_id = u as NodeId;
                row_etype.clear();
                row_adj.clear();
                while let Some(&Reverse((src, _, _, _))) = heap.peek() {
                    if src != u_id {
                        break;
                    }
                    let Reverse((_, _, _, ridx)) = heap.pop().unwrap();
                    let arc = heads[ridx].take().unwrap();
                    if let Some(next_arc) = readers[ridx].next_arc()? {
                        heap.push(Reverse((next_arc.src, next_arc.code, next_arc.dst, ridx)));
                        heads[ridx] = Some(next_arc);
                    }
                    row_etype.push(arc.code);
                    row_adj.push(arc.dst);
                    if cols.has_weights {
                        weights_bytes.extend_from_slice(&arc.weight.to_le_bytes());
                        if arc.weight.is_finite() && arc.weight > 0.0 {
                            let wf = f64::from(arc.weight);
                            if wf < min_weight {
                                min_weight = wf;
                            }
                        }
                    }
                    if cols.has_timestamps {
                        ts_bytes.extend_from_slice(&arc.ts.to_le_bytes());
                    }
                    if cols.has_amounts {
                        amt_bytes.extend_from_slice(&arc.amount.to_le_bytes());
                    }
                }
                let before = comp_data.len();
                csr_codec::encode_row(&row_etype, &row_adj, &mut scratch, &mut comp_data);
                let row_len = (comp_data.len() - before) as u64;
                row_byte_lens.push(row_len);
                row_degrees.push(row_adj.len() as u32);

                let buffered =
                    comp_data.len() + weights_bytes.len() + ts_bytes.len() + amt_bytes.len() + row_byte_lens.len() * 12;
                if buffered >= chunk_target_bytes {
                    emit(MergeMsg::CompChunk {
                        comp_data: std::mem::take(&mut comp_data),
                        row_byte_lens: std::mem::take(&mut row_byte_lens),
                        row_degrees: std::mem::take(&mut row_degrees),
                        weights_bytes: std::mem::take(&mut weights_bytes),
                        ts_bytes: std::mem::take(&mut ts_bytes),
                        amt_bytes: std::mem::take(&mut amt_bytes),
                        min_weight,
                    })?;
                    min_weight = f64::INFINITY;
                }
            }
            if !row_byte_lens.is_empty() || !comp_data.is_empty() {
                emit(MergeMsg::CompChunk {
                    comp_data,
                    row_byte_lens,
                    row_degrees,
                    weights_bytes,
                    ts_bytes,
                    amt_bytes,
                    min_weight,
                })?;
            }
        } else {
            let mut adj_bytes = Vec::new();
            let mut etype = Vec::new();
            let mut weights_bytes = Vec::new();
            let mut ts_bytes = Vec::new();
            let mut amt_bytes = Vec::new();
            let mut node_degrees = Vec::new();
            let mut min_weight = f64::INFINITY;

            for u in u_start..u_end {
                let u_id = u as NodeId;
                let mut deg = 0u32;
                while let Some(&Reverse((src, _, _, _))) = heap.peek() {
                    if src != u_id {
                        break;
                    }
                    let Reverse((_, _, _, ridx)) = heap.pop().unwrap();
                    let arc = heads[ridx].take().unwrap();
                    if let Some(next_arc) = readers[ridx].next_arc()? {
                        heap.push(Reverse((next_arc.src, next_arc.code, next_arc.dst, ridx)));
                        heads[ridx] = Some(next_arc);
                    }
                    adj_bytes.extend_from_slice(&arc.dst.to_le_bytes());
                    etype.push(arc.code);
                    if cols.has_weights {
                        weights_bytes.extend_from_slice(&arc.weight.to_le_bytes());
                        if arc.weight.is_finite() && arc.weight > 0.0 {
                            let wf = f64::from(arc.weight);
                            if wf < min_weight {
                                min_weight = wf;
                            }
                        }
                    }
                    if cols.has_timestamps {
                        ts_bytes.extend_from_slice(&arc.ts.to_le_bytes());
                    }
                    if cols.has_amounts {
                        amt_bytes.extend_from_slice(&arc.amount.to_le_bytes());
                    }
                    deg = deg.saturating_add(1);

                    // Flush mid-node for mega-hubs so peak merge RAM stays strictly bounded!
                    let buffered = adj_bytes.len()
                        + etype.len()
                        + weights_bytes.len()
                        + ts_bytes.len()
                        + amt_bytes.len()
                        + node_degrees.len() * 4;
                    if buffered >= chunk_target_bytes {
                        emit(MergeMsg::FlatChunk {
                            adj_bytes: std::mem::take(&mut adj_bytes),
                            etype: std::mem::take(&mut etype),
                            weights_bytes: std::mem::take(&mut weights_bytes),
                            ts_bytes: std::mem::take(&mut ts_bytes),
                            amt_bytes: std::mem::take(&mut amt_bytes),
                            node_degrees: std::mem::take(&mut node_degrees),
                            min_weight,
                        })?;
                        min_weight = f64::INFINITY;
                    }
                }
                node_degrees.push(deg);
                let buffered = adj_bytes.len()
                    + etype.len()
                    + weights_bytes.len()
                    + ts_bytes.len()
                    + amt_bytes.len()
                    + node_degrees.len() * 4;
                if buffered >= chunk_target_bytes {
                    emit(MergeMsg::FlatChunk {
                        adj_bytes: std::mem::take(&mut adj_bytes),
                        etype: std::mem::take(&mut etype),
                        weights_bytes: std::mem::take(&mut weights_bytes),
                        ts_bytes: std::mem::take(&mut ts_bytes),
                        amt_bytes: std::mem::take(&mut amt_bytes),
                        node_degrees: std::mem::take(&mut node_degrees),
                        min_weight,
                    })?;
                    min_weight = f64::INFINITY;
                }
            }
            if !node_degrees.is_empty() || !adj_bytes.is_empty() {
                emit(MergeMsg::FlatChunk {
                    adj_bytes,
                    etype,
                    weights_bytes,
                    ts_bytes,
                    amt_bytes,
                    node_degrees,
                    min_weight,
                })?;
            }
        }
    }
    let _ = fs::remove_file(&container.path);
    Ok(())
}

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
            let mut pos = (e.hash as usize) & mask;
            while next[pos] != HP_EMPTY_SLOT {
                pos = (pos + 1) & mask;
            }
            next[pos] = idx as u32;
        }
        self.slots = next;
    }

    /// Insert `(hash, seq_id, label, key)` during Stage 1 dedup. Returns `true` if kept, `false` if duplicate.
    fn insert_dedup(&mut self, hash: u64, node_id: NodeId, label: LabelId, key: &[u8], bare_any_label: bool) -> bool {
        if (self.entries.len() + 1) * 2 >= self.slots.len() {
            self.grow();
        }
        let mask = self.slots.len() - 1;
        let mut pos = (hash as usize) & mask;
        loop {
            let slot = self.slots[pos];
            if slot == HP_EMPTY_SLOT {
                let key_start = self.key_blob.len() as u32;
                self.key_blob.extend_from_slice(key);
                let idx = self.entries.len() as u32;
                self.entries.push(HpEntry { hash, node_id, label, key_start, key_len: key.len() as u32 });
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
        let key_start = self.key_blob.len() as u32;
        self.key_blob.extend_from_slice(key);
        let idx = self.entries.len() as u32;
        self.entries.push(HpEntry { hash, node_id, label, key_start, key_len: key.len() as u32 });
        let mask = self.slots.len() - 1;
        let mut pos = (hash as usize) & mask;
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
        let mut pos = (hash as usize) & mask;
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
    let hash = u64::from_le_bytes(hdr[0..8].try_into().unwrap());
    let seq_id = u32::from_le_bytes(hdr[8..12].try_into().unwrap());
    let label = hdr[12];
    let flags = hdr[13];
    let key_len = u32::from_le_bytes(hdr[14..18].try_into().unwrap()) as usize;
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
    guard: SpillDirGuard,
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
    _guard: SpillDirGuard,
    work_dir: PathBuf,
    budget: usize,
    num_hp: usize,
    pub node_count: u32,
    key_blob: FinishedFileSection,
    key_off: FinishedFileSection,
    key_hashes: FinishedFileSection,
    key_nodes: FinishedFileSection,
    key_hash_count: u64,
    key_radix: Vec<u64>,
    name_blob: Option<FinishedFileSection>,
    name_off: Option<FinishedFileSection>,
    label: FinishedFileSection,
    label_index: Option<LabelIndex>,
    hot_codes: Option<FinishedFileSection>,
    hot_scores: Option<FinishedFileSection>,
    hp_paths: Vec<PathBuf>,
    hp_non_empty: Vec<bool>,
    keep_rank: Option<KeepRankMap>,
    staged_na: Option<ExternalNodeAttrsBuilder>,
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
            if self.hot_codes_w.is_none() {
                let mut w = ChecksumFileWriter::create(self.guard.path().join("node.hot_codes"), self.algo)?;
                let unset = UNSET_NODE_CODE.to_le_bytes();
                for _ in 0..seq_id {
                    w.write_bytes(&unset)?;
                }
                self.hot_codes_written = seq_id;
                self.hot_codes_w = Some(w);
            }
            let w = self.hot_codes_w.as_mut().unwrap();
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
            if self.hot_scores_w.is_none() {
                let mut w = ChecksumFileWriter::create(self.guard.path().join("node.hot_scores"), self.algo)?;
                let unset = UNSET_NODE_SCORE.to_le_bytes();
                for _ in 0..seq_id {
                    w.write_bytes(&unset)?;
                }
                self.hot_scores_written = seq_id;
                self.hot_scores_w = Some(w);
            }
            let w = self.hot_scores_w.as_mut().unwrap();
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
            let p = (h as usize) & (self.num_hp - 1);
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
    pub fn push_node_attr(&mut self, seq_id: u32, key: &str, value: &AttrValue) -> io::Result<()> {
        self.has_staged_na = true;
        self.staged_na.push(seq_id, key, value)
    }

    /// Deduplicate (unless `dense_mode`), compact if `dup_count > 0`, and radix-sort `keys.hashes` /
    /// `keys.nodes` + `KeyRadixIndex` in bounded RAM (`< 64 MiB` per bucket).
    #[allow(clippy::too_many_lines, clippy::similar_names)]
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
                        let klen = (next_ko - prev_ko) as usize;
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
                            let nl = (next_no - prev_no) as usize;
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
                if c_has_any_name {
                    name_blob = Some(c_name_blob.unwrap().finish()?);
                    name_off = Some(c_name_off.unwrap().finish()?);
                } else {
                    if let Some(w) = c_name_blob {
                        let f = w.finish()?;
                        let _ = fs::remove_file(&f.path);
                    }
                    if let Some(w) = c_name_off {
                        let f = w.finish()?;
                        let _ = fs::remove_file(&f.path);
                    }
                    name_blob = None;
                    name_off = None;
                }
                hot_codes = if c_has_any_hot_code {
                    Some(c_hot_codes.unwrap().finish()?)
                } else {
                    if let Some(w) = c_hot_codes {
                        let f = w.finish()?;
                        let _ = fs::remove_file(&f.path);
                    }
                    None
                };
                hot_scores = if c_has_any_hot_score {
                    Some(c_hot_scores.unwrap().finish()?)
                } else {
                    if let Some(w) = c_hot_scores {
                        let f = w.finish()?;
                        let _ = fs::remove_file(&f.path);
                    }
                    None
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
                    let h = u64::from_le_bytes(rec[0..8].try_into().unwrap());
                    let seq_id = u32::from_le_bytes(rec[8..12].try_into().unwrap());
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
                if want_radix && (global_idx as usize).is_multiple_of(KEY_RADIX_STRIDE) {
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
        let count = attrs.len().min(u16::MAX as usize) as u16;
        buf.extend_from_slice(&count.to_le_bytes());
        for (k, v) in attrs.iter().take(usize::from(count)) {
            let kb = k.as_bytes();
            let klen = kb.len().min(u16::MAX as usize) as u16;
            buf.extend_from_slice(&klen.to_le_bytes());
            buf.extend_from_slice(&kb[..usize::from(klen)]);
            match v {
                AttrValue::String(s) => {
                    buf.push(ValueTag::String as u8);
                    let sb = s.as_bytes();
                    buf.extend_from_slice(&(sb.len() as u32).to_le_bytes());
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

#[allow(clippy::type_complexity)]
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
    let line_no = u64::from_le_bytes(hdr[0..8].try_into().unwrap());
    let src_id = u32::from_le_bytes(hdr[8..12].try_into().unwrap());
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
    #[allow(clippy::too_many_lines)]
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
                        let q = (fnv1a_64(dst_key.as_bytes()) as usize) & mask;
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
                        let fb_p = (fnv1a_64(edge.src_raw.as_bytes()) as usize) & mask;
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
                        let q = (fnv1a_64(dst_key.as_bytes()) as usize) & mask;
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
                        let fb_q = (fnv1a_64(edge.dst_raw.as_bytes()) as usize) & mask;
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
#[allow(clippy::too_many_lines)]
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
            let p = (fnv1a_64(src_key.as_bytes()) as usize) & mask;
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
#[allow(clippy::too_many_lines)]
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
            for id in 0..node_count as u32 {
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
                let u = u32::from_le_bytes(pair_b[0..4].try_into().unwrap());
                let v = u32::from_le_bytes(pair_b[4..8].try_into().unwrap());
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
        let p = (fnv1a_64(src_key.as_bytes()) as usize) & mask;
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
#[allow(clippy::too_many_lines)]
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
            let p = (fnv1a_64(src_key.as_bytes()) as usize) & mask;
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
#[allow(clippy::too_many_lines)]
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
            for id in 0..node_count as u32 {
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
                let u = u32::from_le_bytes(pair_b[0..4].try_into().unwrap());
                let v = u32::from_le_bytes(pair_b[4..8].try_into().unwrap());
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
        let p = (fnv1a_64(src_key.as_bytes()) as usize) & mask;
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

#[allow(clippy::type_complexity)]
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest::{import_csv, import_jsonl};
    use crate::pack::{inspect_snapshot, open_snapshot_verified};
    use crate::query::PairQuery;
    use crate::schema::Direction;
    use crate::search::Searcher;

    #[test]
    fn chunked_string_dict_spills_deduplicates_and_remaps_across_runs() {
        let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("spill dir");
        // Tiny 1 KiB chunk limit forces many disk spill runs!
        let mut dict = ChunkedStringDictBuilder::new(dir.path().to_path_buf(), "test", 1024);
        let mut refs = Vec::new();
        let mut expected = Vec::new();
        for i in 0..300 {
            let s = format!("repeated_string_value_{:02}", i % 40);
            refs.push(dict.intern(&s).expect("intern"));
            expected.push(s);
        }
        let fin = dict
            .finish(dir.path().join("blob.bin"), dir.path().join("off.bin"), ChecksumAlgo::Crc32c)
            .expect("finish dict");
        assert!(fin.spill_runs >= 2, "expected multiple spill runs, got {}", fin.spill_runs);
        assert_eq!(fin.unique_count, 40);

        let blob = fs::read(&fin.blob_path).expect("read blob");
        let off_raw = fs::read(&fin.off_path).expect("read off");
        let off: Vec<u64> = off_raw.as_chunks::<8>().0.iter().map(|&c| u64::from_le_bytes(c)).collect();
        assert_eq!(off.len(), 41);

        for (r, exp) in refs.into_iter().zip(expected) {
            let gid = fin.resolve(r) as usize;
            let got = std::str::from_utf8(&blob[off[gid] as usize..off[gid + 1] as usize]).unwrap();
            assert_eq!(got, exp);
        }
    }

    #[test]
    #[allow(clippy::too_many_lines, clippy::format_push_string)]
    fn external_csv_and_jsonl_builders_match_in_memory_snapshots_under_forced_spilling() {
        let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");
        let nodes_csv = dir.path().join("nodes.csv");
        let edges_csv = dir.path().join("edges.csv");
        let nodes_jsonl = dir.path().join("nodes.jsonl");
        let edges_jsonl = dir.path().join("edges.jsonl");

        let mut nc = String::from("key,label,name,jurisdiction_code,risk_score,country\n");
        let mut nj = String::new();
        for i in 0..200u32 {
            let lbl = if i % 3 == 0 { "Company" } else { "Person" };
            let code = (i % 5) + 1;
            let score = (f64::from(i % 10) + 1.0) / 10.0;
            let country = if i % 2 == 0 { "US" } else { "DE" };
            nc.push_str(&format!("k{i},{lbl},Name {i},{code},{score:.2},{country}\n"));
            nj.push_str(&format!(
                "{{\"key\":\"k{i}\",\"label\":\"{lbl}\",\"name\":\"Name {i}\",\"jurisdiction_code\":{code},\"risk_score\":{score:.2},\"country\":\"{country}\"}}\n"
            ));
        }
        fs::write(&nodes_csv, nc).unwrap();
        fs::write(&nodes_jsonl, nj).unwrap();

        let mut ec = String::from("src,dst,type,weight,timestamp,amount,note\n");
        let mut ej = String::new();
        for i in 0..199u32 {
            let et = if i % 2 == 0 { "WIRE" } else { "OWNS" };
            let w = 1.0 + f64::from(i % 4) * 0.5;
            let ts = 1_700_000_000i64 + i64::from(i) * 100;
            let amt = 100.0 + f64::from(i) * 10.0;
            let note = format!("memo_{}", i % 15);
            ec.push_str(&format!("k{i},k{},{et},{w:.2},{ts},{amt:.2},{note}\n", i + 1));
            ej.push_str(&format!(
                "{{\"src\":\"k{i}\",\"dst\":\"k{}\",\"type\":\"{et}\",\"weight\":{w:.2},\"timestamp\":{ts},\"amount\":{amt:.2},\"note\":\"{note}\"}}\n",
                i + 1
            ));
            // Add cross edges so nodes have higher degree and multi-partition runs.
            let target = (i * 37 + 13) % 200;
            if target != i {
                ec.push_str(&format!("k{i},k{target},WIRE,2.50,{ts},{amt:.2},cross_{}\n", i % 10));
                ej.push_str(&format!(
                    "{{\"src\":\"k{i}\",\"dst\":\"k{target}\",\"type\":\"WIRE\",\"weight\":2.50,\"timestamp\":{ts},\"amount\":{amt:.2},\"note\":\"cross_{}\"}}\n",
                    i % 10
                ));
            }
        }
        // Include a self-loop to verify it is stripped identically.
        ec.push_str("k0,k0,WIRE,1.0,1700000000,10.0,self\n");
        ej.push_str("{\"src\":\"k0\",\"dst\":\"k0\",\"type\":\"WIRE\",\"weight\":1.0,\"timestamp\":1700000000,\"amount\":10.0,\"note\":\"self\"}\n");
        fs::write(&edges_csv, ec).unwrap();
        fs::write(&edges_jsonl, ej).unwrap();

        let cfg = CsvImportConfig { dataset: "ext-test".into(), ..CsvImportConfig::default() };
        let mem_snap = import_csv(&nodes_csv, &edges_csv, None, &cfg).expect("in-memory csv");

        // Force tiny 64 KiB budget + 8 partitions so multiple arc & dict runs spill to disk!
        let ext_cfg = ExternalBuildConfig::default()
            .with_spill_dir(dir.path())
            .with_memory_budget_bytes(64 * 1024)
            .with_partitions(8);
        let out_csv = dir.path().join("ext_csv.rgraph");
        let stats_csv =
            external_import_csv(&nodes_csv, &edges_csv, &out_csv, None, &cfg, &ext_cfg).expect("external csv");
        assert!(stats_csv.arc_spill_runs >= 8, "expected multi-partition spill runs, got {}", stats_csv.arc_spill_runs);
        assert_eq!(stats_csv.node_count, mem_snap.provenance.node_count);
        assert_eq!(stats_csv.edge_count, mem_snap.provenance.edge_count);

        let info = inspect_snapshot(&out_csv, true).expect("inspect ext csv");
        assert_eq!(info.format_version, 1);
        assert!(info.sorted_csr);
        assert!(info.header_checksum.is_some());
        assert!(info.has_label_index);

        let ext_snap = open_snapshot_verified(&out_csv, true).expect("open ext csv");
        assert_eq!(ext_snap.owned_bytes(), 0);
        assert_eq!(ext_snap.graph.node_count(), mem_snap.graph.node_count());
        assert_eq!(ext_snap.graph.arc_count(), mem_snap.graph.arc_count());

        // Exact node-by-node, arc-by-arc, hot-column, and attribute parity!
        for u in 0..mem_snap.graph.node_count() as NodeId {
            assert_eq!(ext_snap.key_of(u), mem_snap.key_of(u));
            assert_eq!(ext_snap.name_of(u), mem_snap.name_of(u));
            assert_eq!(ext_snap.graph.label(u), mem_snap.graph.label(u));
            assert_eq!(ext_snap.graph.degree(u), mem_snap.graph.degree(u));
            assert_eq!(ext_snap.graph.node_hot_code(u), mem_snap.graph.node_hot_code(u));
            assert_eq!(ext_snap.graph.node_hot_score(u), mem_snap.graph.node_hot_score(u));
            assert_eq!(ext_snap.node_attrs.get(u, "country"), mem_snap.node_attrs.get(u, "country"));
            let r_mem = mem_snap.graph.arcs(u);
            let r_ext = ext_snap.graph.arcs(u);
            assert_eq!(r_mem.len(), r_ext.len());
            for (am, ae) in r_mem.zip(r_ext) {
                assert_eq!(ext_snap.graph.arc_target(ae), mem_snap.graph.arc_target(am));
                assert_eq!(ext_snap.graph.arc_type(ae), mem_snap.graph.arc_type(am));
                assert_eq!(ext_snap.graph.arc_forward(ae), mem_snap.graph.arc_forward(am));
                assert_eq!(ext_snap.graph.arc_timestamp(ae), mem_snap.graph.arc_timestamp(am));
                assert_eq!(ext_snap.graph.arc_amount(ae), mem_snap.graph.arc_amount(am));
            }
        }
        assert_eq!(
            ext_snap.edge_attrs.get(0, 1, ext_snap.schema.edge_type_by_name("WIRE").unwrap(), "note"),
            mem_snap.edge_attrs.get(0, 1, mem_snap.schema.edge_type_by_name("WIRE").unwrap(), "note"),
        );

        // Shortest-path query parity.
        let mut sc1 = Searcher::new(mem_snap.graph.node_count());
        let mut sc2 = Searcher::new(ext_snap.graph.node_count());
        let v1 = mem_snap.graph.view(mem_snap.schema.all_edge_types_mask(), 1000, Direction::Outgoing);
        let v2 = ext_snap.graph.view(ext_snap.schema.all_edge_types_mask(), 1000, Direction::Outgoing);
        let (p1, _) = PairQuery::new(0, 199).max_hops(12).cost_cap(500.0).run(&mut sc1, v1);
        let (p2, _) = PairQuery::new(0, 199).max_hops(12).cost_cap(500.0).run(&mut sc2, v2);
        assert_eq!(p1.unwrap().nodes, p2.unwrap().nodes);

        // JSONL external import parity too.
        let mem_jsonl = import_jsonl(&nodes_jsonl, &edges_jsonl, None, &cfg).expect("in-memory jsonl");
        let out_jsonl = dir.path().join("ext_jsonl.rgraph");
        let stats_jsonl = external_import_jsonl(&nodes_jsonl, &edges_jsonl, &out_jsonl, None, &cfg, &ext_cfg)
            .expect("external jsonl");
        assert_eq!(stats_jsonl.node_count, mem_jsonl.provenance.node_count);
        assert_eq!(stats_jsonl.edge_count, mem_jsonl.provenance.edge_count);
        let ext_jsonl = open_snapshot_verified(&out_jsonl, true).expect("open ext jsonl");
        assert_eq!(ext_jsonl.graph.arc_count(), mem_jsonl.graph.arc_count());
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn multipass_bounded_fanin_merge_handles_over_64_runs_parallel_edges_and_empty_graph() {
        let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");

        // 1. Force > 80 dict runs (> MAX_MERGE_FANIN = 64) to exercise multi-pass dict merge!
        let mut dict = ChunkedStringDictBuilder::new(dir.path().to_path_buf(), "mp", 1024);
        let mut refs = Vec::new();
        let mut expected = Vec::new();
        for i in 0..2_500usize {
            let s = format!("multipass_long_payload_value_{:04}_padding_0123456789abcdef", i % 120);
            refs.push(dict.intern(&s).expect("intern"));
            expected.push(s);
        }
        let fin = dict
            .finish(dir.path().join("mp_blob.bin"), dir.path().join("mp_off.bin"), ChecksumAlgo::Crc32c)
            .expect("finish multipass dict");
        assert!(fin.spill_runs > MAX_MERGE_FANIN, "expected > {} dict runs, got {}", MAX_MERGE_FANIN, fin.spill_runs);
        assert_eq!(fin.unique_count, 120);
        let blob = fs::read(&fin.blob_path).unwrap();
        let off_raw = fs::read(&fin.off_path).unwrap();
        let off: Vec<u64> = off_raw.as_chunks::<8>().0.iter().map(|&c| u64::from_le_bytes(c)).collect();
        for (r, exp) in refs.into_iter().zip(expected) {
            let gid = fin.resolve(r) as usize;
            assert_eq!(std::str::from_utf8(&blob[off[gid] as usize..off[gid + 1] as usize]).unwrap(), exp);
        }

        // 2. Force > 64 CSR arc runs in a SINGLE partition + > 64 attr runs + parallel edges + duplicate attr overwrite!
        let mut schema = Schema::new(0.0);
        let lbl = schema.add_label("Acc", false).unwrap();
        let wire = schema.add_edge_type("WIRE", 1.0, true).unwrap();
        let mut arena = NodeArena::new();
        for i in 0..50u32 {
            arena.insert(lbl, &format!("n{i}"), "").unwrap();
        }
        let cfg = ExternalBuildConfig::default()
            .with_spill_dir(dir.path())
            .with_memory_budget_bytes(MIN_MEMORY_BUDGET_BYTES)
            .with_partitions(1);
        let mut builder = ExternalCsrBuilder::new(arena.len(), cfg).expect("builder");

        // Push 40,000 directed edges (= 80,000 arcs) -> with 32 KiB arc budget (~800 arcs/run) -> ~100 runs in partition 0!
        for i in 0..40_000u32 {
            let u = i % 50;
            let v = (i * 7 + 1) % 50;
            if u != v {
                builder
                    .push_edge(
                        u,
                        v,
                        wire,
                        Some(1.0 + f32::from((i % 5) as u8)),
                        Some(1_000 + i64::from(i)),
                        Some(f64::from(i)),
                    )
                    .unwrap();
            }
        }
        // Push parallel edge (0 -> 1) twice with different timestamps + duplicate attr rows (last-write-wins!).
        builder.push_edge(0, 1, wire, Some(2.0), Some(9_000_001), Some(111.0)).unwrap();
        builder.push_edge(0, 1, wire, Some(3.0), Some(9_000_002), Some(222.0)).unwrap();
        for r in 0..20_000u32 {
            let nid = r % 50;
            builder
                .push_node_attr(nid, "tag", &AttrValue::String(format!("v_{r}_long_value_padding_0123456789")))
                .unwrap();
            if r < 15_000 {
                builder
                    .push_edge_attr(
                        0,
                        1,
                        wire,
                        "memo",
                        &AttrValue::String(format!("e_{r}_long_value_padding_0123456789")),
                    )
                    .unwrap();
            }
        }
        builder.push_node_attr(0, "tag", &AttrValue::String("final_node_val".into())).unwrap();
        builder.push_edge_attr(0, 1, wire, "memo", &AttrValue::String("final_edge_val".into())).unwrap();

        let out_mp = dir.path().join("multipass.rgraph");
        let stats = builder.finish_to_file(&out_mp, &schema, arena, "mp-test".into()).expect("finish multipass");
        assert!(
            stats.arc_spill_runs > MAX_MERGE_FANIN,
            "expected > {} arc spill runs in 1 partition, got {}",
            MAX_MERGE_FANIN,
            stats.arc_spill_runs
        );
        assert!(
            stats.dict_spill_runs > MAX_MERGE_FANIN,
            "expected > {} dict spill runs, got {}",
            MAX_MERGE_FANIN,
            stats.dict_spill_runs
        );

        let snap = open_snapshot_verified(&out_mp, true).expect("open verified multipass");
        assert_eq!(snap.node_attrs.get(0, "tag"), Some(AttrValue::String("final_node_val".into())));
        assert_eq!(snap.edge_attrs.get(0, 1, wire, "memo"), Some(AttrValue::String("final_edge_val".into())));
        // Both parallel edges (0 -> 1) with timestamps 9_000_001 and 9_000_002 must exist.
        let mut saw_ts1 = false;
        let mut saw_ts2 = false;
        for arc in snap.graph.arcs(0) {
            if snap.graph.arc_target(arc) == 1 && snap.graph.arc_forward(arc) {
                match snap.graph.arc_timestamp(arc) {
                    Some(9_000_001) => saw_ts1 = true,
                    Some(9_000_002) => saw_ts2 = true,
                    _ => {}
                }
            }
        }
        assert!(saw_ts1 && saw_ts2, "parallel edges lost during multi-pass merge");

        // 3. Empty 0-node / 0-edge snapshot builds and verifies cleanly.
        let empty_arena = NodeArena::new();
        let empty_cfg = ExternalBuildConfig::default().with_spill_dir(dir.path());
        let empty_builder = ExternalCsrBuilder::new(0, empty_cfg).expect("empty builder");
        let out_empty = dir.path().join("empty.rgraph");
        let empty_stats = empty_builder.finish_to_file(&out_empty, &schema, empty_arena, "empty".into()).unwrap();
        assert_eq!(empty_stats.node_count, 0);
        assert_eq!(empty_stats.edge_count, 0);
        let empty_snap = open_snapshot_verified(&out_empty, true).expect("open empty");
        assert_eq!(empty_snap.graph.node_count(), 0);
        assert_eq!(empty_snap.graph.arc_count(), 0);
    }

    #[test]
    fn external_build_emits_empty_penalty_graph_stats_and_key_radix() {
        use crate::pack::{OpenOptions, VerifyMode, inspect_snapshot, open_snapshot_with_options};

        let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");
        let mut schema = Schema::new(0.0);
        let l = schema.add_label("Account", false).unwrap();
        let e = schema.add_edge_type("WIRE", 1.0, true).unwrap();

        let n = 1200usize;
        let mut arena = NodeArena::new();
        for i in 0..n {
            arena.insert(l, &format!("ext-key-{i:05}"), &format!("Node {i}")).unwrap();
        }
        let cfg = ExternalBuildConfig::default().with_spill_dir(dir.path());
        let mut builder = ExternalCsrBuilder::new(n, cfg).expect("builder");
        builder.push_edge(0, 1, e, Some(0.42), None, None).unwrap();
        builder.push_edge(1, 2, e, Some(1.75), None, None).unwrap();

        let out = dir.path().join("ext_m1a.rgraph");
        builder.finish_to_file(&out, &schema, arena, "ext-m1a".into()).expect("finish");

        let info = inspect_snapshot(&out, true).expect("inspect verified");
        let pen = info.sections.iter().find(|s| s.kind == SectionKind::NodePenalty).unwrap();
        assert_eq!(pen.elem_len, 0, "alpha == 0.0 must emit empty NodePenalty");
        assert!(info.sections.iter().any(|s| s.kind == SectionKind::KeyRadixIndex && s.elem_len > 0));
        assert!(info.sections.iter().any(|s| s.kind == SectionKind::GraphStats && s.elem_len == 16));

        let ho = open_snapshot_with_options(&out, OpenOptions { verify: VerifyMode::HeaderOnly }).expect("HeaderOnly");
        assert!(ho.has_key_radix());
        assert_eq!(ho.resolve(None, "ext-key-00512"), Some(512));
        assert!((ho.graph.min_explicit_weight() - f64::from(0.42f32)).abs() < 1e-12);
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn external_node_builder_dedup_label_key_fallback_dangling_and_edges_only_parity() {
        use crate::ingest::{import_edges_only_csv, import_edges_only_jsonl};

        let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");
        let nodes_csv = dir.path().join("nodes.csv");
        let edges_csv = dir.path().join("edges.csv");

        // Includes:
        // - Duplicate (Company, k1) with different name/hot_code/risk_score/country (first must win!)
        // - Same key `k1` under DIFFERENT label `Person` (must NOT be deduped!)
        // - Literal key containing colon `Company:literal` under `Person` (tests Label:key -> bare fallback!)
        // - Dangling src & dst edges
        fs::write(
            &nodes_csv,
            "key,label,name,jurisdiction_code,risk_score,country\n\
             k1,Company,CorpOne,11,0.25,US\n\
             k1,Company,DupShouldIgnore,99,0.99,ZZ\n\
             k1,Person,PersonOne,22,0.50,DE\n\
             k2,Person,PersonTwo,33,0.75,UK\n\
             Company:literal,Person,LiteralKeyNode,44,0.10,FR\n\
             k3,Company,CorpThree,55,0.40,JP\n",
        )
        .unwrap();
        fs::write(
            &edges_csv,
            "src,dst,type,weight,timestamp,amount,note\n\
             Company:k1,Person:k1,OWNS,1.5,1000,50.0,typed_both\n\
             k1,k2,WIRE,2.0,2000,75.0,bare_resolves_first\n\
             Company:literal,k3,WIRE,0.5,3000,10.0,fallback_bare_src\n\
             k3,Company:literal,WIRE,0.8,4000,20.0,fallback_bare_dst\n\
             ghost_src,k2,WIRE,1.0,5000,1.0,dangling_src\n\
             k2,ghost_dst,WIRE,1.0,6000,2.0,dangling_dst\n",
        )
        .unwrap();

        let ext_cfg = ExternalBuildConfig::default()
            .with_spill_dir(dir.path())
            .with_memory_budget_bytes(MIN_MEMORY_BUDGET_BYTES)
            .with_partitions(4)
            .with_threads(2);

        // 1. dedup_nodes = false must reject duplicate (Company, k1).
        let out_err = dir.path().join("err_dup.rgraph");
        let cfg_strict = CsvImportConfig::default();
        assert!(external_import_csv(&nodes_csv, &edges_csv, &out_err, None, &cfg_strict, &ext_cfg).is_err());

        // 2. dedup_nodes = true, skip_dangling = false must reject dangling edge.
        let cfg_dedup_only = CsvImportConfig { dedup_nodes: true, ..CsvImportConfig::default() };
        assert!(external_import_csv(&nodes_csv, &edges_csv, &out_err, None, &cfg_dedup_only, &ext_cfg).is_err());

        // 3. dedup_nodes = true, skip_dangling = true must match in-memory import bit-for-bit!
        let cfg_both = CsvImportConfig {
            dataset: "dedup-parity".into(),
            dedup_nodes: true,
            skip_dangling: true,
            ..CsvImportConfig::default()
        };
        let mem_snap = import_csv(&nodes_csv, &edges_csv, None, &cfg_both).expect("in-memory csv");
        let out_ok = dir.path().join("dedup_ok.rgraph");
        let stats = external_import_csv(&nodes_csv, &edges_csv, &out_ok, None, &cfg_both, &ext_cfg)
            .expect("external csv dedup");
        assert_eq!(stats.node_count, 5);
        assert_eq!(stats.edge_count, 4);

        let ext_snap = open_snapshot_verified(&out_ok, true).expect("open verified");
        assert_eq!(ext_snap.graph.node_count(), mem_snap.graph.node_count());
        assert_eq!(ext_snap.graph.arc_count(), mem_snap.graph.arc_count());
        assert!(ext_snap.has_label_index());

        for u in 0..mem_snap.graph.node_count() as NodeId {
            assert_eq!(ext_snap.key_of(u), mem_snap.key_of(u), "key mismatch node {u}");
            assert_eq!(ext_snap.name_of(u), mem_snap.name_of(u), "name mismatch node {u}");
            assert_eq!(ext_snap.graph.label(u), mem_snap.graph.label(u), "label mismatch node {u}");
            assert_eq!(ext_snap.graph.node_hot_code(u), mem_snap.graph.node_hot_code(u));
            assert_eq!(ext_snap.graph.node_hot_score(u), mem_snap.graph.node_hot_score(u));
            assert_eq!(ext_snap.node_attrs.get(u, "country"), mem_snap.node_attrs.get(u, "country"));
            let rm: Vec<_> = mem_snap
                .graph
                .arcs(u)
                .map(|a| (mem_snap.graph.arc_target(a), mem_snap.graph.arc_type(a), mem_snap.graph.arc_forward(a)))
                .collect();
            let re: Vec<_> = ext_snap
                .graph
                .arcs(u)
                .map(|a| (ext_snap.graph.arc_target(a), ext_snap.graph.arc_type(a), ext_snap.graph.arc_forward(a)))
                .collect();
            assert_eq!(re, rm, "arcs mismatch node {u}");
        }
        // Verify first-wins on duplicate node 0 (`CorpOne`, code=11, country=US, NOT DupShouldIgnore).
        assert_eq!(ext_snap.name_of(0), "CorpOne");
        assert_eq!(ext_snap.graph.node_hot_code(0), 11);
        assert_eq!(ext_snap.node_attrs.get(0, "country"), Some(AttrValue::String("US".into())));

        // 4. Edges-only --external CSV & JSONL parity vs in-memory!
        let eo_csv = dir.path().join("eo_edges.csv");
        let eo_jsonl = dir.path().join("eo_edges.jsonl");
        fs::write(
            &eo_csv,
            "src,dst,type,weight,note\n\
             Account:a1,Account:a2,WIRE,1.2,e1\n\
             a2,a3,OWNS,2.5,e2\n\
             a3,a1,WIRE,0.7,e3\n",
        )
        .unwrap();
        fs::write(
            &eo_jsonl,
            "{\"src\":\"Account:a1\",\"dst\":\"Account:a2\",\"type\":\"WIRE\",\"weight\":1.2,\"note\":\"e1\"}\n\
             {\"src\":\"a2\",\"dst\":\"a3\",\"type\":\"OWNS\",\"weight\":2.5,\"note\":\"e2\"}\n\
             {\"src\":\"a3\",\"dst\":\"a1\",\"type\":\"WIRE\",\"weight\":0.7,\"note\":\"e3\"}\n",
        )
        .unwrap();
        let mut preset_schema = Schema::new(0.2);
        preset_schema.add_label("Account", false).unwrap();
        preset_schema.add_label("Node", false).unwrap();
        preset_schema.add_edge_type("WIRE", 1.0, true).unwrap();
        preset_schema.add_edge_type("OWNS", 1.0, true).unwrap();

        let eo_cfg = CsvImportConfig { dataset: "eo".into(), ..CsvImportConfig::default() };
        let mem_eo_csv = import_edges_only_csv(&eo_csv, Some(preset_schema.clone()), &eo_cfg).unwrap();
        let out_eo_csv = dir.path().join("eo_csv.rgraph");
        let st_eo_csv =
            external_import_edges_only_csv(&eo_csv, &out_eo_csv, Some(preset_schema.clone()), &eo_cfg, &ext_cfg)
                .unwrap();
        assert_eq!(st_eo_csv.node_count, mem_eo_csv.provenance.node_count);
        assert_eq!(st_eo_csv.edge_count, mem_eo_csv.provenance.edge_count);
        let ext_eo_csv = open_snapshot_verified(&out_eo_csv, true).unwrap();
        assert_eq!(ext_eo_csv.graph.node_count(), 3);
        for u in 0..3u32 {
            assert_eq!(ext_eo_csv.key_of(u), mem_eo_csv.key_of(u));
            assert_eq!(ext_eo_csv.graph.label(u), mem_eo_csv.graph.label(u));
        }

        let mem_eo_jl = import_edges_only_jsonl(&eo_jsonl, Some(preset_schema.clone()), &eo_cfg).unwrap();
        let out_eo_jl = dir.path().join("eo_jl.rgraph");
        let st_eo_jl =
            external_import_edges_only_jsonl(&eo_jsonl, &out_eo_jl, Some(preset_schema), &eo_cfg, &ext_cfg).unwrap();
        assert_eq!(st_eo_jl.node_count, mem_eo_jl.provenance.node_count);
        assert_eq!(st_eo_jl.edge_count, mem_eo_jl.provenance.edge_count);
        let ext_eo_jl = open_snapshot_verified(&out_eo_jl, true).unwrap();
        assert_eq!(ext_eo_jl.graph.arc_count(), mem_eo_jl.graph.arc_count());
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn external_csr_adaptive_promotion_parallel_merge_compressed_and_over_256_parts() {
        let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");
        let mut schema = Schema::new(0.25);
        let lbl = schema.add_label("Host", true).unwrap();
        let link = schema.add_edge_type("LINK", 1.0, true).unwrap();

        let n = 400usize;
        let mut arena_flat = NodeArena::new();
        let mut arena_comp = NodeArena::new();
        for i in 0..n {
            let k = format!("host_{i:04}");
            arena_flat.insert(lbl, &k, "").unwrap();
            arena_comp.insert(lbl, &k, "").unwrap();
        }

        // Tiny 64 KiB budget + 300 partitions (> old 256 cap!) + 4 threads!
        let flat_cfg = ExternalBuildConfig::default()
            .with_spill_dir(dir.path())
            .with_memory_budget_bytes(MIN_MEMORY_BUDGET_BYTES)
            .with_partitions(300)
            .with_threads(4)
            .with_compress_csr(false);
        let comp_cfg = flat_cfg
            .clone()
            .with_compress_csr(true)
            .with_pack_options(PackOptions { checksum: ChecksumAlgo::Fnv1a64, write_label_index: true });

        let mut b_flat = ExternalCsrBuilder::new(n, flat_cfg).unwrap();
        let mut b_comp = ExternalCsrBuilder::new(n, comp_cfg).unwrap();

        // Phase 1: push 10,000 UNWEIGHTED edges (20,000 arcs) -> forces multiple Base (9B/arc) flushes & parallel sort!
        for i in 0..10_000u32 {
            let u = i % (n as u32);
            let v = (i * 29 + 7) % (n as u32);
            if u != v {
                b_flat.push_edge(u, v, link, None, None, None).unwrap();
                b_comp.push_edge(u, v, link, None, None, None).unwrap();
            }
        }
        // Phase 2: promote mid-stream to weighted + timestamped + amounted edges!
        for i in 0..10_000u32 {
            let u = (i * 3) % (n as u32);
            let v = (i * 41 + 11) % (n as u32);
            if u != v {
                let w = Some(0.5 + f32::from((i % 5) as u8));
                let ts = Some(1_700_000_000i64 + i64::from(i));
                let amt = Some(10.0 + f64::from(i % 100));
                b_flat.push_edge(u, v, link, w, ts, amt).unwrap();
                b_comp.push_edge(u, v, link, w, ts, amt).unwrap();
            }
        }

        let out_flat = dir.path().join("par_flat.rgraph");
        let out_comp = dir.path().join("par_comp.rgraph");
        let st_flat = b_flat.finish_to_file(&out_flat, &schema, arena_flat, "par-flat".into()).unwrap();
        let st_comp = b_comp.finish_to_file(&out_comp, &schema, arena_comp, "par-comp".into()).unwrap();

        assert_eq!(st_flat.partitions, 300, "partition cap must allow > 256 partitions");
        assert_eq!(st_comp.partitions, 300);
        assert_eq!(st_flat.edge_count, st_comp.edge_count);

        let info_comp = inspect_snapshot(&out_comp, true).expect("inspect verified compressed");
        assert!(info_comp.compressed_csr);
        assert!(info_comp.sorted_csr);
        assert_eq!(info_comp.checksum_algo, ChecksumAlgo::Fnv1a64);

        let snap_flat = open_snapshot_verified(&out_flat, true).expect("open flat");
        let snap_comp = open_snapshot_verified(&out_comp, true).expect("open comp");
        assert_eq!(snap_flat.graph.arc_count(), snap_comp.graph.arc_count());
        assert!((snap_comp.graph.min_explicit_weight() - 0.5).abs() < 1e-6);

        // Verify exact query & arc-column parity between flat and directly-compressed external builds.
        for u in [0u32, 1, 17, 199, 399] {
            let mut flat_arcs = Vec::new();
            snap_flat.graph.for_each_arc(u, |v, code, a| {
                flat_arcs.push((
                    v,
                    code,
                    snap_flat.graph.arc_explicit_weight(a).map(f32::to_bits),
                    snap_flat.graph.arc_timestamp(a),
                    snap_flat.graph.arc_amount(a).map(f64::to_bits),
                ));
                true
            });
            let mut comp_arcs = Vec::new();
            snap_comp.graph.for_each_arc(u, |v, code, a| {
                comp_arcs.push((
                    v,
                    code,
                    snap_comp.graph.arc_explicit_weight(a).map(f32::to_bits),
                    snap_comp.graph.arc_timestamp(a),
                    snap_comp.graph.arc_amount(a).map(f64::to_bits),
                ));
                true
            });
            assert_eq!(comp_arcs, flat_arcs, "arc mismatch on node {u}");
        }

        let mut sc1 = Searcher::new(n);
        let mut sc2 = Searcher::new(n);
        let v1 = snap_flat.graph.view(snap_flat.schema.all_edge_types_mask(), 1000, Direction::Outgoing);
        let v2 = snap_comp.graph.view(snap_comp.schema.all_edge_types_mask(), 1000, Direction::Outgoing);
        let (p1, _) = PairQuery::new(0, 399).max_hops(10).cost_cap(500.0).run(&mut sc1, v1);
        let (p2, _) = PairQuery::new(0, 399).max_hops(10).cost_cap(500.0).run(&mut sc2, v2);
        assert_eq!(p1.unwrap().nodes, p2.unwrap().nodes);
    }

    #[test]
    fn external_dense_u32_no_header_bypasses_hash_join_and_validates_bounds() {
        let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");
        let nodes_tsv = dir.path().join("vertices.tsv");
        let edges_tsv = dir.path().join("edges.tsv");
        fs::write(&nodes_tsv, "0\tcom.example\n1\torg.rust\n2\tnet.kernel\n3\tio.crates\n").unwrap();
        fs::write(&edges_tsv, "0\t1\n1\t2\n2\t3\n3\t0\n1\t1\n").unwrap();

        let cfg = CsvImportConfig {
            delimiter: b'\t',
            dataset: "cc-dense".into(),
            no_header: true,
            id_mode: IdMode::DenseU32,
            ..CsvImportConfig::default()
        };
        let ext_cfg = ExternalBuildConfig::default()
            .with_spill_dir(dir.path())
            .with_partitions(2)
            .with_threads(2)
            .with_compress_csr(true);

        let out = dir.path().join("dense.rgraph");
        let stats = external_import_csv(&nodes_tsv, &edges_tsv, &out, None, &cfg, &ext_cfg).expect("dense ext");
        assert_eq!(stats.node_count, 4);
        assert_eq!(stats.edge_count, 4); // self-loop 1->1 stripped

        let snap = open_snapshot_verified(&out, true).expect("open dense");
        assert_eq!(snap.key_of(0), "com.example");
        assert_eq!(snap.key_of(3), "io.crates");
        assert_eq!(snap.resolve(None, "org.rust"), Some(1));
        assert!(snap.graph.is_compressed_csr());

        // Edges-only dense-u32 mode also works cleanly.
        let out_eo = dir.path().join("dense_eo.rgraph");
        let st_eo = external_import_edges_only_csv(&edges_tsv, &out_eo, None, &cfg, &ext_cfg).expect("dense eo");
        assert_eq!(st_eo.node_count, 4);
        assert_eq!(st_eo.edge_count, 4);
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn external_csr_large_arcs_layout_omits_csr_off_emits_degree_and_u64_comp_off() {
        use crate::pack::{OpenOptions, VerifyMode, decompress_snapshot_file, open_snapshot_with_options};

        let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");
        let mut schema = Schema::new(0.15);
        let lbl = schema.add_label("Host", true).unwrap();
        let link = schema.add_edge_type("LINK", 1.0, true).unwrap();

        let n = 64usize;
        let mut arena = NodeArena::new();
        for i in 0..n {
            arena.insert(lbl, &format!("h{i}"), "").unwrap();
        }
        let cfg = ExternalBuildConfig::default()
            .with_spill_dir(dir.path())
            .with_memory_budget_bytes(MIN_MEMORY_BUDGET_BYTES)
            .with_partitions(8)
            .with_threads(2)
            .with_compress_csr(true);
        let mut builder = ExternalCsrBuilder::new(n, cfg).unwrap();
        builder.force_large_arcs_layout = true;
        for i in 0..n as u32 {
            builder.push_edge(i, (i + 1) % n as u32, link, None, None, None).unwrap();
            builder.push_edge(i, (i * 7 + 3) % n as u32, link, None, None, None).unwrap();
        }

        let out_comp = dir.path().join("large_layout.rgraph");
        let stats = builder.finish_to_file(&out_comp, &schema, arena, "large-layout".into()).unwrap();
        assert_eq!(stats.node_count, n as u32);
        assert!(stats.edge_count > 0);

        // Verify CsrOff is omitted, NodeDegree is populated, and CsrCompOff uses 8-byte u64 offsets!
        let info = inspect_snapshot(&out_comp, true).expect("inspect verified large layout");
        assert!(info.compressed_csr);
        assert!(info.sections.iter().all(|s| s.kind != SectionKind::CsrOff), "CsrOff must be omitted");
        let deg_sec = info.sections.iter().find(|s| s.kind == SectionKind::NodeDegree).unwrap();
        assert_eq!(deg_sec.elem_len, n as u64);
        let comp_off_sec = info.sections.iter().find(|s| s.kind == SectionKind::CsrCompOff).unwrap();
        assert_eq!(comp_off_sec.elem_size, 8);
        assert_eq!(comp_off_sec.elem_len, (n + 1) as u64);

        // Open and query in all 3 VerifyModes (HeaderOnly, Structural, Full).
        for mode in [VerifyMode::HeaderOnly, VerifyMode::Structural, VerifyMode::Full] {
            let snap = open_snapshot_with_options(&out_comp, OpenOptions { verify: mode }).expect("open large layout");
            assert!(snap.graph.is_compressed_csr());
            assert_eq!(snap.graph.node_count(), n);
            assert_eq!(snap.graph.arc_count(), (stats.edge_count * 2) as usize);
            let mut sc = Searcher::new(n);
            let v = snap.graph.view(snap.schema.all_edge_types_mask(), 1000, Direction::Outgoing);
            let (p, _) = PairQuery::new(0, 31).max_hops(16).cost_cap(100.0).run(&mut sc, v);
            assert!(p.is_some(), "expected path under mode {mode:?}");
        }

        // Decompress back to flat CSR and verify full parity.
        let out_flat = dir.path().join("large_layout_flat.rgraph");
        decompress_snapshot_file(&out_comp, &out_flat).expect("decompress large layout");
        let snap_flat = open_snapshot_verified(&out_flat, true).expect("open decompressed");
        assert!(!snap_flat.graph.is_compressed_csr());
        assert_eq!(snap_flat.graph.arc_count(), (stats.edge_count * 2) as usize);
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn external_node_builder_empty_key_dedup_duplicate_only_hot_cols_and_fallback_attr_order() {
        let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");
        let ext_cfg = ExternalBuildConfig::default()
            .with_spill_dir(dir.path())
            .with_memory_budget_bytes(MIN_MEMORY_BUDGET_BYTES)
            .with_partitions(4)
            .with_threads(2);

        // 1. Duplicate-only hot_code/hot_score must NOT emit spurious all-UNSET hot sections,
        //    AND labeled->bare fallback edge attr order must preserve input line_no last-write-wins!
        let nodes_csv = dir.path().join("nodes_edge_cases.csv");
        let edges_csv = dir.path().join("edges_edge_cases.csv");
        fs::write(
            &nodes_csv,
            "key,label,name,jurisdiction_code,risk_score\n\
             k1,Company,KeepMe,,\n\
             k1,Company,DropMe,99,0.95\n\
             Company:literal,Person,LitNode,,\n\
             target,Person,Target,,\n",
        )
        .unwrap();
        // Line 2 (`Company:literal`) falls back from Company->bare (`src_fb_sinks`),
        // Line 3 (`Person:Company:literal`) resolves directly in `src_sinks`.
        // Line 3 MUST win last-write-wins for `note`!
        fs::write(
            &edges_csv,
            "src,dst,type,note\n\
             Company:literal,target,WIRE,older_fallback_line2\n\
             Person:Company:literal,target,WIRE,newer_direct_line3\n",
        )
        .unwrap();

        let cfg = CsvImportConfig { dataset: "edge-cases".into(), dedup_nodes: true, ..CsvImportConfig::default() };
        let mem_snap = import_csv(&nodes_csv, &edges_csv, None, &cfg).expect("in-memory");
        let out = dir.path().join("edge_cases.rgraph");
        external_import_csv(&nodes_csv, &edges_csv, &out, None, &cfg, &ext_cfg).expect("external");

        let info = inspect_snapshot(&out, true).expect("inspect verified");
        assert!(info.sections.iter().all(|s| s.kind != SectionKind::NodeHotCodes), "spurious NodeHotCodes");
        assert!(info.sections.iter().all(|s| s.kind != SectionKind::NodeHotScores), "spurious NodeHotScores");

        let ext_snap = open_snapshot_verified(&out, true).expect("open verified");
        let lit_id =
            ext_snap.resolve(Some(ext_snap.schema.label_by_name("Person").unwrap()), "Company:literal").unwrap();
        let tgt_id = ext_snap.resolve(None, "target").unwrap();
        let wire = ext_snap.schema.edge_type_by_name("WIRE").unwrap();
        assert_eq!(
            ext_snap.edge_attrs.get(lit_id, tgt_id, wire, "note"),
            Some(AttrValue::String("newer_direct_line3".into()))
        );
        assert_eq!(
            ext_snap.edge_attrs.get(lit_id, tgt_id, wire, "note"),
            mem_snap.edge_attrs.get(lit_id, tgt_id, wire, "note")
        );

        // 2. Empty-key node pushed via public ExternalNodeBuilder API + duplicate + dedup_nodes=true
        //    must keep exact node_count == 2 and verify cleanly.
        let mut schema = Schema::new(0.0);
        let lbl = schema.add_label("Item", false).unwrap();
        let mut nb = ExternalNodeBuilder::new(&ext_cfg, false).unwrap();
        let id0 = nb.push_node(lbl, "dup", "First", None, None).unwrap();
        let _id1 = nb.push_node(lbl, "dup", "Second", None, None).unwrap();
        let _id2 = nb.push_node(lbl, "", "EmptyKey", None, None).unwrap();
        nb.push_node_attr(id0, "k", &AttrValue::Int(7)).unwrap();
        let finalized = nb.finalize(true, false).expect("finalize with empty key");
        assert_eq!(finalized.node_count, 2);

        // Conflicting node attrs pushed to BOTH ExternalNodeBuilder and ExternalCsrBuilder must error explicitly.
        let mut bad_csr = ExternalCsrBuilder::new(finalized.node_count as usize, ext_cfg.clone()).unwrap();
        bad_csr.push_node_attr(0, "extra", &AttrValue::Int(1)).unwrap();
        let err = bad_csr.finish_external_to_file(&dir.path().join("conflict.rgraph"), &schema, finalized, "c".into());
        assert!(err.is_err());

        // Without conflict, empty-key compacted snapshot writes and verifies cleanly.
        let mut nb2 = ExternalNodeBuilder::new(&ext_cfg, false).unwrap();
        nb2.push_node(lbl, "dup", "First", None, None).unwrap();
        nb2.push_node(lbl, "dup", "Second", None, None).unwrap();
        nb2.push_node(lbl, "", "EmptyKey", None, None).unwrap();
        let fin2 = nb2.finalize(true, false).unwrap();
        let csr2 = ExternalCsrBuilder::new(fin2.node_count as usize, ext_cfg).unwrap();
        let out_empty_key = dir.path().join("empty_key_dedup.rgraph");
        csr2.finish_external_to_file(&out_empty_key, &schema, fin2, "ek".into()).unwrap();
        let snap_ek = open_snapshot_verified(&out_empty_key, true).expect("open verified empty key");
        assert_eq!(snap_ek.graph.node_count(), 2);
        assert_eq!(snap_ek.key_of(0), "dup");
        assert_eq!(snap_ek.key_of(1), "");
        assert_eq!(snap_ek.name_of(1), "EmptyKey");
    }

    #[test]
    fn dense_u32_jsonl_full_and_edges_only_parity_in_memory_and_external() {
        use crate::ingest::import_edges_only_jsonl;

        let dir = SpillDirGuard::create(&std::env::temp_dir()).expect("temp");
        let nodes_jl = dir.path().join("dense_nodes.jsonl");
        let edges_jl = dir.path().join("dense_edges.jsonl");
        fs::write(
            &nodes_jl,
            "{\"id\":0,\"key\":\"h0\",\"label\":\"Host\"}\n\
             {\"id\":1,\"key\":\"h1\",\"label\":\"Host\"}\n\
             {\"id\":2,\"key\":\"h2\",\"label\":\"Host\"}\n",
        )
        .unwrap();
        fs::write(
            &edges_jl,
            "{\"src\":0,\"dst\":2,\"type\":\"LINK\",\"weight\":1.5}\n\
             {\"src\":2,\"dst\":1,\"type\":\"LINK\",\"weight\":2.0}\n\
             {\"src\":1,\"dst\":1,\"type\":\"LINK\",\"weight\":1.0}\n",
        )
        .unwrap();

        let cfg =
            CsvImportConfig { dataset: "dense-jl".into(), id_mode: IdMode::DenseU32, ..CsvImportConfig::default() };
        let ext_cfg = ExternalBuildConfig::default().with_spill_dir(dir.path()).with_compress_csr(true);

        let mem_full = import_jsonl(&nodes_jl, &edges_jl, None, &cfg).expect("in-mem dense jsonl");
        let out_full = dir.path().join("dense_jl_full.rgraph");
        let st_full =
            external_import_jsonl(&nodes_jl, &edges_jl, &out_full, None, &cfg, &ext_cfg).expect("ext dense jsonl");
        let ext_full = open_snapshot_verified(&out_full, true).unwrap();
        assert_eq!(mem_full.graph.node_count(), 3);
        assert_eq!(st_full.node_count, 3);
        assert_eq!(mem_full.graph.arc_count(), 4);
        assert_eq!(ext_full.graph.arc_count(), 4);
        assert_eq!(mem_full.key_of(2), "h2");
        assert_eq!(ext_full.key_of(2), "h2");

        // Edges-only dense-u32 JSONL with sparse IDs (0 -> 5) must synthesize 6 nodes 0..=5 in both modes!
        let eo_jl = dir.path().join("dense_eo.jsonl");
        fs::write(&eo_jl, "{\"src\":0,\"dst\":5,\"type\":\"LINK\"}\n{\"src\":5,\"dst\":2,\"type\":\"LINK\"}\n")
            .unwrap();
        let mem_eo = import_edges_only_jsonl(&eo_jl, None, &cfg).expect("in-mem dense eo jsonl");
        let out_eo = dir.path().join("dense_jl_eo.rgraph");
        let st_eo =
            external_import_edges_only_jsonl(&eo_jl, &out_eo, None, &cfg, &ext_cfg).expect("ext dense eo jsonl");
        let ext_eo = open_snapshot_verified(&out_eo, true).unwrap();
        assert_eq!(mem_eo.graph.node_count(), 6);
        assert_eq!(st_eo.node_count, 6);
        assert_eq!(ext_eo.graph.node_count(), 6);
        assert_eq!(mem_eo.graph.arc_count(), 4);
        assert_eq!(ext_eo.graph.arc_count(), 4);
        assert_eq!(mem_eo.key_of(5), "5");
        assert_eq!(ext_eo.key_of(5), "5");
    }
}
