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
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, BufWriter, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::attrs::{AttrValue, ValueTag, edge_pair_key, parse_attr_auto};
use crate::graph::{Graph, NodeId, arc_code};
use crate::hash::{FNV1A_64_OFFSET, crc32c_update, fnv1a_64, fnv1a_64_update};
use crate::hot_cols::{
    MISSING_AMOUNT, MISSING_TIMESTAMP, attr_to_amount, attr_to_node_code, attr_to_node_score, attr_to_timestamp,
    is_amount_col, is_node_code_col, is_node_score_col, is_timestamp_col,
};
use crate::ingest::{
    CsvImportConfig, JsonVal, NodeArena, coerce_attr_if_string, ensure_default_profile, find_col, is_string_col,
    parse_json_object, read_csv_record, resolve_or_add_edge_type, resolve_or_add_label,
};
use crate::label_index::LabelIndex;
use crate::pack::{
    ChecksumAlgo, PackOptions, SectionKind, StreamingSectionSource, StreamingSectionSpec, write_streaming_snapshot,
};
use crate::region::as_bytes;
use crate::schema::{EdgeTypeId, Schema};
use crate::snapshot::Provenance;

static SPILL_DIR_SEQ: AtomicU64 = AtomicU64::new(1);

const MIN_MEMORY_BUDGET_BYTES: usize = 64 * 1024;
const DEFAULT_MEMORY_BUDGET_BYTES: usize = 256 * 1024 * 1024;
const SPILL_ARC_RECORD_BYTES: usize = 29;
const IO_BUF_BYTES: usize = 256 * 1024;
/// Maximum simultaneous open input run files during any k-way external merge pass.
/// Keeps OS file descriptor usage strictly bounded even for 5B+ edge / 1000+ run builds.
const MAX_MERGE_FANIN: usize = 64;

/// Configuration for disk-spilling external snapshot construction.
#[derive(Debug, Clone)]
pub struct ExternalBuildConfig {
    /// Directory where temporary spill runs and intermediate section files are created.
    pub spill_dir: PathBuf,
    /// Soft RAM ceiling (in bytes) for in-memory edge staging, string-dict chunks, and sort runs.
    /// Clamped to at least 64 KiB.
    pub memory_budget_bytes: usize,
    /// Number of node-range partitions used for external merge-sort CSR construction.
    pub partitions: usize,
    /// Output binary format and checksum options (`RGRAPH01` + `CRC32C` by default).
    pub pack_options: PackOptions,
}

impl Default for ExternalBuildConfig {
    fn default() -> Self {
        Self {
            spill_dir: std::env::temp_dir(),
            memory_budget_bytes: DEFAULT_MEMORY_BUDGET_BYTES,
            partitions: 16,
            pack_options: PackOptions::default(),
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
    fn effective_budget(&self) -> usize {
        self.memory_budget_bytes.max(MIN_MEMORY_BUDGET_BYTES)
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
    fn finish(mut self, algo: ChecksumAlgo) -> io::Result<FinishedNodeAttrs> {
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
                let raw = RawNodeAttrRow {
                    node: u32::from_le_bytes(rec[0..4].try_into().unwrap()),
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
            for raw in self.buf.drain(..) {
                chunk.push(resolve_node_attr_row(&dict, raw));
            }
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
struct SpillArc {
    src: NodeId,
    dst: NodeId,
    code: u8,
    weight: f32,
    ts: i64,
    amount: f64,
}

impl SpillArc {
    fn write_to<W: Write>(&self, w: &mut W) -> io::Result<()> {
        let mut buf = [0u8; SPILL_ARC_RECORD_BYTES];
        buf[0..4].copy_from_slice(&self.src.to_le_bytes());
        buf[4..8].copy_from_slice(&self.dst.to_le_bytes());
        buf[8] = self.code;
        buf[9..13].copy_from_slice(&self.weight.to_le_bytes());
        buf[13..21].copy_from_slice(&self.ts.to_le_bytes());
        buf[21..29].copy_from_slice(&self.amount.to_le_bytes());
        w.write_all(&buf)
    }

    fn read_from<R: Read>(r: &mut R) -> io::Result<Option<Self>> {
        let mut buf = [0u8; SPILL_ARC_RECORD_BYTES];
        let mut got = 0usize;
        while got < buf.len() {
            let n = r.read(&mut buf[got..])?;
            if n == 0 {
                if got == 0 {
                    return Ok(None);
                }
                return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated CSR spill run"));
            }
            got += n;
        }
        Ok(Some(Self {
            src: u32::from_le_bytes(buf[0..4].try_into().unwrap()),
            dst: u32::from_le_bytes(buf[4..8].try_into().unwrap()),
            code: buf[8],
            weight: f32::from_le_bytes(buf[9..13].try_into().unwrap()),
            ts: i64::from_le_bytes(buf[13..21].try_into().unwrap()),
            amount: f64::from_le_bytes(buf[21..29].try_into().unwrap()),
        }))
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
/// [`ExternalBuildConfig::memory_budget_bytes`] while emitting sorted-CSR snapshots.
pub struct ExternalCsrBuilder {
    guard: SpillDirGuard,
    staged_na_guard: Option<SpillDirGuard>,
    cfg: ExternalBuildConfig,
    node_count: usize,
    num_parts: usize,
    nodes_per_part: usize,
    max_buf_arcs: usize,
    arc_buf: Vec<SpillArc>,
    part_runs: Vec<Vec<PathBuf>>,
    total_arcs: u64,
    spill_runs: usize,
    has_weights: bool,
    has_timestamps: bool,
    has_amounts: bool,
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
        let num_parts = if node_count == 0 { 1 } else { cfg.partitions.max(1).min(node_count).min(256) };
        let nodes_per_part = if node_count == 0 { 1 } else { node_count.div_ceil(num_parts).max(1) };
        let arc_budget = (budget / 2).max(16 * 1024);
        let max_buf_arcs = (arc_budget / std::mem::size_of::<SpillArc>()).max(128);
        let work_dir = guard.path().to_path_buf();
        Ok(Self {
            guard,
            staged_na_guard: None,
            cfg,
            node_count,
            num_parts,
            nodes_per_part,
            max_buf_arcs,
            arc_buf: Vec::with_capacity(max_buf_arcs.min(65_536)),
            part_runs: (0..num_parts).map(|_| Vec::new()).collect(),
            total_arcs: 0,
            spill_runs: 0,
            has_weights: false,
            has_timestamps: false,
            has_amounts: false,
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
        let w = match weight {
            Some(val) => {
                if !val.is_finite() || val <= 0.0 {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("explicit edge weight must be finite and > 0.0, got {val}"),
                    ));
                }
                self.has_weights = true;
                val
            }
            None => f32::NAN,
        };
        let ts = match timestamp {
            Some(t) if t != MISSING_TIMESTAMP => {
                self.has_timestamps = true;
                t
            }
            _ => MISSING_TIMESTAMP,
        };
        let amt = match amount {
            Some(a) if a.is_finite() => {
                self.has_amounts = true;
                a
            }
            _ => MISSING_AMOUNT,
        };

        self.arc_buf.push(SpillArc { src: u, dst: v, code: arc_code(edge_type, true), weight: w, ts, amount: amt });
        self.arc_buf.push(SpillArc { src: v, dst: u, code: arc_code(edge_type, false), weight: w, ts, amount: amt });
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
        self.edge_attrs.push(src, dst, edge_type, key, value)
    }

    /// Sort the in-memory arc staging buffer by `(src, code, dst)` and spill range-partitioned runs.
    fn flush_arc_runs(&mut self) -> io::Result<()> {
        if self.arc_buf.is_empty() {
            return Ok(());
        }
        self.arc_buf.sort_unstable_by_key(|a| (a.src, a.code, a.dst));

        let mut pos = 0usize;
        while pos < self.arc_buf.len() {
            let part = ((self.arc_buf[pos].src as usize) / self.nodes_per_part).min(self.num_parts - 1);
            let part_end_node = ((part + 1) * self.nodes_per_part).min(self.node_count);
            let mut end = pos + 1;
            while end < self.arc_buf.len() && (self.arc_buf[end].src as usize) < part_end_node {
                end += 1;
            }
            let run_idx = self.part_runs[part].len();
            let path = self.guard.path().join(format!("csr_p{part}_r{run_idx}.bin"));
            let mut w = BufWriter::with_capacity(IO_BUF_BYTES, File::create(&path)?);
            for arc in &self.arc_buf[pos..end] {
                arc.write_to(&mut w)?;
            }
            w.flush()?;
            self.part_runs[part].push(path);
            self.spill_runs += 1;
            pos = end;
        }
        self.arc_buf.clear();
        Ok(())
    }

    /// K-way merge all partitioned CSR runs and chunked attribute dictionaries and atomically stream
    /// the finalized `RGRAPH01` snapshot file to `out_path`.
    #[allow(clippy::too_many_lines, clippy::similar_names, clippy::needless_range_loop)]
    pub fn finish_to_file(
        mut self,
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

        // Flush any remaining arcs to partitioned sorted runs.
        self.flush_arc_runs()?;
        self.arc_buf.shrink_to_fit();

        let opts = self.cfg.pack_options;
        let algo = opts.checksum;
        let work_dir = self.guard.path().to_path_buf();

        let (key_blob, key_off, name_blob, name_off, labels, node_codes, node_scores) = arena.into_raw_parts();

        // Build sorted key-hash lookup index.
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

        // Stream finalized CSR sections via partition-by-partition k-way merge.
        let use_u32_off = u32::try_from(self.total_arcs).is_ok();
        let off_elem_size: u32 = if use_u32_off { 4 } else { 8 };

        let mut off_w = ChecksumFileWriter::create(work_dir.join("csr.off"), algo)?;
        let mut adj_w = ChecksumFileWriter::create(work_dir.join("csr.adj"), algo)?;
        let mut etype_w = ChecksumFileWriter::create(work_dir.join("csr.etype"), algo)?;
        let mut penalty_w = ChecksumFileWriter::create(work_dir.join("node.penalty"), algo)?;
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

        let alpha = schema.degree_penalty_alpha;
        let any_penalized_label = alpha > 0.0 && schema.labels.iter().any(|l| l.penalized);
        let mut arc_cursor = 0u64;

        for part in 0..self.num_parts {
            let u_start = part * self.nodes_per_part;
            let u_end = ((part + 1) * self.nodes_per_part).min(self.node_count);
            if u_start >= u_end {
                continue;
            }
            let mut runs = std::mem::take(&mut self.part_runs[part]);
            let mut merge_pass = 0usize;
            while runs.len() > MAX_MERGE_FANIN {
                let mut next_runs = Vec::with_capacity(runs.len().div_ceil(MAX_MERGE_FANIN));
                for (batch_idx, batch) in runs.chunks(MAX_MERGE_FANIN).enumerate() {
                    if batch.len() == 1 {
                        next_runs.push(batch[0].clone());
                        continue;
                    }
                    let out_path = work_dir.join(format!("csr_p{part}_m{merge_pass}_{batch_idx}.bin"));
                    merge_arc_run_batch(batch, &out_path)?;
                    for old in batch {
                        let _ = fs::remove_file(old);
                    }
                    next_runs.push(out_path);
                }
                runs = next_runs;
                merge_pass += 1;
            }
            let mut readers: Vec<BufReader<File>> = Vec::with_capacity(runs.len());
            let mut heads: Vec<Option<SpillArc>> = vec![None; runs.len()];
            let mut heap: BinaryHeap<Reverse<(NodeId, u8, NodeId, usize)>> = BinaryHeap::with_capacity(runs.len());

            for (ridx, p) in runs.iter().enumerate() {
                let mut r = BufReader::with_capacity(64 * 1024, File::open(p)?);
                if let Some(arc) = SpillArc::read_from(&mut r)? {
                    heap.push(Reverse((arc.src, arc.code, arc.dst, ridx)));
                    heads[ridx] = Some(arc);
                }
                readers.push(r);
            }

            for u in u_start..u_end {
                if use_u32_off {
                    off_w.write_bytes(&(arc_cursor as u32).to_le_bytes())?;
                } else {
                    off_w.write_bytes(&arc_cursor.to_le_bytes())?;
                }
                let u_id = u as NodeId;
                let mut deg = 0u32;
                while let Some(&Reverse((src, _, _, _))) = heap.peek() {
                    if src != u_id {
                        break;
                    }
                    let Reverse((_, _, _, ridx)) = heap.pop().unwrap();
                    let arc = heads[ridx].take().unwrap();
                    if let Some(next_arc) = SpillArc::read_from(&mut readers[ridx])? {
                        heap.push(Reverse((next_arc.src, next_arc.code, next_arc.dst, ridx)));
                        heads[ridx] = Some(next_arc);
                    }
                    adj_w.write_bytes(&arc.dst.to_le_bytes())?;
                    etype_w.write_bytes(&[arc.code])?;
                    if let Some(ref mut ww) = weights_w {
                        ww.write_bytes(&arc.weight.to_le_bytes())?;
                    }
                    if let Some(ref mut tw) = ts_w {
                        tw.write_bytes(&arc.ts.to_le_bytes())?;
                    }
                    if let Some(ref mut aw) = amt_w {
                        aw.write_bytes(&arc.amount.to_le_bytes())?;
                    }
                    deg = deg.saturating_add(1);
                    arc_cursor += 1;
                }
                let pen = if any_penalized_label && schema.label_is_penalized(labels[u]) {
                    Graph::penalty_of(alpha, deg)
                } else {
                    0.0f32
                };
                penalty_w.write_bytes(&pen.to_le_bytes())?;
            }

            drop(readers);
            for p in &runs {
                let _ = fs::remove_file(p);
            }
        }

        // Write sentinel final offset off[node_count] == arc_cursor.
        if use_u32_off {
            off_w.write_bytes(&(arc_cursor as u32).to_le_bytes())?;
        } else {
            off_w.write_bytes(&arc_cursor.to_le_bytes())?;
        }

        let sec_off = off_w.finish()?;
        let sec_adj = adj_w.finish()?;
        let sec_etype = etype_w.finish()?;
        let sec_penalty = penalty_w.finish()?;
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

        let fin_na = self.node_attrs.finish(algo)?;
        let fin_ea = self.edge_attrs.finish(algo)?;
        let dict_spill_runs = fin_na.dict.spill_runs + fin_ea.dict.spill_runs;

        let schema_bytes = schema.to_bytes();
        let label_index =
            if opts.write_label_index && !labels.is_empty() { Some(LabelIndex::build(&labels)) } else { None };

        let empty_u32: &[u32] = &[];
        let empty_f32: &[f32] = &[];
        let codes_slice: &[u32] = node_codes.as_deref().unwrap_or(&[]);
        let scores_slice: &[f32] = node_scores.as_deref().unwrap_or(&[]);

        let mut sections: Vec<StreamingSectionSpec<'_>> = vec![
            make_bytes_spec(algo, SectionKind::SchemaBlob, 1, schema_bytes.len() as u64, &schema_bytes),
            make_file_spec(SectionKind::CsrOff, off_elem_size, (self.node_count + 1) as u64, &sec_off),
            make_file_spec(SectionKind::CsrAdj, 4, arc_cursor, &sec_adj),
            make_file_spec(SectionKind::CsrEtype, 1, arc_cursor, &sec_etype),
            match sec_weights {
                Some(ref fw) => make_file_spec(SectionKind::CsrArcWeights, 4, arc_cursor, fw),
                None => make_bytes_spec(algo, SectionKind::CsrArcWeights, 4, 0, as_bytes(empty_f32)),
            },
            make_bytes_spec(algo, SectionKind::NodeDegree, 4, 0, as_bytes(empty_u32)),
            make_bytes_spec(algo, SectionKind::NodeLabel, 1, labels.len() as u64, &labels),
            make_file_spec(SectionKind::NodePenalty, 4, self.node_count as u64, &sec_penalty),
            make_bytes_spec(algo, SectionKind::KeyBlob, 1, key_blob.len() as u64, &key_blob),
            make_bytes_spec(algo, SectionKind::KeyOff, 8, key_off.len() as u64, as_bytes(&key_off)),
            make_bytes_spec(algo, SectionKind::KeyHashes, 8, key_hashes.len() as u64, as_bytes(&key_hashes)),
            make_bytes_spec(algo, SectionKind::KeyNodes, 4, key_nodes.len() as u64, as_bytes(&key_nodes)),
            make_bytes_spec(algo, SectionKind::NameBlob, 1, name_blob.len() as u64, &name_blob),
            make_bytes_spec(algo, SectionKind::NameOff, 8, name_off.len() as u64, as_bytes(&name_off)),
            StreamingSectionSpec {
                kind: SectionKind::NodeAttrDictBlob,
                elem_size: 1,
                elem_len: fin_na.dict.blob_bytes,
                byte_len: fin_na.dict.blob_bytes,
                checksum: fin_na.dict.blob_checksum,
                source: StreamingSectionSource::File(&fin_na.dict.blob_path),
            },
            StreamingSectionSpec {
                kind: SectionKind::NodeAttrDictOff,
                elem_size: 8,
                elem_len: fin_na.dict.off_elem_len,
                byte_len: fin_na.dict.off_bytes,
                checksum: fin_na.dict.off_checksum,
                source: StreamingSectionSource::File(&fin_na.dict.off_path),
            },
            make_file_spec(SectionKind::NodeAttrNodes, 4, fin_na.row_count, &fin_na.nodes),
            make_file_spec(SectionKind::NodeAttrNames, 4, fin_na.row_count, &fin_na.names),
            make_file_spec(SectionKind::NodeAttrTags, 1, fin_na.row_count, &fin_na.tags),
            make_file_spec(SectionKind::NodeAttrValues, 8, fin_na.row_count, &fin_na.values),
            StreamingSectionSpec {
                kind: SectionKind::EdgeAttrDictBlob,
                elem_size: 1,
                elem_len: fin_ea.dict.blob_bytes,
                byte_len: fin_ea.dict.blob_bytes,
                checksum: fin_ea.dict.blob_checksum,
                source: StreamingSectionSource::File(&fin_ea.dict.blob_path),
            },
            StreamingSectionSpec {
                kind: SectionKind::EdgeAttrDictOff,
                elem_size: 8,
                elem_len: fin_ea.dict.off_elem_len,
                byte_len: fin_ea.dict.off_bytes,
                checksum: fin_ea.dict.off_checksum,
                source: StreamingSectionSource::File(&fin_ea.dict.off_path),
            },
            make_file_spec(SectionKind::EdgeAttrPairs, 8, fin_ea.row_count, &fin_ea.pairs),
            make_file_spec(SectionKind::EdgeAttrEtypes, 1, fin_ea.row_count, &fin_ea.etypes),
            make_file_spec(SectionKind::EdgeAttrNames, 4, fin_ea.row_count, &fin_ea.names),
            make_file_spec(SectionKind::EdgeAttrTags, 1, fin_ea.row_count, &fin_ea.tags),
            make_file_spec(SectionKind::EdgeAttrValues, 8, fin_ea.row_count, &fin_ea.values),
        ];

        if let Some(ref fts) = sec_ts {
            sections.push(make_file_spec(SectionKind::CsrArcTimestamps, 8, arc_cursor, fts));
        }
        if let Some(ref famt) = sec_amt {
            sections.push(make_file_spec(SectionKind::CsrArcAmounts, 8, arc_cursor, famt));
        }
        if !codes_slice.is_empty() {
            sections.push(make_bytes_spec(
                algo,
                SectionKind::NodeHotCodes,
                4,
                codes_slice.len() as u64,
                as_bytes(codes_slice),
            ));
        }
        if !scores_slice.is_empty() {
            sections.push(make_bytes_spec(
                algo,
                SectionKind::NodeHotScores,
                4,
                scores_slice.len() as u64,
                as_bytes(scores_slice),
            ));
        }
        if let Some(ref lidx) = label_index
            && !lidx.is_empty()
        {
            sections.push(make_bytes_spec(
                algo,
                SectionKind::LabelIndex,
                1,
                lidx.as_bytes().len() as u64,
                lidx.as_bytes(),
            ));
        }

        let provenance = Provenance {
            node_count: self.node_count as u32,
            edge_count: arc_cursor / 2,
            created_at: Provenance::now_unix(),
            dataset,
        };

        let file_bytes = write_streaming_snapshot(out_path, &provenance, true, opts, &sections)?;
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

fn merge_arc_run_batch(batch: &[PathBuf], out_path: &Path) -> io::Result<()> {
    let mut readers: Vec<BufReader<File>> = Vec::with_capacity(batch.len());
    let mut heads: Vec<Option<SpillArc>> = vec![None; batch.len()];
    let mut heap: BinaryHeap<Reverse<(NodeId, u8, NodeId, usize)>> = BinaryHeap::with_capacity(batch.len());
    for (ridx, p) in batch.iter().enumerate() {
        let mut r = BufReader::with_capacity(64 * 1024, File::open(p)?);
        if let Some(arc) = SpillArc::read_from(&mut r)? {
            heap.push(Reverse((arc.src, arc.code, arc.dst, ridx)));
            heads[ridx] = Some(arc);
        }
        readers.push(r);
    }
    let mut w = BufWriter::with_capacity(IO_BUF_BYTES, File::create(out_path)?);
    while let Some(Reverse((_, _, _, ridx))) = heap.pop() {
        let arc = heads[ridx].take().unwrap();
        if let Some(next_arc) = SpillArc::read_from(&mut readers[ridx])? {
            heap.push(Reverse((next_arc.src, next_arc.code, next_arc.dst, ridx)));
            heads[ridx] = Some(next_arc);
        }
        arc.write_to(&mut w)?;
    }
    w.flush()
}

fn make_bytes_spec(
    algo: ChecksumAlgo,
    kind: SectionKind,
    elem_size: u32,
    elem_len: u64,
    bytes: &[u8],
) -> StreamingSectionSpec<'_> {
    StreamingSectionSpec {
        kind,
        elem_size,
        elem_len,
        byte_len: bytes.len() as u64,
        checksum: algo.hash(bytes),
        source: StreamingSectionSource::Bytes(bytes),
    }
}

fn make_file_spec(
    kind: SectionKind,
    elem_size: u32,
    elem_len: u64,
    f: &FinishedFileSection,
) -> StreamingSectionSpec<'_> {
    StreamingSectionSpec {
        kind,
        elem_size,
        elem_len,
        byte_len: f.byte_len,
        checksum: f.checksum,
        source: StreamingSectionSource::File(&f.path),
    }
}

/// Disk-spilling CSV importer writing directly to `out_path` without holding the full edge array
/// or full attribute dictionaries in RAM.
#[allow(clippy::too_many_lines)]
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
#[allow(clippy::too_many_lines)]
pub fn external_import_csv_with_edges_reader<R: BufRead>(
    nodes_path: &Path,
    mut edges_reader: R,
    out_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
    ext_cfg: &ExternalBuildConfig,
) -> io::Result<ExternalBuildStats> {
    let infer = schema.is_none();
    let mut schema = schema.unwrap_or_else(|| Schema::new(0.5));
    let mut arena = NodeArena::new();

    // Pass 1: stream nodes.csv into NodeArena; record node attributes in a spilled builder once
    // node_count is known (we stage node_attrs directly into a separate spill builder right away!).
    let na_guard = SpillDirGuard::create(&ext_cfg.spill_dir)?;
    let mut staged_na = ExternalNodeAttrsBuilder::new(na_guard.path().to_path_buf(), ext_cfg.effective_budget());
    let mut has_staged_na = false;
    {
        let file = File::open(nodes_path)?;
        let mut reader = BufReader::with_capacity(1 << 18, file);
        let mut line_no = 0usize;
        let Some(mut headers) = read_csv_record(&mut reader, cfg.delimiter, &mut line_no)? else {
            return Err(io::Error::new(ErrorKind::InvalidData, "nodes.csv is empty"));
        };
        if let Some(first) = headers.first_mut() {
            *first = first.trim_start_matches('\u{FEFF}').to_string();
        }
        let col_key = find_col(&headers, &["key", "id", "node_key"])
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "nodes.csv missing required 'key' column"))?;
        let col_label = find_col(&headers, &["label", "type", "kind"]);
        let col_name = find_col(&headers, &["name", "display_name", "title"]);
        let attr_cols: Vec<(usize, String, bool)> = headers
            .iter()
            .enumerate()
            .filter(|&(i, _)| Some(i) != Some(col_key) && Some(i) != col_label && Some(i) != col_name)
            .map(|(i, h)| (i, h.clone(), is_string_col(cfg, h)))
            .collect();

        while let Some(row) = read_csv_record(&mut reader, cfg.delimiter, &mut line_no)
            .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.csv:{line_no}: {e}")))?
        {
            if row.len() == 1 && row[0].trim().is_empty() {
                continue;
            }
            let key = row.get(col_key).map_or("", String::as_str).trim();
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
            let Some(node_id) = arena
                .insert_if_absent(lid, key, name)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.csv:{line_no}: {e}")))?
            else {
                if cfg.dedup_nodes {
                    continue;
                }
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("nodes.csv:{line_no}: duplicate node '{lbl_name}:{key}'"),
                ));
            };
            for (col_idx, attr_name, force_str) in &attr_cols {
                if let Some(raw) = row.get(*col_idx) {
                    let v = raw.trim();
                    if !v.is_empty() {
                        let av = if *force_str { AttrValue::String(v.to_string()) } else { parse_attr_auto(v) };
                        if is_node_code_col(attr_name)
                            && let Some(code) = attr_to_node_code(&av)
                        {
                            arena.set_hot_code(node_id, code);
                        } else if is_node_score_col(attr_name)
                            && let Some(score) = attr_to_node_score(&av)
                        {
                            arena.set_hot_score(node_id, score);
                        }
                        staged_na.push(node_id, attr_name, &av)?;
                        has_staged_na = true;
                    }
                }
            }
        }
    }

    let mut builder = ExternalCsrBuilder::new(arena.len(), ext_cfg.clone())?;
    if has_staged_na {
        builder.node_attrs = staged_na;
    }

    // Pass 2: stream edges.csv directly into disk-spilling partitioned runs.
    let mut line_no = 0usize;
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

    while let Some(row) = read_csv_record(&mut edges_reader, cfg.delimiter, &mut line_no)
        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: {e}")))?
    {
        if row.len() == 1 && row[0].trim().is_empty() {
            continue;
        }
        let src_raw = row.get(col_src).map_or("", String::as_str).trim();
        let dst_raw = row.get(col_dst).map_or("", String::as_str).trim();
        let Some(u) = arena.resolve(src_raw, &schema) else {
            if cfg.skip_dangling {
                continue;
            }
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("edges.csv:{line_no}: unknown source node '{src_raw}'"),
            ));
        };
        let Some(v) = arena.resolve(dst_raw, &schema) else {
            if cfg.skip_dangling {
                continue;
            }
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("edges.csv:{line_no}: unknown target node '{dst_raw}'"),
            ));
        };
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
        let weight = match col_weight.and_then(|c| row.get(c)).map(|s| s.trim()) {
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
                Some(w)
            }
            _ => None,
        };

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

    ensure_default_profile(&mut schema)?;
    let stats = builder.finish_to_file(out_path, &schema, arena, cfg.dataset.clone())?;
    drop(na_guard);
    Ok(stats)
}

/// Disk-spilling JSONL importer writing directly to `out_path` without holding full edge arrays
/// or full attribute string dictionaries in RAM.
#[allow(clippy::too_many_lines)]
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
#[allow(clippy::too_many_lines)]
pub fn external_import_jsonl_with_edges_reader<R: BufRead>(
    nodes_path: &Path,
    edges_reader: R,
    out_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
    ext_cfg: &ExternalBuildConfig,
) -> io::Result<ExternalBuildStats> {
    let infer = schema.is_none();
    let mut schema = schema.unwrap_or_else(|| Schema::new(0.5));
    let mut arena = NodeArena::new();

    let na_guard = SpillDirGuard::create(&ext_cfg.spill_dir)?;
    let mut staged_na = ExternalNodeAttrsBuilder::new(na_guard.path().to_path_buf(), ext_cfg.effective_budget());
    let mut has_staged_na = false;
    {
        let file = File::open(nodes_path)?;
        let reader = BufReader::with_capacity(1 << 18, file);
        for (idx, line_res) in reader.lines().enumerate() {
            let line_no = idx + 1;
            let raw = line_res?;
            let line = if line_no == 1 { raw.trim_start_matches('\u{FEFF}') } else { raw.as_str() };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let obj = parse_json_object(trimmed)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.jsonl:{line_no}: {e}")))?;
            let key = obj.get_key("key").or_else(|| obj.get_key("id")).ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidData, format!("nodes.jsonl:{line_no}: missing or empty 'key'"))
            })?;
            let lbl_name = obj.get_str("label").unwrap_or(cfg.default_label.as_str());
            let lid = resolve_or_add_label(&mut schema, lbl_name, infer)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.jsonl:{line_no}: {e}")))?;
            let name = obj.get_str("name").unwrap_or("");
            let Some(node_id) = arena
                .insert_if_absent(lid, &key, name)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.jsonl:{line_no}: {e}")))?
            else {
                if cfg.dedup_nodes {
                    continue;
                }
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("nodes.jsonl:{line_no}: duplicate node '{lbl_name}:{key}'"),
                ));
            };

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
                            arena.set_hot_code(node_id, code);
                        } else if is_node_score_col(k)
                            && let Some(score) = attr_to_node_score(&av)
                        {
                            arena.set_hot_score(node_id, score);
                        }
                        staged_na.push(node_id, k, &av)?;
                        has_staged_na = true;
                    }
                    JsonVal::Obj(nested) if k == "attrs" || k == "properties" => {
                        for (nk, nv) in nested {
                            let nv = coerce_attr_if_string(cfg, nk, nv);
                            if is_node_code_col(nk)
                                && let Some(code) = attr_to_node_code(&nv)
                            {
                                arena.set_hot_code(node_id, code);
                            } else if is_node_score_col(nk)
                                && let Some(score) = attr_to_node_score(&nv)
                            {
                                arena.set_hot_score(node_id, score);
                            }
                            staged_na.push(node_id, nk, &nv)?;
                            has_staged_na = true;
                        }
                    }
                    JsonVal::Obj(_) | JsonVal::Null => {}
                }
            }
        }
    }

    let mut builder = ExternalCsrBuilder::new(arena.len(), ext_cfg.clone())?;
    if has_staged_na {
        builder.node_attrs = staged_na;
    }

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
        let Some(u) = arena.resolve(&src_raw, &schema) else {
            if cfg.skip_dangling {
                continue;
            }
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("edges.jsonl:{line_no}: unknown source node '{src_raw}'"),
            ));
        };
        let Some(v) = arena.resolve(&dst_raw, &schema) else {
            if cfg.skip_dangling {
                continue;
            }
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("edges.jsonl:{line_no}: unknown target node '{dst_raw}'"),
            ));
        };
        if u == v {
            continue;
        }
        let et_name = obj
            .get_str("type")
            .or_else(|| obj.get_str("edge_type"))
            .or_else(|| obj.get_str("rel"))
            .unwrap_or(cfg.default_edge_type.as_str());
        let et_id = resolve_or_add_edge_type(&mut schema, et_name, infer, cfg.default_weight)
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
                    builder.push_edge_attr(u, v, et_id, k, &av)?;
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
                        builder.push_edge_attr(u, v, et_id, nk, &nv)?;
                    }
                }
                JsonVal::Obj(_) | JsonVal::Null => {}
            }
        }
        builder.push_edge(u, v, et_id, weight, row_ts, row_amt)?;
    }

    ensure_default_profile(&mut schema)?;
    let stats = builder.finish_to_file(out_path, &schema, arena, cfg.dataset.clone())?;
    drop(na_guard);
    Ok(stats)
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
}
