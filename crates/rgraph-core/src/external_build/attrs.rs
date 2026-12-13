use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

use super::{ChecksumFileWriter, FinishedFileSection, IO_BUF_BYTES, MAX_MERGE_FANIN};
use crate::attrs::{AttrValue, ValueTag, edge_pair_key};
use crate::graph::NodeId;
use crate::pack::ChecksumAlgo;
use crate::schema::EdgeTypeId;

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
    ///
    /// # Errors
    ///
    /// Returns an I/O error if chunk/string IDs overflow `u32` or flushing a dictionary run fails.
    pub fn intern(&mut self, s: &str) -> io::Result<ChunkedStrRef> {
        let run_id = u32::try_from(self.run_paths.len())
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "dictionary spill run count exceeds u32::MAX"))?;
        if let Some(&local_id) = self.cur_map.get(s) {
            return Ok(ChunkedStrRef { run_id, local_id });
        }
        let local_id = u32::try_from(self.cur_map.len())
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "dictionary chunk string count exceeds u32::MAX"))?;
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

        let run_id_u32 = u32::try_from(run_idx)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "dictionary spill run index exceeds u32::MAX"))?;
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
    ///
    /// # Errors
    ///
    /// Returns an I/O error if reading spilled runs, merging, or writing output dictionary files fails.
    #[expect(
        clippy::too_many_lines,
        reason = "multi-step routine kept inline for sequential readability and performance"
    )]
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
                remap_vec[local_id as usize] = u32::try_from(global_id)
                    .map_err(|_| io::Error::new(ErrorKind::InvalidData, "dictionary string count exceeds u32::MAX"))?;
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
                unique_count: u32::try_from(count)
                    .map_err(|_| io::Error::new(ErrorKind::InvalidData, "dictionary string count exceeds u32::MAX"))?,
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
    let len = crate::bin_read::read_u32_le(&hdr, 0)
        .ok_or_else(|| io::Error::new(ErrorKind::UnexpectedEof, "truncated dict spill run"))? as usize;
    let orig_run = crate::bin_read::read_u32_le(&hdr, 4)
        .ok_or_else(|| io::Error::new(ErrorKind::UnexpectedEof, "truncated dict spill run"))?;
    let orig_local = crate::bin_read::read_u32_le(&hdr, 8)
        .ok_or_else(|| io::Error::new(ErrorKind::UnexpectedEof, "truncated dict spill run"))?;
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
pub(super) struct KeepRankMap {
    words: Vec<u64>,
    prefix_ones: Vec<u32>,
    raw_len: u32,
}

impl KeepRankMap {
    pub(super) fn from_bitmap(words: Vec<u64>, raw_len: u32) -> Self {
        let mut prefix_ones = Vec::with_capacity(words.len());
        let mut acc = 0u32;
        for &w in &words {
            prefix_ones.push(acc);
            acc = acc.saturating_add(w.count_ones());
        }
        Self { words, prefix_ones, raw_len }
    }

    #[inline]
    pub(super) fn is_kept(&self, raw_id: u32) -> bool {
        if raw_id >= self.raw_len {
            return false;
        }
        let wi = (raw_id >> 6) as usize;
        let bit = raw_id & 63;
        (self.words[wi] & (1u64 << bit)) != 0
    }

    #[inline]
    pub(super) fn remap(&self, raw_id: u32) -> Option<NodeId> {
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
        let eof = || io::Error::new(ErrorKind::UnexpectedEof, "truncated node attr run");
        Ok(Some(Self {
            node: crate::bin_read::read_u32_le(&buf, 0).ok_or_else(eof)?,
            name_id: crate::bin_read::read_u32_le(&buf, 4).ok_or_else(eof)?,
            tag: buf[8],
            val: crate::bin_read::read_u64_le(&buf, 9).ok_or_else(eof)?,
            seq: crate::bin_read::read_u64_le(&buf, 17).ok_or_else(eof)?,
        }))
    }
}

pub(super) struct FinishedNodeAttrs {
    pub(super) dict: FinishedStringDict,
    pub(super) nodes: FinishedFileSection,
    pub(super) names: FinishedFileSection,
    pub(super) tags: FinishedFileSection,
    pub(super) values: FinishedFileSection,
    pub(super) row_count: u64,
}

/// Disk-spilling node attribute builder using [`ChunkedStringDictBuilder`] and external merge-sort.
pub(super) struct ExternalNodeAttrsBuilder {
    work_dir: PathBuf,
    pub(super) dict: ChunkedStringDictBuilder,
    buf: Vec<RawNodeAttrRow>,
    max_buf_rows: usize,
    raw_runs: Vec<PathBuf>,
    pub(super) next_seq: u64,
}

impl ExternalNodeAttrsBuilder {
    pub(super) fn new(work_dir: PathBuf, budget_bytes: usize) -> Self {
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

    pub(super) fn push(&mut self, node: NodeId, key: &str, value: &AttrValue) -> io::Result<()> {
        let name_ref = self.dict.intern(key)?;
        let (tag, raw_val) = match value {
            AttrValue::String(s) => {
                let r = self.dict.intern(s)?;
                (ValueTag::String as u8, (u64::from(r.run_id) << 32) | u64::from(r.local_id))
            }
            AttrValue::Int(i) => (ValueTag::Int as u8, i.cast_unsigned()),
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

    #[expect(
        clippy::too_many_lines,
        clippy::type_complexity,
        reason = "external sort-merge routine keeps staged section types inline"
    )]
    pub(super) fn finish(
        mut self,
        algo: ChecksumAlgo,
        node_remap: Option<&KeepRankMap>,
    ) -> io::Result<FinishedNodeAttrs> {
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
                let eof = || io::Error::new(ErrorKind::UnexpectedEof, "truncated raw node attr run");
                let raw_node = crate::bin_read::read_u32_le(&rec, 0).ok_or_else(eof)?;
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
                        run_id: crate::bin_read::read_u32_le(&rec, 4).ok_or_else(eof)?,
                        local_id: crate::bin_read::read_u32_le(&rec, 8).ok_or_else(eof)?,
                    },
                    tag: rec[12],
                    raw_val: crate::bin_read::read_u64_le(&rec, 13).ok_or_else(eof)?,
                    seq: crate::bin_read::read_u64_le(&rec, 21).ok_or_else(eof)?,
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
        #[expect(
            clippy::cast_possible_truncation,
            reason = "packed ChunkedStrRef stores run_id in high 32 bits and local_id in low 32 bits"
        )]
        let r = ChunkedStrRef { run_id: (row.raw_val >> 32) as u32, local_id: row.raw_val as u32 };
        u64::from(dict.resolve(r))
    } else {
        row.raw_val
    };
    ResolvedNodeAttrRow { node: row.node, name_id, tag: row.tag, val, seq: row.seq }
}

#[expect(clippy::type_complexity, reason = "internal tuple/generic signature avoids one-off wrapper types")]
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
        let eof = || io::Error::new(ErrorKind::UnexpectedEof, "truncated edge attr run");
        Ok(Some(Self {
            pair: crate::bin_read::read_u64_le(&buf, 0).ok_or_else(eof)?,
            etype: buf[8],
            name_id: crate::bin_read::read_u32_le(&buf, 9).ok_or_else(eof)?,
            tag: buf[13],
            val: crate::bin_read::read_u64_le(&buf, 14).ok_or_else(eof)?,
            seq: crate::bin_read::read_u64_le(&buf, 22).ok_or_else(eof)?,
        }))
    }
}

pub(super) struct FinishedEdgeAttrs {
    pub(super) dict: FinishedStringDict,
    pub(super) pairs: FinishedFileSection,
    pub(super) etypes: FinishedFileSection,
    pub(super) names: FinishedFileSection,
    pub(super) tags: FinishedFileSection,
    pub(super) values: FinishedFileSection,
    pub(super) row_count: u64,
}

pub(super) struct ExternalEdgeAttrsBuilder {
    work_dir: PathBuf,
    pub(super) dict: ChunkedStringDictBuilder,
    buf: Vec<RawEdgeAttrRow>,
    max_buf_rows: usize,
    raw_runs: Vec<PathBuf>,
    next_seq: u64,
}

impl ExternalEdgeAttrsBuilder {
    pub(super) fn new(work_dir: PathBuf, budget_bytes: usize) -> Self {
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

    pub(super) fn push(
        &mut self,
        src: NodeId,
        dst: NodeId,
        etype: EdgeTypeId,
        key: &str,
        value: &AttrValue,
    ) -> io::Result<()> {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.push_with_seq(src, dst, etype, key, value, seq)
    }

    pub(super) fn push_with_seq(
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
            AttrValue::Int(i) => (ValueTag::Int as u8, i.cast_unsigned()),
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

    #[expect(
        clippy::too_many_lines,
        clippy::type_complexity,
        reason = "external sort-merge routine keeps staged section types inline"
    )]
    pub(super) fn finish(mut self, algo: ChecksumAlgo) -> io::Result<FinishedEdgeAttrs> {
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
                let eof = || io::Error::new(ErrorKind::UnexpectedEof, "truncated raw edge attr run");
                let raw = RawEdgeAttrRow {
                    pair: crate::bin_read::read_u64_le(&rec, 0).ok_or_else(eof)?,
                    etype: rec[8],
                    name_ref: ChunkedStrRef {
                        run_id: crate::bin_read::read_u32_le(&rec, 9).ok_or_else(eof)?,
                        local_id: crate::bin_read::read_u32_le(&rec, 13).ok_or_else(eof)?,
                    },
                    tag: rec[17],
                    raw_val: crate::bin_read::read_u64_le(&rec, 18).ok_or_else(eof)?,
                    seq: crate::bin_read::read_u64_le(&rec, 26).ok_or_else(eof)?,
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
        #[expect(
            clippy::cast_possible_truncation,
            reason = "packed ChunkedStrRef stores run_id in high 32 bits and local_id in low 32 bits"
        )]
        let r = ChunkedStrRef { run_id: (row.raw_val >> 32) as u32, local_id: row.raw_val as u32 };
        u64::from(dict.resolve(r))
    } else {
        row.raw_val
    };
    ResolvedEdgeAttrRow { pair: row.pair, etype: row.etype, name_id, tag: row.tag, val, seq: row.seq }
}

#[expect(clippy::type_complexity, reason = "internal tuple/generic signature avoids one-off wrapper types")]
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
