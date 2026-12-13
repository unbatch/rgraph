use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::{self, File, OpenOptions as FsOpenOptions};
use std::io::{self, BufReader, BufWriter, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use super::{ExternalCsrBuilder, IO_BUF_BYTES, RUN_COL_AMOUNT, RUN_COL_TS, RUN_COL_WEIGHT};
use crate::csr_codec::{self, RowEncodeScratch};
use crate::graph::NodeId;
use crate::hot_cols::{MISSING_AMOUNT, MISSING_TIMESTAMP};

#[derive(Clone, Copy)]
pub(super) struct SpillArcBase {
    pub(super) src: NodeId,
    pub(super) dst: NodeId,
    pub(super) code: u8,
}

const _: () = assert!(std::mem::size_of::<SpillArcBase>() == 12);

impl SpillArcBase {
    #[inline]
    pub(super) fn write_to<W: Write>(&self, w: &mut W) -> io::Result<()> {
        let mut buf = [0u8; 9];
        buf[0..4].copy_from_slice(&self.src.to_le_bytes());
        buf[4..8].copy_from_slice(&self.dst.to_le_bytes());
        buf[8] = self.code;
        w.write_all(&buf)
    }
}

#[derive(Clone, Copy)]
pub(super) struct SpillArc {
    pub(super) src: NodeId,
    pub(super) dst: NodeId,
    pub(super) code: u8,
    pub(super) weight: f32,
    pub(super) ts: i64,
    pub(super) amount: f64,
}

#[inline]
pub(super) const fn run_record_bytes(flags: u8) -> usize {
    9 + if (flags & RUN_COL_WEIGHT) != 0 { 4 } else { 0 }
        + if (flags & RUN_COL_TS) != 0 { 8 } else { 0 }
        + if (flags & RUN_COL_AMOUNT) != 0 { 8 } else { 0 }
}

impl SpillArc {
    #[inline]
    pub(super) fn write_with_flags<W: Write>(&self, flags: u8, w: &mut W) -> io::Result<()> {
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
    fn decode_from_bytes(flags: u8, buf: &[u8]) -> io::Result<Self> {
        let eof = || io::Error::new(ErrorKind::UnexpectedEof, "truncated spill arc record");
        let src = crate::bin_read::read_u32_le(buf, 0).ok_or_else(eof)?;
        let dst = crate::bin_read::read_u32_le(buf, 4).ok_or_else(eof)?;
        let &code = buf.get(8).ok_or_else(eof)?;
        let mut off = 9usize;
        let weight = if (flags & RUN_COL_WEIGHT) != 0 {
            let v = crate::bin_read::read_f32_le(buf, off).ok_or_else(eof)?;
            off += 4;
            v
        } else {
            f32::NAN
        };
        let ts = if (flags & RUN_COL_TS) != 0 {
            let v = crate::bin_read::read_i64_le(buf, off).ok_or_else(eof)?;
            off += 8;
            v
        } else {
            MISSING_TIMESTAMP
        };
        let amount = if (flags & RUN_COL_AMOUNT) != 0 {
            crate::bin_read::read_f64_le(buf, off).ok_or_else(eof)?
        } else {
            MISSING_AMOUNT
        };
        Ok(Self { src, dst, code, weight, ts, amount })
    }
}

/// Adaptive arc staging buffer: stays in compact 12 B/arc [`SpillArcBase`] form while edges
/// carry no explicit weights/timestamps/amounts, promoting automatically on first hot column.
pub(super) enum ArcBuf {
    Base(Vec<SpillArcBase>),
    Full(Vec<SpillArc>),
}

impl ArcBuf {
    #[inline]
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Base(v) => v.len(),
            Self::Full(v) => v.len(),
        }
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub(super) fn clear(&mut self) {
        match self {
            Self::Base(v) => v.clear(),
            Self::Full(v) => v.clear(),
        }
    }

    pub(super) fn shrink_to_fit(&mut self) {
        match self {
            Self::Base(v) => v.shrink_to_fit(),
            Self::Full(v) => v.shrink_to_fit(),
        }
    }
}

/// Slice metadata for one sorted run appended inside a partition container file `csr_p{p}.runs`.
#[derive(Debug, Clone, Copy)]
pub(super) struct RunSlice {
    pub(super) offset: u64,
    pub(super) byte_len: u64,
    pub(super) flags: u8,
}

#[derive(Debug)]
pub(super) struct PartContainer {
    pub(super) path: PathBuf,
    pub(super) len: u64,
    pub(super) runs: Vec<RunSlice>,
}

pub(super) struct RunSliceReader {
    reader: BufReader<File>,
    remaining: u64,
    pub(super) flags: u8,
    rec_bytes: usize,
}

impl RunSliceReader {
    pub(super) fn open(container_path: &Path, slice: RunSlice, buf_cap: usize) -> io::Result<Self> {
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
    pub(super) fn next_arc(&mut self) -> io::Result<Option<SpillArc>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let mut buf = [0u8; 29];
        self.reader.read_exact(&mut buf[..self.rec_bytes])?;
        self.remaining -= self.rec_bytes as u64;
        Ok(Some(SpillArc::decode_from_bytes(self.flags, &buf[..self.rec_bytes])?))
    }
}

/// In-place parallel MSB/range bucket sort for arc buffers (zero extra heap allocation).
pub(super) fn parallel_sort_slice<T: Copy + Send>(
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
        let num_buckets = (threads * 4).clamp(4, 256).min(usize::try_from(span).unwrap_or(usize::MAX));
        let bucket_of = |s: NodeId| -> usize {
            let rel = u64::from(s - min_src);
            #[expect(
                clippy::cast_possible_truncation,
                reason = "(rel * num_buckets) / span is strictly < num_buckets <= 256"
            )]
            let bucket = ((rel * (num_buckets as u64)) / span) as usize;
            bucket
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
                        let next_slice = { q.lock().unwrap_or_else(std::sync::PoisonError::into_inner).pop() };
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

pub(super) enum MergeMsg {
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
#[expect(clippy::struct_excessive_bools, reason = "four orthogonal optional column flags passed into merge workers")]
pub(super) struct MergeColFlags {
    pub(super) has_weights: bool,
    pub(super) has_timestamps: bool,
    pub(super) has_amounts: bool,
    pub(super) compress_csr: bool,
}

impl ExternalCsrBuilder {
    /// Parallel-sort the in-memory arc staging buffer by `(src, code, dst)` and append
    /// range-partitioned runs into per-partition container files (`csr_p{p}.runs`).
    pub(super) fn flush_arc_runs(&mut self) -> io::Result<()> {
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
}

#[expect(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "hot-path algorithm keeps state and parameters flat to avoid indirection"
)]
pub(super) fn merge_partition_stream(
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
                        let Some(arc) = heads[ridx].take() else {
                            continue;
                        };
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
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "partition node bounds are <= node_count <= u32::MAX"
                )]
                let u_id = u as NodeId;
                row_etype.clear();
                row_adj.clear();
                while let Some(&Reverse((src, _, _, _))) = heap.peek() {
                    if src != u_id {
                        break;
                    }
                    let Some(Reverse((_, _, _, ridx))) = heap.pop() else {
                        break;
                    };
                    let Some(arc) = heads[ridx].take() else {
                        continue;
                    };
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
                let row_deg = u32::try_from(row_adj.len())
                    .map_err(|_| io::Error::new(ErrorKind::InvalidData, "row degree exceeds u32::MAX"))?;
                row_degrees.push(row_deg);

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
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "partition node bounds are <= node_count <= u32::MAX"
                )]
                let u_id = u as NodeId;
                let mut deg = 0u32;
                while let Some(&Reverse((src, _, _, _))) = heap.peek() {
                    if src != u_id {
                        break;
                    }
                    let Some(Reverse((_, _, _, ridx))) = heap.pop() else {
                        break;
                    };
                    let Some(arc) = heads[ridx].take() else {
                        continue;
                    };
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
