use std::fs::{self, File};
use std::io::{self, BufReader, ErrorKind, Read};
use std::path::Path;

use super::ingest::FinalizedExternalNodes;
#[cfg(not(target_family = "wasm"))]
use super::sort_merge::PartContainer;
use super::sort_merge::{MergeColFlags, MergeMsg, merge_partition_stream};
use super::{ChecksumFileWriter, ExternalBuildStats, ExternalCsrBuilder, IO_BUF_BYTES, MAX_MERGE_FANIN};
use crate::graph::{Graph, NodeId};
use crate::hash::fnv1a_64;
use crate::ingest::NodeArena;
use crate::label_index::LabelIndex;
use crate::pack::{
    COMPAT_FLAG_CHECKSUM_CRC32C, COMPAT_FLAG_SORTED_CSR, ChecksumAlgo, INCOMPAT_FLAG_COMPRESSED_CSR, SectionKind,
    StreamingSnapshotWriter, encode_graph_stats,
};
use crate::region::as_bytes;
use crate::schema::Schema;
use crate::snapshot::{KEY_RADIX_MIN_NODES, Provenance, build_key_radix};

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

impl ExternalCsrBuilder {
    /// K-way merge all partitioned CSR runs and chunked attribute dictionaries and atomically stream
    /// the finalized `RGRAPH01` snapshot file to `out_path` from an in-memory [`NodeArena`].
    ///
    /// # Errors
    ///
    /// Returns an I/O error if schema validation, node count matching, merging, or file output fails.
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
            let s = usize::try_from(key_off[i])
                .map_err(|_| io::Error::new(ErrorKind::InvalidData, "key_off exceeds usize"))?;
            let e = usize::try_from(key_off[i + 1])
                .map_err(|_| io::Error::new(ErrorKind::InvalidData, "key_off exceeds usize"))?;
            if e > s {
                let id = NodeId::try_from(i)
                    .map_err(|_| io::Error::new(ErrorKind::InvalidData, "node_count exceeds u32::MAX"))?;
                key_pairs.push((fnv1a_64(&key_blob[s..e]), id));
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
    ///
    /// # Errors
    ///
    /// Returns an I/O error if schema validation, node count matching, merging, or file output fails.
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

    #[expect(
        clippy::too_many_lines,
        clippy::similar_names,
        reason = "multi-stage pipeline keeps parallel source/target variables together"
    )]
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
                                #[expect(
                                    clippy::cast_possible_truncation,
                                    reason = "use_u32_off is enabled only when total_arcs <= u32::MAX"
                                )]
                                let off32 = arc_cursor as u32;
                                ow.write_bytes(&off32.to_le_bytes())?;
                            } else {
                                ow.write_bytes(&arc_cursor.to_le_bytes())?;
                            }
                        }
                        arc_cursor += u64::from(deg);
                        if let (Some(pw), Some(ls)) = (penalty_w.as_mut(), label_stream.as_mut()) {
                            let lbl = ls.next_label()?;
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
                                #[expect(
                                    clippy::cast_possible_truncation,
                                    reason = "use_u32_off is enabled only when total_arcs <= u32::MAX"
                                )]
                                let off32 = arc_cursor as u32;
                                ow.write_bytes(&off32.to_le_bytes())?;
                            } else {
                                ow.write_bytes(&arc_cursor.to_le_bytes())?;
                            }
                        }
                        if let Some(ref mut dw) = degree_w {
                            dw.write_bytes(&deg.to_le_bytes())?;
                        }
                        arc_cursor += u64::from(deg);
                        if let (Some(pw), Some(ls)) = (penalty_w.as_mut(), label_stream.as_mut()) {
                            let lbl = ls.next_label()?;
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
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "use_u32_off is enabled only when total_arcs <= u32::MAX"
                )]
                let off32 = arc_cursor as u32;
                ow.write_bytes(&off32.to_le_bytes())?;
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
        let fin_na = if let NodeSectionSource::External(ext) = &mut node_source
            && let Some(na) = ext.staged_na.take()
        {
            if self.node_attrs.next_seq > 0 {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    "node attributes were pushed to both ExternalNodeBuilder and ExternalCsrBuilder; push to only one",
                ));
            }
            na.finish(algo, ext.keep_rank.as_ref())?
        } else {
            self.node_attrs.finish(algo, None)?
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
                        let elems = usize::try_from(rem.min((in_buf.len() / 8) as u64)).unwrap_or(in_buf.len() / 8);
                        r.read_exact(&mut in_buf[..elems * 8])?;
                        out_buf.clear();
                        for &c in in_buf[..elems * 8].as_chunks::<8>().0 {
                            #[expect(
                                clippy::cast_possible_truncation,
                                reason = "narrowing branch runs only after verifying comp_cursor <= u32::MAX"
                            )]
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
            node_count: u32::try_from(self.node_count)
                .map_err(|_| io::Error::new(ErrorKind::InvalidData, "node_count exceeds u32::MAX"))?,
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
