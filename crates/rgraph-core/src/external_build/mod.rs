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

mod attrs;
mod csr_emit;
mod ingest;
mod sort_merge;
#[cfg(test)]
mod tests;

use std::fs::{self, File};
use std::io::{self, BufWriter, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

pub use attrs::{ChunkedStrRef, ChunkedStringDictBuilder, FinishedStringDict};
pub use ingest::{
    ExternalNodeBuilder, FinalizedExternalNodes, external_import_csv, external_import_csv_with_edges_reader,
    external_import_csv_with_readers, external_import_edges_only_csv, external_import_edges_only_csv_reader,
    external_import_edges_only_jsonl, external_import_edges_only_jsonl_reader, external_import_jsonl,
    external_import_jsonl_with_edges_reader, external_import_jsonl_with_readers,
};

use self::attrs::{ExternalEdgeAttrsBuilder, ExternalNodeAttrsBuilder};
use self::sort_merge::{ArcBuf, PartContainer, SpillArc, SpillArcBase};
use crate::attrs::AttrValue;
use crate::graph::{NodeId, arc_code};
use crate::hash::{FNV1A_64_OFFSET, crc32c_update, fnv1a_64_update};
use crate::hot_cols::{MISSING_AMOUNT, MISSING_TIMESTAMP};
use crate::pack::{ChecksumAlgo, PackOptions};
use crate::schema::EdgeTypeId;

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
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the spill directory cannot be created.
    pub fn new(cfg: &ExternalBuildConfig) -> io::Result<Self> {
        let guard = SpillDirGuard::create(&cfg.spill_dir)?;
        let builder = ExternalNodeAttrsBuilder::new(guard.path().to_path_buf(), cfg.effective_budget());
        Ok(Self { guard, builder, has_rows: false })
    }

    /// Record a node attribute row (automatically spilled when memory budget fills).
    ///
    /// # Errors
    ///
    /// Returns an I/O error if spilling attribute runs or string dictionary chunks fails.
    pub fn push(&mut self, node: NodeId, key: &str, value: &AttrValue) -> io::Result<()> {
        self.has_rows = true;
        self.builder.push(node, key, value)
    }
}

/// Partitioned external merge-sort CSR builder that keeps peak RAM bounded by
/// [`ExternalBuildConfig::memory_budget_bytes`] while emitting sorted (optionally compressed) CSR
/// snapshots via parallel run sort and pipelined ordered-drain k-way merge.
#[cfg_attr(
    test,
    expect(clippy::struct_excessive_bools, reason = "test build adds a 4th bool flag to force large-arcs layout")
)]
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

impl ExternalCsrBuilder {
    /// Create a new disk-spilling CSR + attribute builder for a graph with `node_count` nodes.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if `node_count` exceeds `NodeId::MAX - 1` or creating the spill directory fails.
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
    ///
    /// # Errors
    ///
    /// Returns an I/O error if `node_count` is invalid or creating the spill directory fails.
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
    ///
    /// # Errors
    ///
    /// Returns an I/O error if endpoints, edge type, or weight are invalid, or if spilling an arc run fails.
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
    ///
    /// # Errors
    ///
    /// Returns an I/O error if `node` is out of bounds or spilling attribute chunks fails.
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
    ///
    /// # Errors
    ///
    /// Returns an I/O error if endpoints or `edge_type` are out of bounds or spilling attribute chunks fails.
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
}
