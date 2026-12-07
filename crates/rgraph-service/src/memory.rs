//! Process memory limit detection and startup/reload capacity planning.

use std::io;

use rgraph_core::search::Searcher;
use rgraph_core::snapshot::Snapshot;

/// Estimated memory footprint of serving a snapshot with split sparse/dense search arenas.
#[derive(Debug, Clone, Copy)]
pub struct MemoryPlan {
    pub hot_snapshot_bytes: u64,
    pub accelerator_bytes: u64,
    pub arenas_bytes: u64,
    pub sparse_arenas_bytes: u64,
    pub dense_arenas_bytes: u64,
    pub results_budget_bytes: u64,
    pub overhead_bytes: u64,
}

impl MemoryPlan {
    /// Estimate memory requirements for `snap` with `permits` dense arenas (plus default sparse
    /// pool) and `results_budget_bytes`.
    #[must_use]
    pub fn estimate(snap: &Snapshot, permits: usize, results_budget_bytes: u64) -> Self {
        let dense_permits = permits.max(1);
        let sparse_permits = dense_permits.saturating_mul(4).max(16);
        Self::estimate_split(snap, sparse_permits, dense_permits, results_budget_bytes)
    }

    /// Estimate memory requirements for `snap` with explicit `sparse_permits` and `dense_permits`.
    #[must_use]
    pub fn estimate_split(
        snap: &Snapshot,
        sparse_permits: usize,
        dense_permits: usize,
        results_budget_bytes: u64,
    ) -> Self {
        Self::estimate_bytes(
            snap.hot_bytes() as u64,
            snap.graph.node_count(),
            sparse_permits,
            dense_permits,
            results_budget_bytes,
        )
    }

    /// Estimate aggregate memory requirements across multiple resident snapshots sharing one arena pool.
    #[must_use]
    pub fn estimate_multi(
        snaps: &[&Snapshot],
        sparse_permits: usize,
        dense_permits: usize,
        results_budget_bytes: u64,
    ) -> Self {
        let mut hot_snapshot_bytes = 0u64;
        let mut max_nodes = 0usize;
        for snap in snaps {
            hot_snapshot_bytes = hot_snapshot_bytes.saturating_add(snap.hot_bytes() as u64);
            max_nodes = max_nodes.max(snap.graph.node_count());
        }
        Self::estimate_bytes(hot_snapshot_bytes, max_nodes, sparse_permits, dense_permits, results_budget_bytes)
    }

    /// Estimate memory requirements directly from aggregate hot snapshot bytes and peak node count.
    #[must_use]
    pub fn estimate_bytes(
        hot_snapshot_bytes: u64,
        max_nodes: usize,
        sparse_permits: usize,
        dense_permits: usize,
        results_budget_bytes: u64,
    ) -> Self {
        let sparse_arenas_bytes =
            (Searcher::sparse_bytes_for(max_nodes) as u64).saturating_mul(sparse_permits.max(1) as u64);
        let dense_arenas_bytes = (Searcher::fixed_bytes(max_nodes) as u64).saturating_mul(dense_permits.max(1) as u64);
        let arenas_bytes = sparse_arenas_bytes.saturating_add(dense_arenas_bytes);
        // Reserve modest heap headroom (128 MiB).
        let overhead_bytes = 128 << 20;
        Self {
            hot_snapshot_bytes,
            accelerator_bytes: 0,
            arenas_bytes,
            sparse_arenas_bytes,
            dense_arenas_bytes,
            results_budget_bytes,
            overhead_bytes,
        }
    }

    /// Account for resident [`ProfileAccelerator`](rgraph_core::accel::ProfileAccelerator) bytes
    /// in this memory plan.
    #[must_use]
    pub const fn with_accelerator_bytes(mut self, accelerator_bytes: u64) -> Self {
        self.accelerator_bytes = accelerator_bytes;
        self
    }

    #[must_use]
    pub const fn total_bytes(&self) -> u64 {
        self.hot_snapshot_bytes
            .saturating_add(self.accelerator_bytes)
            .saturating_add(self.arenas_bytes)
            .saturating_add(self.results_budget_bytes)
            .saturating_add(self.overhead_bytes)
    }

    /// Verify that the plan fits inside `limit_bytes` (when known).
    pub fn check(&self, limit_bytes: Option<u64>) -> io::Result<()> {
        let Some(limit) = limit_bytes else {
            return Ok(());
        };
        let needed = self.total_bytes();
        if needed > limit {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                format!(
                    "memory plan ({} MiB: hot_snapshot={} MiB, accelerators={} MiB, sparse_arenas={} MiB, dense_arenas={} MiB, results_budget={} MiB) exceeds limit ({} MiB)",
                    needed >> 20,
                    self.hot_snapshot_bytes >> 20,
                    self.accelerator_bytes >> 20,
                    self.sparse_arenas_bytes >> 20,
                    self.dense_arenas_bytes >> 20,
                    self.results_budget_bytes >> 20,
                    limit >> 20,
                ),
            ));
        }
        Ok(())
    }
}

/// Best-effort detection of available RAM / cgroup memory limit in bytes.
///
/// On Linux checks cgroup v2 (`/sys/fs/cgroup/memory.max`), cgroup v1, and `/proc/meminfo`.
/// Returns `None` on platforms where detection is unavailable.
#[must_use]
pub fn detect_limit() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        if let Ok(s) = std::fs::read_to_string("/sys/fs/cgroup/memory.max") {
            let trimmed = s.trim();
            if trimmed != "max"
                && let Ok(v) = trimmed.parse::<u64>()
                && v > 0
            {
                return Some(v);
            }
        }
        if let Ok(s) = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes")
            && let Ok(v) = s.trim().parse::<u64>()
            && v > 0
            && v < (1u64 << 60)
        {
            return Some(v);
        }
        if let Ok(info) = std::fs::read_to_string("/proc/meminfo") {
            for line in info.lines() {
                if let Some(rest) = line.strip_prefix("MemTotal:") {
                    let kb = rest.split_whitespace().next()?.parse::<u64>().ok()?;
                    return Some(kb.saturating_mul(1024));
                }
            }
        }
    }
    None
}
