//! Process memory limit detection and startup/reload capacity planning.

use std::io;

use rgraph_core::pack::{SectionKind, SnapshotInfo};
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
    /// When `true`, at least one dataset is served in `hybrid` `NVMe` mode and `check()` reserves
    /// `>= 25%` of `limit_bytes` as OS page-cache headroom.
    pub hybrid_mode: bool,
}

impl MemoryPlan {
    /// Bytes per sparse arena slot (accounts for `sparse` + `rehash_buf` tables).
    const SPARSE_BYTES_PER_SLOT: u64 = (Searcher::sparse_bytes_for(0) / 16) as u64;

    /// Compute worst-case sparse bytes per arena for `max_nodes` with an optional `sparse_max_cap`.
    #[must_use]
    pub const fn sparse_bytes_for_cap(max_nodes: usize, sparse_max_cap: Option<usize>) -> u64 {
        let Some(cap) = sparse_max_cap else {
            return Searcher::sparse_bytes_for(max_nodes) as u64;
        };
        if cap < 16 {
            return 0;
        }
        let eff_max = 1usize << cap.ilog2();
        let needed = if max_nodes == 0 {
            16
        } else {
            let doubled = match max_nodes.checked_next_power_of_two() {
                Some(p) => p.saturating_mul(2),
                None => eff_max,
            };
            if doubled < 16 {
                16
            } else if doubled > eff_max {
                eff_max
            } else {
                doubled
            }
        };
        (needed as u64).saturating_mul(Self::SPARSE_BYTES_PER_SLOT)
    }

    /// Compute full hot CSR byte footprint directly from an O(1) [`SnapshotInfo`] header directory
    /// without memory-mapping or faulting pages.
    #[must_use]
    pub fn hot_bytes_from_info(info: &SnapshotInfo) -> u64 {
        info.sections.iter().fold(0u64, |acc, sec| {
            let is_hot = matches!(
                sec.kind,
                SectionKind::CsrOff
                    | SectionKind::CsrAdj
                    | SectionKind::CsrEtype
                    | SectionKind::CsrCompOff
                    | SectionKind::CsrCompData
                    | SectionKind::CsrArcWeights
                    | SectionKind::CsrArcTimestamps
                    | SectionKind::CsrArcAmounts
                    | SectionKind::NodeDegree
                    | SectionKind::NodeLabel
                    | SectionKind::NodePenalty
                    | SectionKind::NodeHotCodes
                    | SectionKind::NodeHotScores
                    | SectionKind::HotColData
            );
            if is_hot { acc.saturating_add(sec.byte_len()) } else { acc }
        })
    }

    /// Tiny mandatory resident index/metadata footprint in `hybrid` `NVMe` mode from [`SnapshotInfo`]
    /// (excludes OS-paged CSR adjacency/per-node arrays).
    #[must_use]
    pub fn hybrid_index_bytes_from_info(info: &SnapshotInfo) -> u64 {
        let index_secs = info.sections.iter().fold(0u64, |acc, sec| {
            if matches!(sec.kind, SectionKind::KeyRadixIndex | SectionKind::SchemaBlob) {
                acc.saturating_add(sec.byte_len())
            } else {
                acc
            }
        });
        let label_dir = if info.has_label_index { 64 << 10 } else { 0 };
        index_secs.saturating_add(label_dir).saturating_add(4096)
    }

    /// Tiny mandatory resident index/metadata footprint in `hybrid` `NVMe` mode for an opened
    /// [`Snapshot`] (excludes OS-paged CSR adjacency/per-node arrays).
    #[must_use]
    pub fn hybrid_index_bytes_for_snapshot(snap: &Snapshot) -> u64 {
        let radix = if snap.has_key_radix() {
            (u64::from(snap.provenance.node_count)).div_ceil(512).saturating_mul(8)
        } else {
            0
        };
        let label_dir = if snap.has_label_index() { 64 << 10 } else { 0 };
        radix.saturating_add(label_dir).saturating_add(4096)
    }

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
        Self::estimate_configured(
            hot_snapshot_bytes,
            max_nodes,
            sparse_permits,
            dense_permits,
            None,
            None,
            results_budget_bytes,
            false,
        )
    }

    /// Full capacity-plan estimator honoring `dense_permits = 0`, explicit `sparse_max_cap`,
    /// per-arena `dense_arena_max_bytes`, and `hybrid_mode` OS page-cache headroom reservation.
    #[must_use]
    #[expect(clippy::too_many_arguments, reason = "public capacity estimator takes explicit sizing parameters")]
    pub fn estimate_configured(
        hot_snapshot_bytes: u64,
        max_nodes: usize,
        sparse_permits: usize,
        dense_permits: usize,
        sparse_max_cap: Option<usize>,
        dense_arena_max_bytes: Option<u64>,
        results_budget_bytes: u64,
        hybrid_mode: bool,
    ) -> Self {
        let per_sparse = Self::sparse_bytes_for_cap(max_nodes, sparse_max_cap);
        let sparse_arenas_bytes = per_sparse.saturating_mul(sparse_permits.max(1) as u64);
        let per_dense = {
            let full = Searcher::fixed_bytes(max_nodes) as u64;
            match dense_arena_max_bytes {
                Some(cap) => full.min(cap),
                None => full,
            }
        };
        let dense_arenas_bytes = per_dense.saturating_mul(dense_permits as u64);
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
            hybrid_mode,
        }
    }

    /// Account for resident [`ProfileAccelerator`](rgraph_core::accel::ProfileAccelerator) bytes
    /// in this memory plan.
    #[must_use]
    pub const fn with_accelerator_bytes(mut self, accelerator_bytes: u64) -> Self {
        self.accelerator_bytes = accelerator_bytes;
        self
    }

    /// Enable or disable `hybrid` `NVMe` mode page-cache headroom reservation (`>= 25%`).
    #[must_use]
    pub const fn with_hybrid_mode(mut self, hybrid_mode: bool) -> Self {
        self.hybrid_mode = hybrid_mode;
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

    /// Effective ceiling for mandatory resident bytes (`75%` of `limit_bytes` in `hybrid` mode so
    /// `>= 25%` remains available for the OS page cache).
    #[must_use]
    pub const fn effective_limit(&self, limit_bytes: u64) -> u64 {
        if self.hybrid_mode { limit_bytes.saturating_sub(limit_bytes / 4) } else { limit_bytes }
    }

    /// Verify that the plan fits inside `limit_bytes` (when known).
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::OutOfMemory` if the estimated footprint exceeds the effective memory limit.
    pub fn check(&self, limit_bytes: Option<u64>) -> io::Result<()> {
        self.check_with_reserved(limit_bytes, 0)
    }

    /// Verify that the plan plus `reserved_bytes` (e.g. active `/components` working buffers)
    /// fits inside `limit_bytes` (when known).
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::OutOfMemory` if total plus reserved bytes exceed the effective memory limit.
    pub fn check_with_reserved(&self, limit_bytes: Option<u64>, reserved_bytes: u64) -> io::Result<()> {
        let Some(limit) = limit_bytes else {
            return Ok(());
        };
        let needed = self.total_bytes().saturating_add(reserved_bytes);
        let effective = self.effective_limit(limit);
        if needed > effective {
            let mode_note = if self.hybrid_mode {
                format!("; hybrid effective limit {} MiB reserves 25% for OS page cache", effective >> 20)
            } else {
                String::new()
            };
            let res_note = if reserved_bytes > 0 {
                format!(", active_components={} MiB", reserved_bytes >> 20)
            } else {
                String::new()
            };
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                format!(
                    "memory plan ({} MiB: hot_snapshot={} MiB, accelerators={} MiB, sparse_arenas={} MiB, dense_arenas={} MiB, results_budget={} MiB{res_note}) exceeds limit ({} MiB{mode_note})",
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
/// - Linux: checks cgroup v2 (`/sys/fs/cgroup/memory.max`), cgroup v1, and `/proc/meminfo`.
/// - Windows: queries physical RAM via `GlobalMemoryStatusEx` (`kernel32`).
/// - macOS: queries `CTL_HW` / `HW_MEMSIZE` via `sysctl`.
/// - Other platforms: returns `None`.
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
    #[cfg(target_os = "windows")]
    {
        #[repr(C)]
        struct MemoryStatusEx {
            dw_length: u32,
            dw_memory_load: u32,
            ull_total_phys: u64,
            ull_avail_phys: u64,
            ull_total_page_file: u64,
            ull_avail_page_file: u64,
            ull_total_virtual: u64,
            ull_avail_virtual: u64,
            ull_avail_extended_virtual: u64,
        }
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GlobalMemoryStatusEx(lp_buffer: *mut MemoryStatusEx) -> i32;
        }
        #[expect(
            clippy::cast_possible_truncation,
            reason = "Win32 MEMORYSTATUSEX is a fixed 64-byte struct whose size always fits in u32"
        )]
        let mut status = MemoryStatusEx {
            dw_length: std::mem::size_of::<MemoryStatusEx>() as u32,
            dw_memory_load: 0,
            ull_total_phys: 0,
            ull_avail_phys: 0,
            ull_total_page_file: 0,
            ull_avail_page_file: 0,
            ull_total_virtual: 0,
            ull_avail_virtual: 0,
            ull_avail_extended_virtual: 0,
        };
        // SAFETY: `status.dw_length` is initialized to `size_of::<MemoryStatusEx>()`, and
        // `GlobalMemoryStatusEx` writes solely into this valid stack struct.
        let ok = unsafe { GlobalMemoryStatusEx(&raw mut status) };
        if ok != 0 && status.ull_total_phys > 0 {
            return Some(status.ull_total_phys);
        }
    }
    #[cfg(target_os = "macos")]
    {
        use std::ffi::c_void;
        unsafe extern "C" {
            fn sysctl(
                name: *const i32,
                namelen: u32,
                oldp: *mut c_void,
                oldlenp: *mut usize,
                newp: *const c_void,
                newlen: usize,
            ) -> i32;
        }
        const CTL_HW: i32 = 6;
        const HW_MEMSIZE: i32 = 24;
        let mib = [CTL_HW, HW_MEMSIZE];
        let mut memsize: u64 = 0;
        let mut len: usize = std::mem::size_of::<u64>();
        // SAFETY: `mib` has 2 elements and `oldp` points to initialized `u64` of length `len`.
        let rc = unsafe {
            sysctl(
                mib.as_ptr(),
                mib.len() as u32,
                (&raw mut memsize).cast::<c_void>(),
                &raw mut len,
                std::ptr::null(),
                0,
            )
        };
        if rc == 0 && len == std::mem::size_of::<u64>() && memsize > 0 {
            return Some(memsize);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_plan_supports_dense_zero_caps_and_hybrid_headroom() {
        // 1B nodes with dense_permits = 0 must charge 0 dense arena bytes!
        let p0 = MemoryPlan::estimate_configured(16 << 20, 1_000_000_000, 16, 0, None, None, 64 << 20, true);
        assert_eq!(p0.dense_arenas_bytes, 0);
        assert!(p0.sparse_arenas_bytes > 0);
        // Fits easily inside 8 GiB with 25% OS page-cache headroom (6 GiB effective limit).
        assert!(p0.check(Some(8u64 << 30)).is_ok());

        // Capped dense arenas: 2 * min(9 * 100M (~900MB), 128 MiB) == 256 MiB.
        let p_cap = MemoryPlan::estimate_configured(
            8 << 20,
            100_000_000,
            16,
            2,
            Some(1 << 14),
            Some(128 << 20),
            64 << 20,
            true,
        );
        assert_eq!(p_cap.dense_arenas_bytes, 256 << 20);
        // sparse_max_cap = 16384 => 16384 * 32 = 512 KiB per sparse arena => 16 * 512 KiB = 8 MiB.
        assert_eq!(p_cap.sparse_arenas_bytes, 8 << 20);
        assert!(p_cap.check(Some(1u64 << 30)).is_ok());

        // Hybrid 25% headroom check: total_bytes ~ 128 MiB + 80 MiB = 208 MiB fits 256 MiB in RAM mode
        // but exceeds 75% (192 MiB) in hybrid mode!
        let p_ram = MemoryPlan::estimate_configured(0, 1_000, 4, 0, None, None, 80 << 20, false);
        let p_hyb = p_ram.with_hybrid_mode(true);
        assert!(p_ram.check(Some(256 << 20)).is_ok());
        assert!(p_hyb.check(Some(256 << 20)).is_err());
    }

    #[test]
    fn detect_limit_returns_positive_ram_on_supported_os() {
        #[cfg(any(target_os = "linux", target_os = "windows", target_os = "macos"))]
        {
            let limit = detect_limit().expect("detect_limit should succeed on Linux/Windows/macOS");
            assert!(limit >= (64 << 20), "unexpectedly tiny RAM limit: {limit}");
        }
    }
}
