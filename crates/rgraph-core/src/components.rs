//! Weakly connected components via parallel lock-free Afforest (Sutton et al.) / DSU.
//!
//! Computes connected components across all CPU cores using lock-free union-find (`AtomicU32`
//! parent links pointing larger root -> smaller root) with giant-component neighbor sampling,
//! using 8 bytes per node. Two nodes in different components cannot be connected by any path
//! under the same edge-type mask, making this a fast pre-filter for large batch runs.
//!
//! Note that hubs *do* connect components (connectivity exists even if hub-capped search
//! refuses to relay through them): same component is a necessary condition, not sufficient.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
#[cfg(not(target_family = "wasm"))]
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use crate::csr_codec::{self, RowRuns};
use crate::graph::{CancelToken, CsrStorage, FORWARD, Graph, HopFilter, NodeId, TYPE_MASK, View};
use crate::schema::Direction;

/// Compact summary of weakly connected components computed using `4 * N` bytes in-place for
/// graphs with fewer than `2^31` (`2.14B`) nodes.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ComponentSummary {
    /// Total number of connected components (including isolated nodes).
    pub count: usize,
    /// Number of isolated nodes (component size == 1).
    pub isolated: u64,
    /// Up to `top_k` largest components as `(representative_node, size)`, sorted descending by
    /// size and tie-broken by ascending representative `NodeId`.
    pub largest: Vec<(NodeId, u32)>,
}

/// Partition of a graph's nodes into weakly connected components.
#[derive(Debug, Clone)]
pub struct Components {
    root: Vec<NodeId>,
    size: Vec<u32>,
}

impl Components {
    /// Canonical component representative of `u` (always the minimum `NodeId` in the component).
    #[must_use]
    #[inline]
    pub fn root_of(&self, u: NodeId) -> NodeId {
        self.root[u as usize]
    }

    /// Returns `true` if `a` and `b` lie in the same weakly connected component.
    #[must_use]
    #[inline]
    pub fn connected(&self, a: NodeId, b: NodeId) -> bool {
        self.root[a as usize] == self.root[b as usize]
    }

    /// Number of nodes in `u`'s component.
    #[must_use]
    #[inline]
    pub fn size_of(&self, u: NodeId) -> u32 {
        self.size[self.root[u as usize] as usize]
    }

    /// Total number of connected components (including isolated nodes).
    #[must_use]
    #[expect(clippy::cast_possible_truncation, reason = "root slice length is node_count <= u32::MAX")]
    pub fn count(&self) -> usize {
        self.root.iter().enumerate().filter(|&(i, &r)| i as NodeId == r).count()
    }

    /// Top `top` largest components as `(representative_node, size)`, sorted descending by size.
    /// Uses a bounded min-heap of size `top` (`O(N log top)`) instead of sorting all roots.
    #[must_use]
    #[expect(clippy::cast_possible_truncation, reason = "root slice length is node_count <= u32::MAX")]
    pub fn largest(&self, top: usize) -> Vec<(NodeId, u32)> {
        if top == 0 {
            return Vec::new();
        }
        // Min-heap ordered by smallest size first, then largest root id first (so smaller root wins ties).
        let mut heap: BinaryHeap<Reverse<(u32, Reverse<NodeId>)>> = BinaryHeap::with_capacity(top + 1);
        for (i, &r) in self.root.iter().enumerate() {
            if i as NodeId == r {
                let sz = self.size[i];
                let entry = Reverse((sz, Reverse(r)));
                if heap.len() < top {
                    heap.push(entry);
                } else if let Some(&min_top) = heap.peek()
                    && entry.0 > min_top.0
                {
                    heap.pop();
                    heap.push(entry);
                }
            }
        }
        let mut out: Vec<(NodeId, u32)> = heap.into_iter().map(|Reverse((sz, Reverse(r)))| (r, sz)).collect();
        out.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        out
    }

    /// Number of isolated nodes (component size == 1).
    #[must_use]
    #[expect(clippy::cast_possible_truncation, reason = "root slice length is node_count <= u32::MAX")]
    pub fn isolated(&self) -> u64 {
        self.root.iter().enumerate().filter(|&(i, &r)| i as NodeId == r && self.size[i] == 1).count() as u64
    }

    /// Memory held by this partition in bytes.
    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        self.root.len() * std::mem::size_of::<NodeId>() + self.size.len() * std::mem::size_of::<u32>()
    }
}

/// Compute a compact weakly connected component summary (`count`, `isolated`, `largest(top_k)`)
/// using `4 * N` bytes in-place (half the memory of [`compute`]) for graphs with `< 2^31` nodes.
#[must_use]
pub fn compute_summary(graph: &Graph, filter_mask: Option<u64>, top_k: usize) -> ComponentSummary {
    let et_count = graph.edge_type_count();
    let all_mask = if et_count >= 64 { u64::MAX } else { (1u64 << et_count) - 1 };
    let mask = filter_mask.unwrap_or(all_mask);
    let view = graph.view(mask, u32::MAX, Direction::Undirected);
    compute_summary_view(view, top_k, CancelToken::none()).unwrap_or_default()
}

/// Compute a [`ComponentSummary`] over an arbitrary [`View`] with cooperative cancellation,
/// using `4 * N` bytes in-place for `N < 2^31` (falling back to `8 * N` for `N >= 2^31`).
#[must_use]
pub fn compute_summary_view<F: HopFilter>(
    gv: View<'_, F>,
    top_k: usize,
    cancel: CancelToken<'_>,
) -> Option<ComponentSummary> {
    let n = gv.node_count();
    if n == 0 {
        return Some(ComponentSummary::default());
    }
    if cancel.is_cancelled() {
        return None;
    }

    let g = gv.graph();
    let allowed_mask = gv.allowed_types();
    let et_count = g.edge_type_count();
    let all_types_mask = if et_count >= 64 { u64::MAX } else { (1u64 << et_count) - 1 };
    let all_allowed = (allowed_mask & all_types_mask) == all_types_mask;

    #[cfg(target_family = "wasm")]
    let parent = compute_parent_serial(gv, allowed_mask, all_allowed, cancel)?;
    #[cfg(not(target_family = "wasm"))]
    let parent = if n < 65_536 {
        compute_parent_serial(gv, allowed_mask, all_allowed, cancel)?
    } else {
        let (parent_vec, _, _, _) = compute_parent_parallel(gv, allowed_mask, all_allowed, cancel)?;
        // In-place specialization reuses the `Vec<AtomicU32>` buffer with 0 extra bytes.
        parent_vec.into_iter().map(AtomicU32::into_inner).collect()
    };

    Some(summarize_compressed_parents(parent, top_k))
}

#[expect(clippy::cast_possible_truncation, reason = "parent vector length is node_count <= u32::MAX")]
fn summarize_compressed_parents(mut parent: Vec<NodeId>, top_k: usize) -> ComponentSummary {
    let n = parent.len();
    if n == 0 {
        return ComponentSummary::default();
    }
    let mut heap: BinaryHeap<Reverse<(u32, Reverse<NodeId>)>> = BinaryHeap::with_capacity(top_k.min(n) + 1);
    let push_top = |heap: &mut BinaryHeap<Reverse<(u32, Reverse<NodeId>)>>, r: NodeId, sz: u32| {
        if top_k == 0 {
            return;
        }
        let entry = Reverse((sz, Reverse(r)));
        if heap.len() < top_k {
            heap.push(entry);
        } else if let Some(&min_top) = heap.peek()
            && entry.0 > min_top.0
        {
            heap.pop();
            heap.push(entry);
        }
    };

    let mut count = 0usize;
    let mut isolated = 0u64;

    if n < (1usize << 31) {
        // Exact `4 * N` in-place accumulation: every non-root `u` has compressed root `r < u < 2^31`.
        // Walking downward `u = (n-1)..=0`, non-roots increment `parent[r]` using MSB tag `0x8000_0000 | c`.
        // When we reach root `u`, all members `v > u` have already updated `parent[u]`.
        const SIZE_TAG: u32 = 0x8000_0000;
        for u in (0..n).rev() {
            let val = parent[u];
            if (val & SIZE_TAG) != 0 {
                let sz = (val & !SIZE_TAG) + 1;
                count += 1;
                push_top(&mut heap, u as NodeId, sz);
            } else if val == u as NodeId {
                count += 1;
                isolated += 1;
                push_top(&mut heap, u as NodeId, 1);
            } else {
                let r = val as usize;
                let cur = parent[r];
                parent[r] = if (cur & SIZE_TAG) != 0 { cur + 1 } else { SIZE_TAG | 1 };
            }
        }
    } else {
        // Fallback for `N >= 2^31` where node IDs use bit 31.
        let mut size: Vec<u32> = vec![0; n];
        for &r in &parent {
            size[r as usize] = size[r as usize].saturating_add(1);
        }
        for (i, &r) in parent.iter().enumerate() {
            if i as NodeId == r {
                let sz = size[i];
                count += 1;
                if sz == 1 {
                    isolated += 1;
                }
                push_top(&mut heap, r, sz);
            }
        }
    }

    let mut largest: Vec<(NodeId, u32)> = heap.into_iter().map(|Reverse((sz, Reverse(r)))| (r, sz)).collect();
    largest.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ComponentSummary { count, isolated, largest }
}

/// Compute weakly connected components over all edges permitted by `gv`'s edge-type mask.
#[must_use]
pub fn compute<F: HopFilter>(gv: View<'_, F>) -> Components {
    compute_with_cancel(gv, CancelToken::none()).unwrap_or_else(|| Components { root: Vec::new(), size: Vec::new() })
}

/// [`compute`] with cooperative cancellation via [`CancelToken`]. Returns `None` if cancelled.
#[must_use]
pub fn compute_with_cancel<F: HopFilter>(gv: View<'_, F>, cancel: CancelToken<'_>) -> Option<Components> {
    let n = gv.node_count();
    if n == 0 {
        return Some(Components { root: Vec::new(), size: Vec::new() });
    }
    if cancel.is_cancelled() {
        return None;
    }

    let g = gv.graph();
    let allowed_mask = gv.allowed_types();
    let et_count = g.edge_type_count();
    let all_types_mask = if et_count >= 64 { u64::MAX } else { (1u64 << et_count) - 1 };
    let all_allowed = (allowed_mask & all_types_mask) == all_types_mask;

    // Small graphs and WASM targets run fastest single-threaded without thread-spawn overhead.
    #[cfg(target_family = "wasm")]
    {
        compute_serial(gv, allowed_mask, all_allowed, cancel)
    }
    #[cfg(not(target_family = "wasm"))]
    {
        if n < 65_536 {
            return compute_serial(gv, allowed_mask, all_allowed, cancel);
        }
        compute_parallel(gv, allowed_mask, all_allowed, cancel)
    }
}

#[cfg(not(target_family = "wasm"))]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
#[expect(
    clippy::cast_possible_truncation,
    reason = "node IDs are validated <= u32::MAX and CSR arc offsets fit in usize"
)]
fn compute_parent_parallel<F: HopFilter>(
    gv: View<'_, F>,
    allowed_mask: u64,
    all_allowed: bool,
    cancel: CancelToken<'_>,
) -> Option<(Vec<AtomicU32>, Option<NodeId>, usize, usize)> {
    let n = gv.node_count();
    let g = gv.graph();
    let delta = gv.delta();
    let has_tombstones = delta.is_some_and(|d| d.deleted_edge_count() > 0);
    let has_label_filter = gv.has_label_filter();
    let has_extra_filter = has_label_filter || !F::IS_NOOP;

    let threads = std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get).min(16);
    let chunk = n.div_ceil(threads);
    let cancelled = AtomicBool::new(false);
    let has_cancel = cancel.is_enabled();

    // Allocate `parent` as `Vec<AtomicU32>` (zero `unsafe`; `into_iter().map(AtomicU32::into_inner).collect()`
    // reuses the allocation in place via `std`'s in-place collect specialization).
    let parent_vec: Vec<AtomicU32> = (0..n as NodeId).map(AtomicU32::new).collect();
    let parent: &[AtomicU32] = &parent_vec;
    let gv_ref = &gv;

    // Afforest Phase 1: 2 neighbor-sampling rounds to rapidly coalesce the giant component.
    for sample_round in 0..2usize {
        if has_cancel && cancel.is_cancelled() {
            return None;
        }
        std::thread::scope(|s| {
            let cancelled_ref = &cancelled;
            for t in 0..threads {
                let start = t * chunk;
                let end = (start + chunk).min(n);
                if start >= end {
                    continue;
                }
                s.spawn(move || match g.csr_storage() {
                    CsrStorage::Flat { off, adj, etype } => {
                        for u_idx in start..end {
                            if has_cancel
                                && u_idx.trailing_zeros() >= 16
                                && (cancelled_ref.load(Ordering::Relaxed) || cancel.is_cancelled())
                            {
                                cancelled_ref.store(true, Ordering::Relaxed);
                                return;
                            }
                            let u = u_idx as NodeId;
                            if has_extra_filter && !gv_ref.component_node_allowed(u) {
                                continue;
                            }
                            let arcs = off.arcs(u);
                            if has_extra_filter {
                                let mut seen = 0usize;
                                for a in arcs {
                                    let v = adj[a];
                                    if v == u || !gv_ref.component_arc_allowed_decoded(u, v, etype[a], a) {
                                        continue;
                                    }
                                    if seen == sample_round {
                                        link_atomic(parent, u, v);
                                        break;
                                    }
                                    seen += 1;
                                }
                            } else if all_allowed && !has_tombstones {
                                let mut seen = 0usize;
                                for a in arcs {
                                    let v = adj[a];
                                    if v != u {
                                        if seen == sample_round {
                                            link_atomic(parent, u, v);
                                            break;
                                        }
                                        seen += 1;
                                    }
                                }
                            } else {
                                let mut seen = 0usize;
                                for a in arcs {
                                    let code = etype[a];
                                    let et = code & TYPE_MASK;
                                    if !all_allowed && (allowed_mask & (1u64 << et)) == 0 {
                                        continue;
                                    }
                                    let v = adj[a];
                                    if v == u {
                                        continue;
                                    }
                                    if let Some(d) = delta
                                        && d.is_base_arc_deleted(u, v, et, (code & FORWARD) != 0)
                                    {
                                        continue;
                                    }
                                    if seen == sample_round {
                                        link_atomic(parent, u, v);
                                        break;
                                    }
                                    seen += 1;
                                }
                            }
                        }
                    }
                    CsrStorage::Compressed { byte_off, data, arc_off, .. } => {
                        for u_idx in start..end {
                            if has_cancel
                                && u_idx.trailing_zeros() >= 16
                                && (cancelled_ref.load(Ordering::Relaxed) || cancel.is_cancelled())
                            {
                                cancelled_ref.store(true, Ordering::Relaxed);
                                return;
                            }
                            let u = u_idx as NodeId;
                            if has_extra_filter && !gv_ref.component_node_allowed(u) {
                                continue;
                            }
                            let row_bytes = &data[byte_off.arcs(u)];
                            let arc_base = arc_off.as_ref().map_or(0, |ao| ao.get(u_idx) as usize);
                            let mut seen = 0usize;
                            let mut linked = false;
                            for run in RowRuns::new(row_bytes) {
                                let code = run.code;
                                let et = code & TYPE_MASK;
                                if !all_allowed && (allowed_mask & (1u64 << et)) == 0 {
                                    continue;
                                }
                                let is_fwd = (code & FORWARD) != 0;
                                let run_arc_base = arc_base + run.arc_offset;
                                csr_codec::decode_run_batches(run.delta_payload, run.run_len, |batch, rel_start| {
                                    for (k, &v) in batch.iter().enumerate() {
                                        if v == u {
                                            continue;
                                        }
                                        if has_extra_filter {
                                            if !gv_ref.component_arc_allowed_decoded(
                                                u,
                                                v,
                                                code,
                                                run_arc_base + rel_start + k,
                                            ) {
                                                continue;
                                            }
                                        } else if let Some(d) = delta
                                            && d.is_base_arc_deleted(u, v, et, is_fwd)
                                        {
                                            continue;
                                        }
                                        if seen == sample_round {
                                            link_atomic(parent, u, v);
                                            linked = true;
                                            return false;
                                        }
                                        seen += 1;
                                    }
                                    true
                                });
                                if linked {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
        });
        if cancelled.load(Ordering::Relaxed) {
            return None;
        }
        compress_parallel(parent, n, threads, chunk);
    }

    // Identify the largest sampled component so Phase 2 skips scanning its internal edges.
    // Disabled when an extra HopFilter / label filter is active because filtered arcs can be asymmetric.
    let giant = if has_extra_filter { None } else { sample_frequent_component(parent, n) };

    // Afforest Phase 2: link remaining edges for every node NOT currently in `giant`.
    // Sound because every unfiltered CSR edge is symmetric: any non-giant node adjacent to `giant`
    // scans its own arc and merges its component into `giant`.
    std::thread::scope(|s| {
        let cancelled_ref = &cancelled;
        for t in 0..threads {
            let start = t * chunk;
            let end = (start + chunk).min(n);
            if start >= end {
                continue;
            }
            s.spawn(move || match g.csr_storage() {
                CsrStorage::Flat { off, adj, etype } => {
                    for u_idx in start..end {
                        if has_cancel
                            && u_idx.trailing_zeros() >= 14
                            && (cancelled_ref.load(Ordering::Relaxed) || cancel.is_cancelled())
                        {
                            cancelled_ref.store(true, Ordering::Relaxed);
                            return;
                        }
                        if let Some(gc) = giant
                            && parent[u_idx].load(Ordering::Relaxed) == gc
                        {
                            continue;
                        }
                        let u = u_idx as NodeId;
                        if has_extra_filter && !gv_ref.component_node_allowed(u) {
                            continue;
                        }
                        let arcs = off.arcs(u);
                        if has_extra_filter {
                            for a in arcs {
                                let v = adj[a];
                                if v != u && gv_ref.component_arc_allowed_decoded(u, v, etype[a], a) {
                                    link_atomic(parent, u, v);
                                }
                            }
                        } else if all_allowed && !has_tombstones {
                            for &v in &adj[arcs.start..arcs.end] {
                                if v != u {
                                    link_atomic(parent, u, v);
                                }
                            }
                        } else {
                            let adj_row = &adj[arcs.start..arcs.end];
                            let etype_row = &etype[arcs.start..arcs.end];
                            for idx in 0..etype_row.len() {
                                let code = etype_row[idx];
                                let et = code & TYPE_MASK;
                                if !all_allowed && (allowed_mask & (1u64 << et)) == 0 {
                                    continue;
                                }
                                let v = adj_row[idx];
                                if v == u {
                                    continue;
                                }
                                if let Some(d) = delta
                                    && d.is_base_arc_deleted(u, v, et, (code & FORWARD) != 0)
                                {
                                    continue;
                                }
                                link_atomic(parent, u, v);
                            }
                        }
                    }
                }
                CsrStorage::Compressed { byte_off, data, arc_off, .. } => {
                    for u_idx in start..end {
                        if has_cancel
                            && u_idx.trailing_zeros() >= 14
                            && (cancelled_ref.load(Ordering::Relaxed) || cancel.is_cancelled())
                        {
                            cancelled_ref.store(true, Ordering::Relaxed);
                            return;
                        }
                        if let Some(gc) = giant
                            && parent[u_idx].load(Ordering::Relaxed) == gc
                        {
                            continue;
                        }
                        let u = u_idx as NodeId;
                        if has_extra_filter && !gv_ref.component_node_allowed(u) {
                            continue;
                        }
                        let row_bytes = &data[byte_off.arcs(u)];
                        let arc_base = arc_off.as_ref().map_or(0, |ao| ao.get(u_idx) as usize);
                        for run in RowRuns::new(row_bytes) {
                            let code = run.code;
                            let et = code & TYPE_MASK;
                            if !all_allowed && (allowed_mask & (1u64 << et)) == 0 {
                                continue;
                            }
                            let is_fwd = (code & FORWARD) != 0;
                            let run_arc_base = arc_base + run.arc_offset;
                            csr_codec::decode_run_batches(run.delta_payload, run.run_len, |batch, rel_start| {
                                if has_extra_filter {
                                    for (k, &v) in batch.iter().enumerate() {
                                        if v != u
                                            && gv_ref.component_arc_allowed_decoded(
                                                u,
                                                v,
                                                code,
                                                run_arc_base + rel_start + k,
                                            )
                                        {
                                            link_atomic(parent, u, v);
                                        }
                                    }
                                } else if !has_tombstones {
                                    for &v in batch {
                                        if v != u {
                                            link_atomic(parent, u, v);
                                        }
                                    }
                                } else {
                                    for &v in batch {
                                        if v != u && !delta.is_some_and(|d| d.is_base_arc_deleted(u, v, et, is_fwd)) {
                                            link_atomic(parent, u, v);
                                        }
                                    }
                                }
                                true
                            });
                        }
                    }
                }
            });
        }
    });
    if cancelled.load(Ordering::Relaxed) {
        return None;
    }

    if let Some(d) = delta {
        if has_extra_filter {
            if d.added_edge_count() > 0 {
                for u in 0..n as NodeId {
                    if !gv.component_node_allowed(u) {
                        continue;
                    }
                    for darc in d.delta_arcs(u) {
                        if darc.target != u && (darc.target as usize) < n && gv.component_delta_arc_allowed(u, darc) {
                            link_atomic(parent, u, darc.target);
                        }
                    }
                }
            }
        } else {
            for e in d.iter_added_edges() {
                if (e.from as usize) < n
                    && (e.to as usize) < n
                    && e.from != e.to
                    && (all_allowed || (allowed_mask & (1u64 << e.edge_type)) != 0)
                {
                    link_atomic(parent, e.from, e.to);
                }
            }
        }
    }

    // Final full parallel path compression.
    compress_parallel(parent, n, threads, chunk);
    Some((parent_vec, giant, threads, chunk))
}

#[cfg(not(target_family = "wasm"))]
fn compute_parallel<F: HopFilter>(
    gv: View<'_, F>,
    allowed_mask: u64,
    all_allowed: bool,
    cancel: CancelToken<'_>,
) -> Option<Components> {
    let n = gv.node_count();
    let (parent_vec, giant, threads, chunk) = compute_parent_parallel(gv, allowed_mask, all_allowed, cancel)?;
    let parent: &[AtomicU32] = &parent_vec;

    // Parallel component size counting (with thread-local accumulator for the giant root
    // to avoid atomic cache-line contention on 80%+ of nodes).
    let giant_final = giant.map(|gc| parent[gc as usize].load(Ordering::Relaxed));
    let size_atomic_vec: Vec<AtomicU32> = (0..n).map(|_| AtomicU32::new(0)).collect();
    let size_atomic: &[AtomicU32] = &size_atomic_vec;
    let giant_total: u32 = std::thread::scope(|s| {
        let handles: Vec<_> = (0..threads)
            .filter_map(|t| {
                let start = t * chunk;
                let end = (start + chunk).min(n);
                if start >= end {
                    return None;
                }
                Some(s.spawn(move || {
                    let mut local_giant = 0u32;
                    for slot in &parent[start..end] {
                        let r = slot.load(Ordering::Relaxed);
                        if giant_final == Some(r) {
                            local_giant += 1;
                        } else {
                            size_atomic[r as usize].fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    local_giant
                }))
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap_or(0)).sum()
    });
    let mut size_buf: Vec<u32> = size_atomic_vec.into_iter().map(AtomicU32::into_inner).collect();
    if let Some(gf) = giant_final {
        size_buf[gf as usize] = size_buf[gf as usize].saturating_add(giant_total);
    }
    let root_buf: Vec<NodeId> = parent_vec.into_iter().map(AtomicU32::into_inner).collect();

    Some(Components { root: root_buf, size: size_buf })
}

#[cfg(not(target_family = "wasm"))]
#[inline]
fn link_atomic(parent: &[AtomicU32], u: NodeId, v: NodeId) {
    let mut p1 = parent[u as usize].load(Ordering::Relaxed);
    let mut p2 = parent[v as usize].load(Ordering::Relaxed);
    while p1 != p2 {
        let high = p1.max(p2);
        let low = p1.min(p2);
        let cur = parent[high as usize].load(Ordering::Relaxed);
        if cur == low {
            break;
        }
        if cur == high {
            if parent[high as usize].compare_exchange_weak(high, low, Ordering::Relaxed, Ordering::Relaxed).is_ok() {
                break;
            }
            p1 = parent[high as usize].load(Ordering::Relaxed);
            p2 = parent[low as usize].load(Ordering::Relaxed);
        } else {
            p1 = cur;
            p2 = parent[low as usize].load(Ordering::Relaxed);
        }
    }
}

#[cfg(not(target_family = "wasm"))]
fn compress_parallel(parent: &[AtomicU32], n: usize, threads: usize, chunk: usize) {
    std::thread::scope(|s| {
        for t in 0..threads {
            let start = t * chunk;
            let end = (start + chunk).min(n);
            if start >= end {
                continue;
            }
            s.spawn(move || {
                for u in start..end {
                    let mut r = parent[u].load(Ordering::Relaxed);
                    let mut p = parent[r as usize].load(Ordering::Relaxed);
                    while r != p {
                        r = p;
                        p = parent[r as usize].load(Ordering::Relaxed);
                    }
                    parent[u].store(r, Ordering::Relaxed);
                }
            });
        }
    });
}

#[cfg(not(target_family = "wasm"))]
fn sample_frequent_component(parent: &[AtomicU32], n: usize) -> Option<NodeId> {
    const SAMPLES: usize = 1024;
    let step = (n / SAMPLES).max(1);
    let mut counts: crate::hash::FastMap<NodeId, usize> = crate::hash::FastMap::default();
    let mut total = 0usize;
    let mut idx = 0usize;
    while idx < n && total < SAMPLES {
        let r = parent[idx].load(Ordering::Relaxed);
        *counts.entry(r).or_insert(0) += 1;
        total += 1;
        idx += step;
    }
    let (&best_root, &best_cnt) = counts.iter().max_by_key(|&(_, &c)| c)?;
    if best_cnt * 10 >= total { Some(best_root) } else { None }
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
#[expect(
    clippy::cast_possible_truncation,
    reason = "node IDs are validated <= u32::MAX and CSR arc offsets fit in usize"
)]
fn compute_parent_serial<F: HopFilter>(
    gv: View<'_, F>,
    allowed_mask: u64,
    all_allowed: bool,
    cancel: CancelToken<'_>,
) -> Option<Vec<NodeId>> {
    let n = gv.node_count();
    let g = gv.graph();
    let mut parent: Vec<NodeId> = (0..n as NodeId).collect();
    let has_cancel = cancel.is_enabled();
    let delta = gv.delta();
    let has_tombstones = delta.is_some_and(|d| d.deleted_edge_count() > 0);
    let has_label_filter = gv.has_label_filter();
    let has_extra_filter = has_label_filter || !F::IS_NOOP;

    match g.csr_storage() {
        CsrStorage::Flat { off, adj, etype } => {
            for u in 0..n as NodeId {
                if has_cancel && u.trailing_zeros() >= 12 && cancel.is_cancelled() {
                    return None;
                }
                if has_extra_filter && !gv.component_node_allowed(u) {
                    continue;
                }
                let arcs = off.arcs(u);
                if has_extra_filter {
                    for a in arcs {
                        let v = adj[a];
                        if v != u && gv.component_arc_allowed_decoded(u, v, etype[a], a) {
                            union_min(&mut parent, u, v);
                        }
                    }
                } else if all_allowed && !has_tombstones {
                    for &v in &adj[arcs.start..arcs.end] {
                        if v > u {
                            union_min(&mut parent, u, v);
                        }
                    }
                } else {
                    let adj_row = &adj[arcs.start..arcs.end];
                    let etype_row = &etype[arcs.start..arcs.end];
                    for idx in 0..etype_row.len() {
                        let code = etype_row[idx];
                        let et = code & TYPE_MASK;
                        if !all_allowed && (allowed_mask & (1u64 << et)) == 0 {
                            continue;
                        }
                        let v = adj_row[idx];
                        if v <= u {
                            continue;
                        }
                        if let Some(d) = delta
                            && d.is_base_arc_deleted(u, v, et, (code & FORWARD) != 0)
                        {
                            continue;
                        }
                        union_min(&mut parent, u, v);
                    }
                }
            }
        }
        CsrStorage::Compressed { byte_off, data, arc_off, .. } => {
            for u in 0..n as NodeId {
                if has_cancel && u.trailing_zeros() >= 12 && cancel.is_cancelled() {
                    return None;
                }
                if has_extra_filter && !gv.component_node_allowed(u) {
                    continue;
                }
                let row_bytes = &data[byte_off.arcs(u)];
                let arc_base = arc_off.as_ref().map_or(0, |ao| ao.get(u as usize) as usize);
                for run in RowRuns::new(row_bytes) {
                    let code = run.code;
                    let et = code & TYPE_MASK;
                    if !all_allowed && (allowed_mask & (1u64 << et)) == 0 {
                        continue;
                    }
                    let is_fwd = (code & FORWARD) != 0;
                    let run_arc_base = arc_base + run.arc_offset;
                    csr_codec::decode_run_batches(run.delta_payload, run.run_len, |batch, rel_start| {
                        if has_extra_filter {
                            for (k, &v) in batch.iter().enumerate() {
                                if v != u && gv.component_arc_allowed_decoded(u, v, code, run_arc_base + rel_start + k)
                                {
                                    union_min(&mut parent, u, v);
                                }
                            }
                        } else if !has_tombstones {
                            for &v in batch {
                                if v > u {
                                    union_min(&mut parent, u, v);
                                }
                            }
                        } else {
                            for &v in batch {
                                if v > u && !delta.is_some_and(|d| d.is_base_arc_deleted(u, v, et, is_fwd)) {
                                    union_min(&mut parent, u, v);
                                }
                            }
                        }
                        true
                    });
                }
            }
        }
    }

    if let Some(d) = delta {
        if has_extra_filter {
            if d.added_edge_count() > 0 {
                for u in 0..n as NodeId {
                    if !gv.component_node_allowed(u) {
                        continue;
                    }
                    for darc in d.delta_arcs(u) {
                        if darc.target != u && (darc.target as usize) < n && gv.component_delta_arc_allowed(u, darc) {
                            union_min(&mut parent, u, darc.target);
                        }
                    }
                }
            }
        } else {
            for e in d.iter_added_edges() {
                if (e.from as usize) < n
                    && (e.to as usize) < n
                    && e.from != e.to
                    && (all_allowed || (allowed_mask & (1u64 << e.edge_type)) != 0)
                {
                    union_min(&mut parent, e.from, e.to);
                }
            }
        }
    }

    for u in 0..n as NodeId {
        let r = find(&mut parent, u);
        parent[u as usize] = r;
    }
    Some(parent)
}

fn compute_serial<F: HopFilter>(
    gv: View<'_, F>,
    allowed_mask: u64,
    all_allowed: bool,
    cancel: CancelToken<'_>,
) -> Option<Components> {
    let parent = compute_parent_serial(gv, allowed_mask, all_allowed, cancel)?;
    let mut size: Vec<u32> = vec![0; parent.len()];
    for &r in &parent {
        size[r as usize] += 1;
    }
    Some(Components { root: parent, size })
}

#[inline]
fn find(parent: &mut [NodeId], mut u: NodeId) -> NodeId {
    while parent[u as usize] != u {
        let grand = parent[parent[u as usize] as usize];
        parent[u as usize] = grand;
        u = grand;
    }
    u
}

#[inline]
fn union_min(parent: &mut [NodeId], a: NodeId, b: NodeId) {
    let (ra, rb) = (find(parent, a), find(parent, b));
    if ra == rb {
        return;
    }
    if ra < rb {
        parent[rb as usize] = ra;
    } else {
        parent[ra as usize] = rb;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::build_csr;
    use crate::schema::{Direction, Schema};

    #[test]
    fn components_respect_edge_type_mask() {
        let mut s = Schema::new(0.0);
        let l = s.add_label("Node", false).unwrap();
        let e0 = s.add_edge_type("A", 1.0, false).unwrap();
        let e1 = s.add_edge_type("B", 1.0, false).unwrap();
        let g = build_csr(&s, 5, vec![l; 5], &[(0, 1, e0, None), (2, 3, e1, None)], None);

        let all = compute(g.view(s.all_edge_types_mask(), u32::MAX, Direction::Undirected));
        assert!(all.connected(0, 1));
        assert!(all.connected(2, 3));
        assert!(!all.connected(0, 2));
        assert_eq!(all.count(), 3);
        assert_eq!(all.isolated(), 1);
        assert_eq!(all.largest(2), vec![(0, 2), (2, 2)]);

        let only_a = compute(g.view(1u64 << e0, u32::MAX, Direction::Undirected));
        assert!(only_a.connected(0, 1));
        assert!(!only_a.connected(2, 3));
        assert_eq!(only_a.count(), 4);
    }

    #[test]
    #[expect(clippy::many_single_char_names, reason = "concise graph test bindings (s, l, e, n, i, g)")]
    fn parallel_afforest_matches_serial_on_large_graph() {
        // Exercise the parallel Afforest path (n >= 65_536) with multiple components + giant cluster.
        let mut s = Schema::new(0.0);
        let l = s.add_label("N", false).unwrap();
        let e = s.add_edge_type("E", 1.0, false).unwrap();
        let n = 70_000u32;
        let mut edges = Vec::with_capacity(n as usize);
        // Giant component 0..60_000
        for i in 0..59_999u32 {
            edges.push((i, i + 1, e, None));
        }
        // Medium component 60_000..65_000
        for i in 60_000..64_999u32 {
            edges.push((i, i + 1, e, None));
        }
        // Remaining 5_000 isolated nodes
        let g = build_csr(&s, n as usize, vec![l; n as usize], &edges, None);
        let cc = compute(g.view(1u64 << e, u32::MAX, Direction::Undirected));
        assert_eq!(cc.count(), 5_002);
        assert_eq!(cc.isolated(), 5_000);
        assert_eq!(cc.largest(3), vec![(0, 60_000), (60_000, 5_000), (65_000, 1)]);
        assert!(cc.connected(0, 59_999));
        assert!(cc.connected(60_000, 64_999));
        assert!(!cc.connected(0, 60_000));
    }

    #[test]
    #[expect(clippy::many_single_char_names, reason = "concise graph test bindings (s, l, e, n, i, g)")]
    fn parallel_afforest_with_delta_tombstones_and_bridges_matches_serial() {
        use crate::delta::{DeltaEdge, DeltaOverlay};

        let mut s = Schema::new(0.0);
        let l = s.add_label("N", false).unwrap();
        let e = s.add_edge_type("E", 1.0, false).unwrap();
        let n = 70_000u32;
        let mut edges = Vec::with_capacity(n as usize);
        // Giant chain 0..60_000
        for i in 0..59_999u32 {
            edges.push((i, i + 1, e, None));
        }
        // Medium chain 60_000..65_000
        for i in 60_000..64_999u32 {
            edges.push((i, i + 1, e, None));
        }
        // 5_000 isolated nodes: 65_000..70_000
        let g = build_csr(&s, n as usize, vec![l; n as usize], &edges, None);

        // Tombstone the midpoint bridge (29_999, 30_000, e) splitting giant into [0..30_000] and [30_000..60_000].
        // Add delta bridges merging [30_000..60_000] with [60_000..65_000] (size 35_000) and linking isolated 65_000 -> 0 (size 30_001).
        let mut delta = DeltaOverlay::new();
        delta.delete_edge(29_999, 30_000, e).unwrap();
        delta.add_edge(DeltaEdge::new(30_000, 60_000, e)).unwrap();
        delta.add_edge(DeltaEdge::new(65_000, 0, e)).unwrap();

        let view = g.view(1u64 << e, u32::MAX, Direction::Undirected).with_delta(&delta);
        let cc_par = compute(view);
        let cc_ser = compute_serial(view, 1u64 << e, true, CancelToken::none()).expect("serial components");

        assert_eq!(cc_par.count(), 5_001);
        assert_eq!(cc_par.isolated(), 4_999);
        assert_eq!(cc_par.largest(3), vec![(30_000, 35_000), (0, 30_001), (65_001, 1)]);
        assert!(!cc_par.connected(29_999, 30_000));
        assert!(cc_par.connected(30_000, 64_999));
        assert!(cc_par.connected(0, 65_000));
        assert_eq!(cc_par.count(), cc_ser.count());
        assert_eq!(cc_par.isolated(), cc_ser.isolated());
        assert_eq!(cc_par.largest(5), cc_ser.largest(5));
        for sample in [0u32, 15_000, 29_999, 30_000, 59_999, 60_000, 64_999, 65_000, 65_001, 69_999] {
            assert_eq!(cc_par.root_of(sample), cc_ser.root_of(sample));
            assert_eq!(cc_par.size_of(sample), cc_ser.size_of(sample));
        }
    }

    #[test]
    fn components_enforce_allowed_labels_and_edge_predicate_serial_and_parallel() {
        use crate::graph::build_csr_with_hot_cols;
        use crate::hot_cols::EdgePredicate;

        let mut s = Schema::new(0.0);
        let person = s.add_label("Person", false).unwrap();
        let addr = s.add_label("Address", false).unwrap();
        let wire = s.add_edge_type("WIRE", 1.0, false).unwrap();

        // 0(Person) --amt=1000-- 1(Address) --amt=1000-- 2(Person) --amt=50-- 3(Person)
        let edges = vec![(0, 1, wire, None), (1, 2, wire, None), (2, 3, wire, None)];
        let amts = vec![1000.0, 1000.0, 50.0];
        let g = build_csr_with_hot_cols(
            &s,
            4,
            vec![person, addr, person, person],
            &edges,
            None,
            None,
            Some(&amts),
            None,
            None,
        );
        let base_view = g.view(s.all_edge_types_mask(), u32::MAX, Direction::Undirected);

        // Label filter: allow only Person -> breaks bridge through Address node 1!
        let mut only_person = [0u64; 4];
        only_person[(person >> 6) as usize] |= 1u64 << (person & 63);
        let lbl_cc = compute(base_view.with_allowed_labels(only_person));
        assert!(!lbl_cc.connected(0, 1));
        assert!(!lbl_cc.connected(0, 2));
        assert!(lbl_cc.connected(2, 3));
        assert_eq!(lbl_cc.count(), 3);

        // EdgePredicate: min_amount = 500 -> breaks 2--3 (amt=50), keeps 0--1--2 connected.
        let pred = EdgePredicate { min_amount: Some(500.0), ..Default::default() };
        let pred_cc = compute(base_view.with_filter(pred));
        assert!(pred_cc.connected(0, 2));
        assert!(!pred_cc.connected(2, 3));
        assert_eq!(pred_cc.count(), 2);

        // Parallel path (n >= 65_536) with EdgePredicate must match serial exactly.
        let n = 66_000usize;
        let mut big_edges = Vec::with_capacity(n);
        let mut big_amts = Vec::with_capacity(n);
        for i in 0..65_999u32 {
            big_edges.push((i, i + 1, wire, None));
            // Break chain at edge 30_000 -> 30_001 with low amount.
            big_amts.push(if i == 30_000 { 10.0 } else { 1000.0 });
        }
        let big_g =
            build_csr_with_hot_cols(&s, n, vec![person; n], &big_edges, None, None, Some(&big_amts), None, None);
        let big_view = big_g.view(s.all_edge_types_mask(), u32::MAX, Direction::Undirected).with_filter(pred);
        let cc_par = compute(big_view);
        assert!(cc_par.connected(0, 30_000));
        assert!(!cc_par.connected(30_000, 30_001));
        assert!(cc_par.connected(30_001, 65_999));
        assert_eq!(cc_par.count(), 2);
    }

    #[test]
    #[expect(clippy::many_single_char_names, reason = "concise graph test bindings (s, l, n, u, v, m)")]
    fn compute_summary_matches_compute_bit_for_bit_on_random_disconnected_and_large_graphs() {
        let mut s = Schema::new(0.0);
        let l = s.add_label("N", false).unwrap();
        let e0 = s.add_edge_type("E0", 1.0, false).unwrap();
        let e1 = s.add_edge_type("E1", 1.0, false).unwrap();

        // 1. Empty graph.
        let g0 = build_csr(&s, 0, Vec::new(), &[], None);
        assert_eq!(compute_summary(&g0, None, 10), ComponentSummary::default());

        // 2. All-isolated graph (tests size==1 tie-breaking by ascending NodeId).
        let g_iso = build_csr(&s, 20, vec![l; 20], &[], None);
        let full_iso = compute(g_iso.view(s.all_edge_types_mask(), u32::MAX, Direction::Undirected));
        let sum_iso = compute_summary(&g_iso, None, 5);
        assert_eq!(sum_iso.count, full_iso.count());
        assert_eq!(sum_iso.isolated, full_iso.isolated());
        assert_eq!(sum_iso.largest, full_iso.largest(5));
        assert_eq!(sum_iso.largest, vec![(0, 1), (1, 1), (2, 1), (3, 1), (4, 1)]);

        // 3. Deterministic pseudo-random multi-type graph with ties and disconnected clusters.
        let n = 5_000u32;
        let mut state = 0x1234_5678_9abc_def0u64;
        let mut next_u32 = || -> u32 {
            state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (state >> 32) as u32
        };
        let mut edges = Vec::new();
        for _ in 0..4_000 {
            let u = next_u32() % n;
            let v = next_u32() % n;
            let et = if (next_u32() & 1) == 0 { e0 } else { e1 };
            edges.push((u, v, et, None));
        }
        let g_rand = build_csr(&s, n as usize, vec![l; n as usize], &edges, None);
        for mask in [None, Some(1u64 << e0), Some(1u64 << e1)] {
            let m = mask.unwrap_or_else(|| s.all_edge_types_mask());
            let full = compute(g_rand.view(m, u32::MAX, Direction::Undirected));
            for top_k in [0, 1, 5, 25] {
                let sum = compute_summary(&g_rand, mask, top_k);
                assert_eq!(sum.count, full.count(), "count mismatch mask={mask:?} top_k={top_k}");
                assert_eq!(sum.isolated, full.isolated(), "isolated mismatch mask={mask:?} top_k={top_k}");
                assert_eq!(sum.largest, full.largest(top_k), "largest mismatch mask={mask:?} top_k={top_k}");
            }
        }

        // 4. Large parallel Afforest graph (n >= 65_536) with giant + medium + equal-size + isolated.
        let big_n = 70_000usize;
        let mut big_edges = Vec::with_capacity(big_n);
        for i in 0..50_000u32 {
            big_edges.push((i, i + 1, e0, None));
        }
        for i in 55_000..57_000u32 {
            big_edges.push((i, i + 1, e0, None));
        }
        for i in 60_000..62_000u32 {
            big_edges.push((i, i + 1, e0, None));
        }
        let g_big = build_csr(&s, big_n, vec![l; big_n], &big_edges, None);
        let full_big = compute(g_big.view(1u64 << e0, u32::MAX, Direction::Undirected));
        let sum_big = compute_summary(&g_big, Some(1u64 << e0), 10);
        assert_eq!(sum_big.count, full_big.count());
        assert_eq!(sum_big.isolated, full_big.isolated());
        assert_eq!(sum_big.largest, full_big.largest(10));
    }
}
