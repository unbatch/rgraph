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

use crate::graph::{CancelToken, FORWARD, HopFilter, NodeId, TYPE_MASK, View};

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
    pub fn count(&self) -> usize {
        self.root.iter().enumerate().filter(|&(i, &r)| i as NodeId == r).count()
    }

    /// Top `top` largest components as `(representative_node, size)`, sorted descending by size.
    /// Uses a bounded min-heap of size `top` (`O(N log top)`) instead of sorting all roots.
    #[must_use]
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
    pub fn isolated(&self) -> u64 {
        self.root.iter().enumerate().filter(|&(i, &r)| i as NodeId == r && self.size[i] == 1).count() as u64
    }

    /// Memory held by this partition in bytes.
    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        self.root.len() * std::mem::size_of::<NodeId>() + self.size.len() * std::mem::size_of::<u32>()
    }
}

/// Compute weakly connected components over all edges permitted by `gv`'s edge-type mask.
#[must_use]
pub fn compute<F: HopFilter>(gv: View<'_, F>) -> Components {
    compute_with_cancel(gv, CancelToken::none()).unwrap_or_else(|| Components { root: Vec::new(), size: Vec::new() })
}

/// [`compute`] with cooperative cancellation via [`CancelToken`]. Returns `None` if cancelled.
#[must_use]
#[allow(clippy::too_many_lines)]
pub fn compute_with_cancel<F: HopFilter>(gv: View<'_, F>, cancel: CancelToken<'_>) -> Option<Components> {
    let n = gv.node_count();
    if n == 0 {
        return Some(Components { root: Vec::new(), size: Vec::new() });
    }
    if cancel.is_cancelled() {
        return None;
    }

    let g = gv.graph();
    let adj = g.raw_adj();
    let etype = g.raw_etype();
    let allowed_mask = gv.allowed_types();
    let et_count = g.edge_type_count();
    let all_types_mask = if et_count >= 64 { u64::MAX } else { (1u64 << et_count) - 1 };
    let all_allowed = (allowed_mask & all_types_mask) == all_types_mask;

    // Small graphs and WASM targets run fastest single-threaded without thread-spawn overhead.
    #[cfg(target_family = "wasm")]
    {
        compute_serial(gv, adj, etype, allowed_mask, all_allowed, cancel)
    }
    #[cfg(not(target_family = "wasm"))]
    {
        if n < 65_536 {
            return compute_serial(gv, adj, etype, allowed_mask, all_allowed, cancel);
        }
        compute_parallel(gv, adj, etype, allowed_mask, all_allowed, cancel)
    }
}

#[cfg(not(target_family = "wasm"))]
#[allow(clippy::too_many_lines)]
fn compute_parallel<F: HopFilter>(
    gv: View<'_, F>,
    adj: &[NodeId],
    etype: &[u8],
    allowed_mask: u64,
    all_allowed: bool,
    cancel: CancelToken<'_>,
) -> Option<Components> {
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
                s.spawn(move || {
                    for u_idx in start..end {
                        if has_cancel
                            && u_idx.trailing_zeros() >= 16
                            && (cancelled_ref.load(Ordering::Relaxed) || cancel.is_cancelled())
                        {
                            cancelled_ref.store(true, Ordering::Relaxed);
                            return;
                        }
                        let u = u_idx as NodeId;
                        if has_label_filter && !gv_ref.is_label_allowed(g.label(u)) {
                            continue;
                        }
                        let arcs = g.arcs(u);
                        if has_extra_filter {
                            let mut seen = 0usize;
                            for a in arcs {
                                let v = adj[a];
                                if v == u || !gv_ref.hop_allowed(u, v, a, false, false) {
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
            s.spawn(move || {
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
                    if has_label_filter && !gv_ref.is_label_allowed(g.label(u)) {
                        continue;
                    }
                    let arcs = g.arcs(u);
                    if has_extra_filter {
                        for a in arcs {
                            let v = adj[a];
                            if v != u && gv_ref.hop_allowed(u, v, a, false, false) {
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
                    if has_label_filter && !gv.is_label_allowed(g.label(u)) {
                        continue;
                    }
                    for darc in d.delta_arcs(u) {
                        if darc.target != u && (darc.target as usize) < n && gv.delta_hop_allowed(u, darc, false, false)
                        {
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

fn compute_serial<F: HopFilter>(
    gv: View<'_, F>,
    adj: &[NodeId],
    etype: &[u8],
    allowed_mask: u64,
    all_allowed: bool,
    cancel: CancelToken<'_>,
) -> Option<Components> {
    let n = gv.node_count();
    let g = gv.graph();
    let mut parent: Vec<NodeId> = (0..n as NodeId).collect();
    let has_cancel = cancel.is_enabled();
    let delta = gv.delta();
    let has_tombstones = delta.is_some_and(|d| d.deleted_edge_count() > 0);
    let has_label_filter = gv.has_label_filter();
    let has_extra_filter = has_label_filter || !F::IS_NOOP;

    for u in 0..n as NodeId {
        if has_cancel && u.trailing_zeros() >= 12 && cancel.is_cancelled() {
            return None;
        }
        if has_label_filter && !gv.is_label_allowed(g.label(u)) {
            continue;
        }
        let arcs = gv.arcs(u);
        if has_extra_filter {
            for a in arcs {
                let v = adj[a];
                if v != u && gv.hop_allowed(u, v, a, false, false) {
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

    if let Some(d) = delta {
        if has_extra_filter {
            if d.added_edge_count() > 0 {
                for u in 0..n as NodeId {
                    if has_label_filter && !gv.is_label_allowed(g.label(u)) {
                        continue;
                    }
                    for darc in d.delta_arcs(u) {
                        if darc.target != u && (darc.target as usize) < n && gv.delta_hop_allowed(u, darc, false, false)
                        {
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

    let mut size: Vec<u32> = vec![0; n];
    for u in 0..n as NodeId {
        let r = find(&mut parent, u);
        parent[u as usize] = r;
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
        let cc_ser = compute_serial(view, g.raw_adj(), g.raw_etype(), 1u64 << e, true, CancelToken::none())
            .expect("serial components");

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
}
