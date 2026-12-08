//! Hop-constrained weighted shortest-path search with sparse/dense arenas, reverse A*
//! potentials, verified path reconstruction, and cooperative cancellation.
//!
//! # Algorithm
//!
//! Synchronous-round Bellman-Ford over a [`View`]: after round `r` (`1..=max_hops`), every
//! node's label equals the cheapest legal walk from `source` using at most `r` edges within
//! `cost_cap`. Synchronous rounds (reading only the frontier published by round `r - 1`)
//! enforce the exact hop bound without Gauss-Seidel drift.
//!
//! # Performance architecture
//!
//! - **Sparse-to-dense arena**: small queries (`<= 32,768` settled nodes) stay inside an
//!   L1/L2-resident open-addressing table (`SparseSlot`, 16 bytes/slot) and never touch the
//!   dense `9 * N` byte arrays, avoiding dTLB and DRAM misses on 100M+ node graphs. Larger
//!   queries spill automatically into dense `dist`/`level` arrays.
//! - **Overwritten-label history (`superseded`)**: when a later round improves a node that was
//!   already settled earlier, the old `(node, round, dist)` is recorded so verified backward
//!   reconstruction never loses a valid chain.
//! - **Reverse A* [`Potential`]**: a bounded reverse Dijkstra from the target(s) provides an
//!   admissible lower bound `h(v) <= dist*(v -> target)`, pruning branches that cannot beat
//!   `cost_cap` or the current target bound. Supports directed and asymmetric weights.
//! - **Cooperative cancellation**: [`CancelToken`] is checked periodically in hot loops so
//!   timed-out HTTP requests or cancelled batch jobs exit immediately and return their arena.

use std::collections::{BinaryHeap, HashSet};
use std::hash::BuildHasher;

use crate::csr_codec::{self, RowRuns};
use crate::graph::{CancelToken, CsrStorage, FORWARD, Graph, HopFilter, HopRules, NodeId, TYPE_MASK, View, arc_code};
use crate::hash::FastMap;
use crate::schema::{Direction, EdgeTypeId, MAX_EDGE_TYPES};

/// Floating-point tolerance when verifying reconstructed predecessors.
const COST_EPS: f64 = 1e-9;

/// Scale-aware floating-point tolerance so large edge weights (`>= 2^23`, e.g. `1e8`)
/// never lose optimal paths or predecessor verification to ULP rounding.
#[inline]
fn cost_eps(scale: f64) -> f64 {
    COST_EPS.max(scale.abs() * 1e-12)
}

/// Default cap on recorded overwritten labels (64M entries).
pub const DEFAULT_SUPERSEDED_CAP: usize = 1 << 26;

/// Maximum scratch buffer capacity retained between searches (1M entries).
pub const DEFAULT_RETAINED_CAP: usize = 1 << 20;

/// Maximum individually tracked touched nodes before falling back to a full dense clear.
pub const DEFAULT_EVICTED_CAP: usize = 1 << 22;

const EMPTY_SLOT: NodeId = NodeId::MAX;
const SPARSE_INIT_CAP: usize = 256;
const SPARSE_MAX_CAP: usize = 1 << 16;

fn shrink_retained<T>(buffer: &mut Vec<T>, cap: usize) {
    if buffer.capacity() > cap {
        buffer.shrink_to(cap);
    }
}

/// Which nodes may terminate a path (used for endpoint-exempt mass-node rules and last-round pruning).
#[derive(Debug)]
pub enum Terminals<'a, S: BuildHasher = std::collections::hash_map::RandomState> {
    /// Any node may terminate a path (single-source multi-target queries).
    Any,
    /// Only one specific node terminates the path.
    One(NodeId),
    /// Any node in the given set terminates the path (e.g. right side of a cross-product).
    Set(&'a HashSet<NodeId, S>),
}

impl<S: BuildHasher> Clone for Terminals<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S: BuildHasher> Copy for Terminals<'_, S> {}

impl Terminals<'_> {
    /// Convenience constructor for [`Terminals::Any`] with the default hasher type.
    #[must_use]
    pub const fn any() -> Self {
        Self::Any
    }
}

impl<S: BuildHasher> Terminals<'_, S> {
    #[must_use]
    #[inline]
    pub fn may_end(&self, v: NodeId) -> bool {
        match self {
            Self::Any => true,
            Self::One(t) => *t == v,
            Self::Set(set) => set.contains(&v),
        }
    }
}

/// Exclusions for one constrained search (used by Yen's algorithm).
#[derive(Debug, Default, Clone, Copy)]
pub struct Mask<'a> {
    /// Nodes the search may neither enter nor traverse.
    pub banned_nodes: &'a [NodeId],
    /// First hops `(neighbor, edge_type, forward)` leaving `source` that are forbidden.
    pub banned_first_hops: &'a [(NodeId, EdgeTypeId, bool)],
    /// Set to `true` when `source` is an intermediate spur node (e.g. Yen's algorithm at `i > 0`)
    /// so `source` is NOT granted endpoint exemption under `mass_limits`.
    pub source_is_spur: bool,
}

impl Mask<'_> {
    #[must_use]
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.banned_nodes.is_empty() && self.banned_first_hops.is_empty() && !self.source_is_spur
    }

    #[must_use]
    #[inline]
    pub fn bans_node(&self, v: NodeId) -> bool {
        !self.banned_nodes.is_empty() && self.banned_nodes.contains(&v)
    }

    #[must_use]
    #[inline]
    pub fn bans_first_hop(&self, v: NodeId, t: EdgeTypeId, forward: bool) -> bool {
        !self.banned_first_hops.is_empty() && self.banned_first_hops.contains(&(v, t, forward))
    }
}

/// One hop along a reconstructed path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hop {
    pub from: NodeId,
    pub to: NodeId,
    pub edge_type: EdgeTypeId,
    /// `true` if this hop followed the edge's stored direction (`from -> to`), `false` if reversed.
    pub forward: bool,
}

/// A reconstructed path (`nodes.len() == hops.len() + 1`).
#[derive(Debug, Clone, PartialEq)]
pub struct Path {
    pub nodes: Vec<NodeId>,
    pub hops: Vec<Hop>,
    pub cost: f64,
}

impl Path {
    /// Number of edges (hops) in this path.
    #[must_use]
    pub fn len(&self) -> usize {
        self.hops.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.hops.is_empty()
    }

    /// Reverse this path (valid when the graph view is undirected and symmetric).
    #[must_use]
    pub fn reversed(&self) -> Self {
        Self {
            nodes: self.nodes.iter().rev().copied().collect(),
            hops: self
                .hops
                .iter()
                .rev()
                .map(|h| Hop { from: h.to, to: h.from, edge_type: h.edge_type, forward: !h.forward })
                .collect(),
            cost: self.cost,
        }
    }
}

/// Work counters for one search.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct SearchStats {
    /// Distinct nodes settled during the search (including `source`).
    pub settled: u64,
    /// Successful/evaluated arc relaxations.
    pub relaxed: u64,
    /// Number of Bellman-Ford rounds executed.
    pub rounds: u8,
    /// `true` if the search stopped early due to [`CancelToken`].
    pub cancelled: bool,
    /// `true` if the search stopped early because it exceeded the sparse table ceiling while
    /// dense spilling was disabled ([`Searcher::set_allow_dense_spill`]).
    pub spilled_blocked: bool,
    /// `true` if the search stopped early due to an internal expansion or slab budget cap
    /// (e.g., temporal A\* / Pareto label cap).
    pub budget_exhausted: bool,
}

/// Cumulative edge-type bitmasks sorted by base weight for one traversal orientation.
#[derive(Clone, Copy)]
struct OrientedThresholds {
    entries: [(f64, u64); MAX_EDGE_TYPES],
    len: usize,
    min_weight: f64,
    max_weight: f64,
    all_mask: u64,
    has_explicit_weights: bool,
    min_explicit_weight: f64,
}

impl OrientedThresholds {
    fn build(g: &Graph, allowed_types: u64, forward: bool, delta_min_explicit: f64) -> Self {
        let count = g.edge_type_count();
        let mut pairs = [(0.0f64, 0u8); MAX_EDGE_TYPES];
        let mut n = 0usize;
        for t in 0..count {
            if (allowed_types & (1u64 << t)) != 0 {
                pairs[n] = (g.base_weight(t as u8, forward), t as u8);
                n += 1;
            }
        }
        pairs[..n].sort_unstable_by(|a, b| a.0.total_cmp(&b.0));

        let mut entries = [(0.0f64, 0u64); MAX_EDGE_TYPES];
        let mut len = 0usize;
        let mut mask = 0u64;
        for &(base, t) in &pairs[..n] {
            mask |= 1u64 << t;
            if len > 0 && entries[len - 1].0.to_bits() == base.to_bits() {
                entries[len - 1].1 = mask;
            } else {
                entries[len] = (base, mask);
                len += 1;
            }
        }
        let min_weight = if len > 0 { entries[0].0 } else { f64::INFINITY };
        let max_weight = if len > 0 { entries[len - 1].0 } else { 0.0 };
        Self {
            entries,
            len,
            min_weight,
            max_weight,
            all_mask: mask,
            has_explicit_weights: g.has_explicit_weights() || delta_min_explicit.is_finite(),
            min_explicit_weight: g.min_explicit_weight().min(delta_min_explicit),
        }
    }

    #[inline]
    fn mask_for(&self, rem: f64) -> u64 {
        if self.all_mask == 0 {
            return 0;
        }
        if self.has_explicit_weights {
            let floor = self.min_weight.min(self.min_explicit_weight);
            return if rem < floor { 0 } else { self.all_mask };
        }
        if rem >= self.max_weight {
            return self.all_mask;
        }
        if rem < self.min_weight {
            return 0;
        }
        let mut i = self.len;
        while i > 0 {
            i -= 1;
            if self.entries[i].0 <= rem {
                return self.entries[i].1;
            }
        }
        0
    }
}

/// Pair of weight thresholds for reverse (`index 0`) and forward (`index 1`) CSR arcs.
#[derive(Clone, Copy)]
struct TypeThresholds {
    /// `[0]` = stored reverse arcs (`FORWARD == 0`), `[1]` = stored forward arcs (`FORWARD != 0`).
    by_dir: [OrientedThresholds; 2],
}

impl TypeThresholds {
    fn for_view<F: HopFilter>(gv: View<'_, F>) -> Self {
        let g = gv.graph();
        let allowed = gv.allowed_types();
        let dir_mask = g.directed_mask();
        let delta_min = gv.delta().map_or(f64::INFINITY, crate::delta::DeltaOverlay::min_explicit_weight);
        let (rev_allowed, fwd_allowed) = match gv.direction() {
            Direction::Undirected => (allowed, allowed),
            Direction::Outgoing => (0, allowed),
            Direction::Incoming => (allowed, 0),
            Direction::Schema => (allowed & !dir_mask, allowed),
            Direction::SchemaReverse => (allowed, allowed & !dir_mask),
        };
        Self {
            by_dir: [
                OrientedThresholds::build(g, rev_allowed, false, delta_min),
                OrientedThresholds::build(g, fwd_allowed, true, delta_min),
            ],
        }
    }

    /// Thresholds for traversing arcs in reverse (where stored arc `v -> u` represents forward `u -> v`).
    fn for_reverse_view<F: HopFilter>(gv: View<'_, F>) -> Self {
        let g = gv.graph();
        let rev_view = gv.reversed_direction();
        let allowed = rev_view.allowed_types();
        let dir_mask = g.directed_mask();
        let delta_min = gv.delta().map_or(f64::INFINITY, crate::delta::DeltaOverlay::min_explicit_weight);
        // Forward traversal uses code_uv = code_vu ^ FORWARD:
        // - stored rev arc (idx 0) corresponds to forward traversal being `fwd`
        // - stored fwd arc (idx 1) corresponds to forward traversal being `rev`
        let (stored_rev_allowed, stored_fwd_allowed) = match rev_view.direction() {
            Direction::Undirected => (allowed, allowed),
            Direction::Incoming => (allowed, 0),
            Direction::Outgoing => (0, allowed),
            Direction::SchemaReverse => (allowed, allowed & !dir_mask),
            Direction::Schema => (allowed & !dir_mask, allowed),
        };
        Self {
            by_dir: [
                OrientedThresholds::build(g, stored_rev_allowed, true, delta_min),
                OrientedThresholds::build(g, stored_fwd_allowed, false, delta_min),
            ],
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        (self.by_dir[0].all_mask | self.by_dir[1].all_mask) == 0
    }

    #[inline]
    fn masks_for(&self, rem: f64) -> ([u64; 2], bool) {
        let m0 = self.by_dir[0].mask_for(rem);
        let m1 = self.by_dir[1].mask_for(rem);
        let capped = m0 != self.by_dir[0].all_mask || m1 != self.by_dir[1].all_mask;
        ([m0, m1], capped)
    }
}

#[derive(Clone, Copy, PartialEq)]
struct MinDistF32(f32);

impl Eq for MinDistF32 {}

impl PartialOrd for MinDistF32 {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for MinDistF32 {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other.0.total_cmp(&self.0)
    }
}

/// Compact 8-byte open-addressing slot for [`Potential`].
/// Distances are rounded down to `f32` via `next_down()` so `f64::from(dist)` remains a
/// strictly admissible lower bound while halving L2/L3 cache footprint.
#[derive(Debug, Clone, Copy)]
struct PotSlot {
    node: NodeId,
    dist: f32,
}

impl PotSlot {
    const EMPTY: Self = Self { node: EMPTY_SLOT, dist: f32::INFINITY };
}

#[inline]
fn f64_to_f32_floor(v: f64) -> f32 {
    if v <= 0.0 {
        return 0.0;
    }
    let f = v as f32;
    if f64::from(f) > v { f.next_down() } else { f }
}

#[inline]
fn pot_get(table: &[PotSlot], mask: usize, node: NodeId) -> Option<f32> {
    let mut idx = sparse_hash(node) & mask;
    loop {
        let slot = table[idx];
        if slot.node == node {
            return Some(slot.dist);
        }
        if slot.node == EMPTY_SLOT {
            return None;
        }
        idx = (idx + 1) & mask;
    }
}

#[cold]
fn pot_grow(table: &mut Vec<PotSlot>, cap: &mut usize, mask: &mut usize) {
    let new_cap = *cap * 2;
    let new_mask = new_cap - 1;
    let mut new_table = vec![PotSlot::EMPTY; new_cap];
    for slot in table.iter().copied() {
        if slot.node != EMPTY_SLOT {
            let mut idx = sparse_hash(slot.node) & new_mask;
            while new_table[idx].node != EMPTY_SLOT {
                idx = (idx + 1) & new_mask;
            }
            new_table[idx] = slot;
        }
    }
    *table = new_table;
    *cap = new_cap;
    *mask = new_mask;
}

#[inline]
fn pot_relax(
    table: &mut Vec<PotSlot>,
    cap: &mut usize,
    mask: &mut usize,
    len: &mut usize,
    heap: &mut BinaryHeap<(MinDistF32, NodeId)>,
    w: NodeId,
    nc_f32: f32,
) {
    let mut idx = sparse_hash(w) & *mask;
    loop {
        let slot = table[idx];
        if slot.node == w {
            if nc_f32 < slot.dist {
                table[idx].dist = nc_f32;
                heap.push((MinDistF32(nc_f32), w));
            }
            return;
        }
        if slot.node == EMPTY_SLOT {
            table[idx] = PotSlot { node: w, dist: nc_f32 };
            *len += 1;
            heap.push((MinDistF32(nc_f32), w));
            if *len * 2 >= *cap {
                pot_grow(table, cap, mask);
            }
            return;
        }
        idx = (idx + 1) & *mask;
    }
}

/// Admissible reverse A* potential built via bounded reverse Dijkstra from target node(s).
///
/// For any non-source node `v`, `lower_bound(v) <= dist*(v -> targets)` under the same [`View`],
/// pruning forward search branches that cannot meet `cost_cap` or the current target bound.
#[derive(Debug)]
pub struct Potential {
    table: Box<[PotSlot]>,
    mask: usize,
    radius: f64,
    pub settled: u64,
    pub relaxed: u64,
}

impl Potential {
    /// Build a reverse potential from `targets` within `max_radius`, bounding work by
    /// `max_settled` nodes and `max_arcs` scanned arcs.
    #[must_use]
    pub fn build<F: HopFilter>(
        gv: View<'_, F>,
        targets: &[NodeId],
        max_radius: f64,
        max_settled: usize,
        max_arcs: usize,
    ) -> Option<Self> {
        Self::build_with_cancel(gv, targets, max_radius, max_settled, max_arcs, CancelToken::none())
    }

    /// [`Self::build`] with cooperative cancellation.
    #[must_use]
    #[allow(clippy::too_many_lines)]
    pub fn build_with_cancel<F: HopFilter>(
        gv: View<'_, F>,
        targets: &[NodeId],
        max_radius: f64,
        max_settled: usize,
        max_arcs: usize,
        cancel: CancelToken<'_>,
    ) -> Option<Self> {
        if targets.is_empty() || !max_radius.is_finite() || max_radius <= 0.0 || max_settled == 0 || max_arcs == 0 {
            return None;
        }
        let thresholds = TypeThresholds::for_reverse_view(gv);
        if thresholds.is_empty() {
            return None;
        }

        let mut cap = targets.len().saturating_mul(4).max(64).next_power_of_two();
        let mut mask = cap - 1;
        let mut table: Vec<PotSlot> = vec![PotSlot::EMPTY; cap];
        let mut len = 0usize;
        let mut heap: BinaryHeap<(MinDistF32, NodeId)> = BinaryHeap::with_capacity(targets.len().max(64));
        let mut target_arcs = 0usize;
        let node_count = gv.node_count();
        for &t in targets {
            if (t as usize) >= node_count {
                continue;
            }
            if pot_get(&table, mask, t).is_none() {
                let d_len = gv.delta().map_or(0, |d| d.delta_arcs(t).len());
                target_arcs = target_arcs.saturating_add(gv.row_arc_count(t) + d_len);
                if target_arcs > max_arcs {
                    return None;
                }
                let mut idx = sparse_hash(t) & mask;
                while table[idx].node != EMPTY_SLOT {
                    idx = (idx + 1) & mask;
                }
                table[idx] = PotSlot { node: t, dist: 0.0 };
                len += 1;
                if len * 2 >= cap {
                    pot_grow(&mut table, &mut cap, &mut mask);
                }
                heap.push((MinDistF32(0.0), t));
            }
        }
        if len == 0 || len > max_settled {
            return None;
        }

        let g = gv.graph();
        let eff_base = g.eff_base();
        let has_penalties = g.has_penalties();
        let endpoint_pen_both_mask = g.endpoint_pen_both_mask();
        let endpoint_pen_any_mask = g.endpoint_pen_any_mask();
        let has_endpoint_penalties = has_penalties && endpoint_pen_any_mask != 0;
        let has_explicit_weights = g.has_explicit_weights();
        let has_label_filter = gv.has_label_filter();
        let hub_threshold = gv.hub_threshold();
        let rules = gv.rules();
        let limited_mask = rules.map_or(0, |r| r.limited_mask);
        let is_sorted_csr = g.is_sorted_csr();
        let pot_fast = gv.delta().is_none() && !has_explicit_weights && !has_label_filter && F::IS_NOOP;
        let has_cancel = cancel.is_enabled();
        let max_radius_eps = cost_eps(max_radius);
        let mut settled: usize = 0;
        let mut scanned_arcs: usize = 0;
        let mut relaxed: u64 = 0;
        let mut skipped_cap = false;
        let mut radius = max_radius;
        let mut stopped_early = false;
        let mut ops = 0u64;

        while let Some((MinDistF32(d_f32), u)) = heap.pop() {
            if has_cancel {
                ops += 1;
                if ops.trailing_zeros() >= 8 && cancel.is_cancelled() {
                    return None;
                }
            }
            let d = f64::from(d_f32);
            if d > max_radius {
                skipped_cap = true;
                break;
            }
            if pot_get(&table, mask, u).is_none_or(|best| d_f32 > best) {
                continue;
            }
            let at_target = d_f32 == 0.0;
            if !at_target && gv.is_hub(u) {
                continue;
            }
            let row_arc_len = g.row_arc_count(u);
            let delta_arcs = gv.delta().map_or(&[][..], |d| d.delta_arcs(u));
            if settled >= max_settled || scanned_arcs + row_arc_len + delta_arcs.len() > max_arcs {
                radius = d;
                stopped_early = true;
                break;
            }
            settled += 1;
            scanned_arcs += row_arc_len + delta_arcs.len();

            let u_pen_f32 = if has_penalties { g.penalty(u) } else { 0.0 };
            let rem = max_radius - d - f64::from(u_pen_f32) + max_radius_eps;
            let (mut masks, mut capped_any) = thresholds.masks_for(rem);
            skipped_cap |= capped_any;
            if let Some(r) = rules {
                let rev_blocked = r.rev_blocked_mask(g.degree(u), at_target && r.exempt_endpoints);
                if (masks[0] & rev_blocked) != 0 {
                    masks[0] &= !rev_blocked;
                    capped_any = true;
                }
            }
            let u_biz_pen = if has_endpoint_penalties {
                let bp = if u_pen_f32 > 0.0 { u_pen_f32 } else { g.penalty_of_degree(g.degree(u)) };
                if bp > u_pen_f32 && !has_explicit_weights && gv.delta().is_none() {
                    let rem_biz = max_radius - d - f64::from(bp) + max_radius_eps;
                    let mut m0 = masks[0] & endpoint_pen_any_mask;
                    while m0 != 0 {
                        let t = m0.trailing_zeros() as usize;
                        m0 &= m0 - 1;
                        if eff_base[1][t] > rem_biz {
                            masks[0] &= !(1u64 << t);
                            skipped_cap = true;
                            capped_any = true;
                        }
                    }
                    let mut m1 = masks[1] & endpoint_pen_both_mask;
                    while m1 != 0 {
                        let t = m1.trailing_zeros() as usize;
                        m1 &= m1 - 1;
                        if eff_base[0][t] > rem_biz {
                            masks[1] &= !(1u64 << t);
                            skipped_cap = true;
                            capped_any = true;
                        }
                    }
                }
                bp
            } else {
                u_pen_f32
            };
            if (masks[0] | masks[1]) == 0 {
                continue;
            }

            match g.csr_storage() {
                CsrStorage::Flat { off, adj, etype } => {
                    let arcs = off.arcs(u);
                    let adj_row = &adj[arcs.start..arcs.end];
                    let etype_row = &etype[arcs.start..arcs.end];

                    if pot_fast {
                        let use_sorted_codes = is_sorted_csr
                            && arcs.len() >= 64
                            && (capped_any || (masks[0].count_ones() + masks[1].count_ones()) <= 4);
                        if use_sorted_codes {
                            for (is_fwd, &dir_mask) in masks.iter().enumerate() {
                                let mut m = dir_mask;
                                while m != 0 {
                                    let t = m.trailing_zeros() as usize;
                                    m &= m - 1;
                                    let code = arc_code(t as EdgeTypeId, is_fwd != 0);
                                    let sub = g.arcs_of_code(u, code);
                                    if sub.is_empty() {
                                        continue;
                                    }
                                    let bit = 1u64 << t;
                                    let base_w = eff_base[is_fwd ^ 1][t];
                                    let is_ep = has_endpoint_penalties && (endpoint_pen_any_mask & bit) != 0;
                                    let is_both = is_ep && (endpoint_pen_both_mask & bit) != 0;
                                    let penalize_u = is_both || (is_ep && is_fwd == 0);
                                    let penalize_w = is_both || (is_ep && is_fwd != 0);
                                    let u_eff = if penalize_u { u_biz_pen } else { u_pen_f32 };
                                    if d + (base_w + f64::from(u_eff)) > max_radius {
                                        skipped_cap = true;
                                        continue;
                                    }
                                    let w_deg_cap = if is_fwd != 0 && (limited_mask & bit) != 0 {
                                        hub_threshold.min(rules.unwrap().limit[t])
                                    } else {
                                        hub_threshold
                                    };
                                    for &w in &adj[sub.start..sub.end] {
                                        if w == u {
                                            continue;
                                        }
                                        let mut w_deg_cached = u32::MAX;
                                        let pen = if has_penalties {
                                            let w_pen = g.penalty(w);
                                            if penalize_w && w_pen <= 0.0 {
                                                let deg = g.degree(w);
                                                w_deg_cached = deg;
                                                f64::from(u_eff.max(g.penalty_of_degree(deg)))
                                            } else {
                                                f64::from(u_eff.max(w_pen))
                                            }
                                        } else {
                                            0.0
                                        };
                                        let nc = d + (base_w + pen);
                                        if nc > max_radius {
                                            skipped_cap = true;
                                            continue;
                                        }
                                        if w_deg_cap != u32::MAX {
                                            let w_deg =
                                                if w_deg_cached == u32::MAX { g.degree(w) } else { w_deg_cached };
                                            if w_deg > w_deg_cap {
                                                continue;
                                            }
                                        }
                                        relaxed += 1;
                                        pot_relax(
                                            &mut table,
                                            &mut cap,
                                            &mut mask,
                                            &mut len,
                                            &mut heap,
                                            w,
                                            f64_to_f32_floor(nc),
                                        );
                                    }
                                }
                            }
                        } else {
                            for idx in 0..etype_row.len() {
                                let code = etype_row[idx];
                                let t = (code & TYPE_MASK) as usize;
                                let is_fwd = (code >> 7) as usize;
                                let bit = 1u64 << t;
                                if (masks[is_fwd] & bit) == 0 {
                                    continue;
                                }
                                let w = adj_row[idx];
                                if w == u {
                                    continue;
                                }
                                let mut w_deg_cached = u32::MAX;
                                let pen = if has_penalties {
                                    let w_pen = g.penalty(w);
                                    if !has_endpoint_penalties || (endpoint_pen_any_mask & bit) == 0 {
                                        f64::from(u_pen_f32.max(w_pen))
                                    } else {
                                        let is_both = (endpoint_pen_both_mask & bit) != 0;
                                        let u_eff = if is_both || is_fwd == 0 { u_biz_pen } else { u_pen_f32 };
                                        if (is_both || is_fwd != 0) && w_pen <= 0.0 {
                                            let deg = g.degree(w);
                                            w_deg_cached = deg;
                                            f64::from(u_eff.max(g.penalty_of_degree(deg)))
                                        } else {
                                            f64::from(u_eff.max(w_pen))
                                        }
                                    }
                                } else {
                                    0.0
                                };
                                let nc = d + (eff_base[is_fwd ^ 1][t] + pen);
                                if nc > max_radius {
                                    skipped_cap = true;
                                    continue;
                                }
                                let w_deg_cap = if is_fwd != 0 && (limited_mask & bit) != 0 {
                                    hub_threshold.min(rules.unwrap().limit[t])
                                } else {
                                    hub_threshold
                                };
                                if w_deg_cap != u32::MAX {
                                    let w_deg = if w_deg_cached == u32::MAX { g.degree(w) } else { w_deg_cached };
                                    if w_deg > w_deg_cap {
                                        continue;
                                    }
                                }
                                relaxed += 1;
                                pot_relax(
                                    &mut table,
                                    &mut cap,
                                    &mut mask,
                                    &mut len,
                                    &mut heap,
                                    w,
                                    f64_to_f32_floor(nc),
                                );
                            }
                        }
                        continue;
                    }

                    // General slow path: explicit weights, delta overlay, label filter, or custom HopFilter.
                    for idx in 0..etype_row.len() {
                        let code = etype_row[idx];
                        let t = (code & TYPE_MASK) as usize;
                        let is_fwd = (code >> 7) as usize;
                        let bit = 1u64 << t;
                        if (masks[is_fwd] & bit) == 0 {
                            continue;
                        }
                        let w = adj_row[idx];
                        if w == u {
                            continue;
                        }
                        if let Some(delta) = gv.delta()
                            && delta.is_base_arc_deleted(w, u, t as EdgeTypeId, is_fwd == 0)
                        {
                            continue;
                        }
                        let weight = if has_explicit_weights {
                            gv.reverse_arc_weight_decoded(u, w, code, arcs.start + idx)
                        } else {
                            let pen = if has_penalties {
                                if has_endpoint_penalties {
                                    f64::from(g.hop_penalty(u, w, t, is_fwd != 0, u_pen_f32, u_biz_pen))
                                } else {
                                    f64::from(u_pen_f32.max(g.penalty(w)))
                                }
                            } else {
                                0.0
                            };
                            eff_base[is_fwd ^ 1][t] + pen
                        };
                        let nc = d + weight;
                        if nc > max_radius {
                            skipped_cap = true;
                            continue;
                        }
                        if has_label_filter && !gv.is_label_allowed(g.label(w)) {
                            continue;
                        }
                        let w_deg_cap = if is_fwd != 0 && (limited_mask & bit) != 0 {
                            hub_threshold.min(rules.unwrap().limit[t])
                        } else {
                            hub_threshold
                        };
                        if w_deg_cap != u32::MAX && g.degree(w) > w_deg_cap {
                            continue;
                        }
                        relaxed += 1;
                        pot_relax(&mut table, &mut cap, &mut mask, &mut len, &mut heap, w, f64_to_f32_floor(nc));
                    }
                }
                CsrStorage::Compressed { byte_off, data, arc_off, .. } => {
                    let row_range = byte_off.arcs(u);
                    let arc_base = arc_off.as_ref().map_or(0, |ao| ao.get(u as usize) as usize);
                    for run in RowRuns::new(&data[row_range]) {
                        let code = run.code;
                        let t = (code & TYPE_MASK) as usize;
                        let is_fwd = (code >> 7) as usize;
                        let bit = 1u64 << t;
                        if (masks[is_fwd] & bit) == 0 {
                            continue;
                        }
                        let base_w = eff_base[is_fwd ^ 1][t];
                        let is_ep = has_endpoint_penalties && (endpoint_pen_any_mask & bit) != 0;
                        let is_both = is_ep && (endpoint_pen_both_mask & bit) != 0;
                        let penalize_u = is_both || (is_ep && is_fwd == 0);
                        let penalize_w = is_both || (is_ep && is_fwd != 0);
                        let u_eff = if penalize_u { u_biz_pen } else { u_pen_f32 };
                        if pot_fast && d + (base_w + f64::from(u_eff)) > max_radius {
                            skipped_cap = true;
                            continue;
                        }
                        let w_deg_cap = if is_fwd != 0 && (limited_mask & bit) != 0 {
                            hub_threshold.min(rules.unwrap().limit[t])
                        } else {
                            hub_threshold
                        };
                        let run_arc_base = arc_base + run.arc_offset;
                        csr_codec::decode_run_batches(run.delta_payload, run.run_len, |batch, rel_start| {
                            for (k, &w) in batch.iter().enumerate() {
                                if w == u {
                                    continue;
                                }
                                if !pot_fast
                                    && let Some(delta) = gv.delta()
                                    && delta.is_base_arc_deleted(w, u, t as EdgeTypeId, is_fwd == 0)
                                {
                                    continue;
                                }
                                let mut w_deg_cached = u32::MAX;
                                let weight = if has_explicit_weights {
                                    gv.reverse_arc_weight_decoded(u, w, code, run_arc_base + rel_start + k)
                                } else {
                                    let pen = if has_penalties {
                                        let w_pen = g.penalty(w);
                                        if penalize_w && w_pen <= 0.0 {
                                            let deg = g.degree(w);
                                            w_deg_cached = deg;
                                            f64::from(u_eff.max(g.penalty_of_degree(deg)))
                                        } else {
                                            f64::from(u_eff.max(w_pen))
                                        }
                                    } else {
                                        0.0
                                    };
                                    base_w + pen
                                };
                                let nc = d + weight;
                                if nc > max_radius {
                                    skipped_cap = true;
                                    continue;
                                }
                                if has_label_filter && !gv.is_label_allowed(g.label(w)) {
                                    continue;
                                }
                                if w_deg_cap != u32::MAX {
                                    let w_deg = if w_deg_cached == u32::MAX { g.degree(w) } else { w_deg_cached };
                                    if w_deg > w_deg_cap {
                                        continue;
                                    }
                                }
                                relaxed += 1;
                                pot_relax(
                                    &mut table,
                                    &mut cap,
                                    &mut mask,
                                    &mut len,
                                    &mut heap,
                                    w,
                                    f64_to_f32_floor(nc),
                                );
                            }
                            true
                        });
                    }
                    if pot_fast {
                        continue;
                    }
                }
            }

            for darc in delta_arcs {
                let code = darc.code;
                let t = (code & TYPE_MASK) as usize;
                let is_fwd = (code >> 7) as usize;
                let bit = 1u64 << t;
                if (masks[is_fwd] & bit) == 0 {
                    continue;
                }
                let w = darc.target;
                if w == u || (w as usize) >= node_count {
                    continue;
                }
                let nc = d + gv.reverse_delta_arc_weight(u, darc);
                if nc > max_radius {
                    skipped_cap = true;
                    continue;
                }
                if has_label_filter && !gv.is_label_allowed(g.label(w)) {
                    continue;
                }
                let w_deg_cap = if is_fwd != 0 && (limited_mask & bit) != 0 {
                    hub_threshold.min(rules.unwrap().limit[t])
                } else {
                    hub_threshold
                };
                if w_deg_cap != u32::MAX && g.degree(w) > w_deg_cap {
                    continue;
                }
                relaxed += 1;
                pot_relax(&mut table, &mut cap, &mut mask, &mut len, &mut heap, w, f64_to_f32_floor(nc));
            }
        }

        if !stopped_early && !skipped_cap {
            radius = f64::INFINITY;
        }
        if radius <= 0.0 {
            return None;
        }

        Some(Self { table: table.into_boxed_slice(), mask, radius, settled: settled as u64, relaxed })
    }

    /// Admissible lower bound on cost from non-source node `v` to any target.
    #[must_use]
    #[inline]
    pub fn lower_bound(&self, v: NodeId) -> f64 {
        let mut idx = sparse_hash(v) & self.mask;
        loop {
            let slot = self.table[idx];
            if slot.node == v {
                return f64::from(slot.dist).min(self.radius);
            }
            if slot.node == EMPTY_SLOT {
                return self.radius;
            }
            idx = (idx + 1) & self.mask;
        }
    }

    /// Radius within which distances are exact.
    #[must_use]
    #[inline]
    pub fn radius(&self) -> f64 {
        self.radius
    }
}

#[derive(Clone, Copy)]
struct SparseSlot {
    node: NodeId,
    level: u8,
    dist: f64,
}

impl SparseSlot {
    const EMPTY: Self = Self { node: EMPTY_SLOT, level: 0, dist: f64::INFINITY };
}

#[inline]
fn sparse_hash(node: NodeId) -> usize {
    ((u64::from(node).wrapping_mul(0x517c_c1b7_2722_0a95)) >> 32) as usize
}

const PAGE_SHIFT: u32 = 8;
const PAGE_SIZE: usize = 1 << PAGE_SHIFT;
const PAGE_MASK: usize = PAGE_SIZE - 1;
const UNALLOC_PAGE: u32 = u32::MAX;

/// One 256-node page (`2,304 B = 2.25 KiB`) in the 2-level paged dense arena.
struct DensePage {
    dist: [f64; PAGE_SIZE],
    level: [u8; PAGE_SIZE],
}

impl DensePage {
    #[inline]
    fn new_boxed() -> Box<Self> {
        Box::new(Self { dist: [f64::INFINITY; PAGE_SIZE], level: [0; PAGE_SIZE] })
    }
}

/// Read-only context hoisted once per search for [`Searcher::relax_row_fast`].
struct FastSearchCtx<'a, S: BuildHasher> {
    g: &'a Graph,
    eff_base: &'a [[f64; MAX_EDGE_TYPES]; 2],
    has_penalties: bool,
    has_endpoint_penalties: bool,
    endpoint_pen_both_mask: u64,
    endpoint_pen_any_mask: u64,
    is_sorted_csr: bool,
    rules: Option<&'a HopRules>,
    terminals: Terminals<'a, S>,
    potential: Option<&'a Potential>,
    pot_radius: f64,
    cost_cap: f64,
    cost_cap_plus_eps: f64,
    target: NodeId,
    cancel: CancelToken<'a>,
    has_cancel: bool,
}

/// Reusable search arena with a 2-level paged dense layout (`256` nodes / `2.25 KiB` per page,
/// lazily allocated only when a query spills past sparse mode).
///
/// Allocate one per worker thread / pool slot and reuse across queries.
pub struct Searcher {
    n: usize,
    /// Directory mapping `page_idx = node >> 8` to an index in `page_pool` (`UNALLOC_PAGE` = absent).
    page_dir: Vec<u32>,
    /// Allocated 256-node dense pages (`page_pool[0..dirty_pages.len()]` are active in the current search).
    #[allow(clippy::vec_box)]
    page_pool: Vec<Box<DensePage>>,
    /// `page_idx` values dirtied in the current search (`dirty_pages[pool_idx] == page_idx`).
    dirty_pages: Vec<u32>,
    /// Upper bound on total dense memory (`page_dir + page_pool`), defaulting to `usize::MAX`.
    max_dense_bytes: usize,
    sparse: Vec<SparseSlot>,
    rehash_buf: Vec<SparseSlot>,
    sparse_active_cap: usize,
    sparse_len: usize,
    sparse_max_cap: usize,
    allow_dense_spill: bool,
    spill_blocked: bool,
    frontier: Vec<(NodeId, f64)>,
    next: Vec<NodeId>,
    retained_cap: usize,
    superseded: Vec<(NodeId, u8, f64)>,
    superseded_cap: usize,
    history_complete: bool,
    superseded_sorted: bool,
    /// Best cost/round reached exclusively via endpoint-exempt terminal hops (not relayable).
    terminal_best: FastMap<NodeId, (f64, u8)>,
    fallbacks: u64,
    source: NodeId,
}

impl std::fmt::Debug for Searcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Searcher")
            .field("capacity", &self.n)
            .field("dense_allocated", &self.dense_allocated())
            .field("dense_pages", &self.page_pool.len())
            .field("frontier", &self.frontier.len())
            .field("sparse_mode", &(self.sparse_active_cap > 0))
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

impl Searcher {
    /// Allocate a search arena sized for a graph with `node_count` nodes.
    ///
    /// Dense page directory and `2.25 KiB` pages are allocated lazily on first dense spill so
    /// sparse local queries stay in O(settled) memory.
    #[must_use]
    pub fn new(node_count: usize) -> Self {
        Self {
            n: node_count,
            page_dir: Vec::new(),
            page_pool: Vec::new(),
            dirty_pages: Vec::new(),
            max_dense_bytes: usize::MAX,
            sparse: Vec::new(),
            rehash_buf: Vec::new(),
            sparse_active_cap: 0,
            sparse_len: 0,
            sparse_max_cap: SPARSE_MAX_CAP,
            allow_dense_spill: true,
            spill_blocked: false,
            frontier: Vec::new(),
            next: Vec::new(),
            retained_cap: DEFAULT_RETAINED_CAP,
            superseded: Vec::new(),
            superseded_cap: DEFAULT_SUPERSEDED_CAP,
            history_complete: true,
            superseded_sorted: false,
            terminal_best: FastMap::default(),
            fallbacks: 0,
            source: NodeId::MAX,
        }
    }

    /// Worst-case fixed dense bytes per arena (`9 * node_count`) used for capacity planning.
    #[must_use]
    pub const fn fixed_bytes(node_count: usize) -> usize {
        node_count.saturating_mul(std::mem::size_of::<f64>() + std::mem::size_of::<u8>())
    }

    /// Conservative worst-case bytes for a sparse-only arena serving a graph of `node_count` nodes.
    #[must_use]
    pub const fn sparse_bytes_for(node_count: usize) -> usize {
        let cap = if node_count == 0 {
            16
        } else {
            let doubled = match node_count.checked_next_power_of_two() {
                Some(p) => p.saturating_mul(2),
                None => SPARSE_MAX_CAP,
            };
            if doubled < 16 {
                16
            } else if doubled > SPARSE_MAX_CAP {
                SPARSE_MAX_CAP
            } else {
                doubled
            }
        };
        cap * std::mem::size_of::<SparseSlot>() * 2
    }

    /// Control whether this arena may spill from its L2-resident sparse table into paged dense
    /// storage. When `false`, any search that would exceed `sparse_max_cap` aborts immediately with
    /// [`SearchStats::spilled_blocked`] set to `true` and allocates zero dense memory.
    pub fn set_allow_dense_spill(&mut self, allow: bool) {
        self.allow_dense_spill = allow;
    }

    /// Returns `true` if this arena is permitted to spill into paged dense storage.
    #[must_use]
    pub const fn allow_dense_spill(&self) -> bool {
        self.allow_dense_spill
    }

    /// Bound total dense arena memory (`page_dir + page_pool`) in bytes.
    ///
    /// When a spill or dense relaxation would exceed `max_bytes`, the search aborts cleanly with
    /// [`SearchStats::spilled_blocked`] set to `true`. Defaults to `usize::MAX`.
    /// Any idle dense pages exceeding the new budget are released immediately (active search
    /// pages are retained until the next `reset()` / `release()`).
    pub fn set_max_dense_bytes(&mut self, max_bytes: usize) {
        self.max_dense_bytes = max_bytes;
        self.trim_dense_to_budget();
    }

    fn trim_dense_to_budget(&mut self) {
        if self.max_dense_bytes == usize::MAX {
            return;
        }
        let dir_bytes = self.page_dir.len().saturating_mul(std::mem::size_of::<u32>());
        if self.dirty_pages.is_empty() && dir_bytes > self.max_dense_bytes {
            self.page_pool = Vec::new();
            self.page_dir = Vec::new();
            self.dirty_pages = Vec::new();
            return;
        }
        let page_bytes = std::mem::size_of::<DensePage>();
        let allowed_pages = self.max_dense_bytes.saturating_sub(dir_bytes) / page_bytes;
        let keep = allowed_pages.max(self.dirty_pages.len());
        if self.page_pool.len() > keep {
            self.page_pool.truncate(keep);
            self.page_pool.shrink_to_fit();
        }
    }

    /// Current dense arena byte ceiling (`usize::MAX` when unbounded).
    #[must_use]
    pub const fn max_dense_bytes(&self) -> usize {
        self.max_dense_bytes
    }

    /// Returns `true` if any paged dense directory or pages are currently allocated in this arena.
    #[must_use]
    pub fn dense_allocated(&self) -> bool {
        !self.page_dir.is_empty() || !self.page_pool.is_empty()
    }

    /// Number of `256`-node dense pages currently allocated in this arena's pool.
    #[must_use]
    pub fn dense_pages_allocated(&self) -> usize {
        self.page_pool.len()
    }

    /// Retained for backwards compatibility (paged dense mode resets in `O(dirty_pages)` directly).
    pub fn set_evicted_cap(&mut self, _entries: usize) {}

    pub fn set_retained_cap(&mut self, entries: usize) {
        self.retained_cap = entries;
    }

    pub fn set_superseded_cap(&mut self, entries: usize) {
        self.superseded_cap = entries;
    }

    /// Override sparse table ceiling (set to `0` to force dense mode in tests/benchmarks).
    ///
    /// Values `< 16` disable sparse mode (`0`); values `>= 16` are rounded down to the nearest
    /// power of two so open-addressing bitmask probing remains valid.
    pub fn set_sparse_max_cap(&mut self, cap: usize) {
        self.sparse_max_cap = if cap < 16 { 0 } else { 1usize << cap.ilog2() };
    }

    #[must_use]
    pub fn capacity(&self) -> usize {
        self.n
    }

    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        self.page_dir.capacity() * std::mem::size_of::<u32>()
            + self.page_pool.capacity() * std::mem::size_of::<Box<DensePage>>()
            + self.page_pool.len() * std::mem::size_of::<DensePage>()
            + self.dirty_pages.capacity() * std::mem::size_of::<u32>()
            + self.frontier.capacity() * std::mem::size_of::<(NodeId, f64)>()
            + self.superseded.capacity() * std::mem::size_of::<(NodeId, u8, f64)>()
            + self.next.capacity() * std::mem::size_of::<NodeId>()
            + self.sparse.capacity() * std::mem::size_of::<SparseSlot>()
            + self.rehash_buf.capacity() * std::mem::size_of::<SparseSlot>()
    }

    #[must_use]
    pub fn fallbacks(&self) -> u64 {
        self.fallbacks
    }

    /// Clear transient state, free dense pages/directory, drop `rehash_buf`, and trim overgrown
    /// scratch buffers when returning this arena to a pool.
    pub fn release(&mut self) {
        self.reset();
        self.page_pool = Vec::new();
        self.page_dir = Vec::new();
        self.dirty_pages = Vec::new();
        self.rehash_buf = Vec::new();
        let cap = self.retained_cap;
        shrink_retained(&mut self.frontier, cap);
        shrink_retained(&mut self.superseded, cap);
        shrink_retained(&mut self.next, cap);
        if self.sparse.capacity() > cap {
            self.sparse.clear();
            self.sparse.shrink_to(cap);
        }
        if self.terminal_best.capacity() > cap {
            self.terminal_best = FastMap::default();
        }
    }

    fn reset(&mut self) {
        if self.sparse_active_cap > 0 {
            self.sparse[..self.sparse_active_cap].fill(SparseSlot::EMPTY);
            self.sparse_active_cap = 0;
            self.sparse_len = 0;
        }
        if !self.dirty_pages.is_empty() {
            for (pool_idx, &page_idx) in self.dirty_pages.iter().enumerate() {
                self.page_pool[pool_idx].dist.fill(f64::INFINITY);
                self.page_dir[page_idx as usize] = UNALLOC_PAGE;
            }
            self.dirty_pages.clear();
        }
        self.trim_dense_to_budget();
        self.frontier.clear();
        self.next.clear();
        self.superseded.clear();
        self.rehash_buf.clear();
        self.terminal_best.clear();
        self.history_complete = true;
        self.superseded_sorted = false;
        self.spill_blocked = false;
    }

    /// Returns `true` if every overwritten label in the last search was retained.
    #[must_use]
    pub fn history_complete(&self) -> bool {
        self.history_complete
    }

    #[inline]
    fn supersede(&mut self, v: NodeId, round: u8, old: f64) {
        if self.superseded.len() < self.superseded_cap {
            self.superseded.push((v, round, old));
        } else {
            self.history_complete = false;
        }
    }

    #[inline]
    fn dense_dist(&self, v: NodeId) -> f64 {
        let page_idx = (v as usize) >> PAGE_SHIFT;
        if page_idx >= self.page_dir.len() {
            return f64::INFINITY;
        }
        let pool_idx = self.page_dir[page_idx];
        if pool_idx == UNALLOC_PAGE {
            f64::INFINITY
        } else {
            self.page_pool[pool_idx as usize].dist[(v as usize) & PAGE_MASK]
        }
    }

    #[inline]
    fn get_label(&self, v: NodeId) -> (f64, u8) {
        if self.sparse_active_cap > 0 {
            let mask = self.sparse_active_cap - 1;
            let mut idx = sparse_hash(v) & mask;
            loop {
                let slot = self.sparse[idx];
                if slot.node == v {
                    return (slot.dist, slot.level);
                }
                if slot.node == EMPTY_SLOT {
                    return (f64::INFINITY, 0);
                }
                idx = (idx + 1) & mask;
            }
        }
        let page_idx = (v as usize) >> PAGE_SHIFT;
        if page_idx >= self.page_dir.len() {
            return (f64::INFINITY, 0);
        }
        let pool_idx = self.page_dir[page_idx];
        if pool_idx == UNALLOC_PAGE {
            return (f64::INFINITY, 0);
        }
        let page = &self.page_pool[pool_idx as usize];
        let off = (v as usize) & PAGE_MASK;
        let d = page.dist[off];
        if d.is_infinite() { (f64::INFINITY, 0) } else { (d, page.level[off]) }
    }

    #[inline]
    fn best_terminal_label(&self, v: NodeId) -> (f64, u8) {
        let base = self.get_label(v);
        if !self.terminal_best.is_empty()
            && let Some(&term) = self.terminal_best.get(&v)
            && (term.0 < base.0 || (term.0.to_bits() == base.0.to_bits() && term.1 < base.1))
        {
            return term;
        }
        base
    }

    #[inline]
    fn record_terminal_only(&mut self, v: NodeId, nc: f64, round: u8) {
        match self.terminal_best.entry(v) {
            std::collections::hash_map::Entry::Occupied(mut e) => {
                let (cur_d, cur_r) = *e.get();
                if nc < cur_d || (nc.to_bits() == cur_d.to_bits() && round < cur_r) {
                    *e.get_mut() = (nc, round);
                }
            }
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert((nc, round));
            }
        }
    }

    #[inline]
    fn sparse_dist(&self, v: NodeId, mask: usize) -> f64 {
        let mut idx = sparse_hash(v) & mask;
        loop {
            let slot = self.sparse[idx];
            if slot.node == v {
                return slot.dist;
            }
            debug_assert!(slot.node != EMPTY_SLOT, "enqueued node missing from sparse table");
            idx = (idx + 1) & mask;
        }
    }

    #[cold]
    fn grow_or_spill(&mut self) {
        let new_cap = self.sparse_active_cap * 2;
        if new_cap > self.sparse_max_cap {
            if self.allow_dense_spill {
                self.spill_to_dense();
            } else {
                self.spill_blocked = true;
            }
            return;
        }
        let old_cap = self.sparse_active_cap;
        self.rehash_buf = vec![SparseSlot::EMPTY; new_cap];
        let mask = new_cap - 1;
        for slot in &mut self.sparse[..old_cap] {
            if slot.node != EMPTY_SLOT {
                let s = *slot;
                *slot = SparseSlot::EMPTY;
                let mut idx = sparse_hash(s.node) & mask;
                while self.rehash_buf[idx].node != EMPTY_SLOT {
                    idx = (idx + 1) & mask;
                }
                self.rehash_buf[idx] = s;
            }
        }
        std::mem::swap(&mut self.sparse, &mut self.rehash_buf);
        // Drop old table capacity immediately so sparse mode never retains a 2x mirror buffer.
        self.rehash_buf = Vec::new();
        self.sparse_active_cap = new_cap;
    }

    #[cold]
    fn ensure_dense_dir(&mut self) -> bool {
        let num_pages = self.n.div_ceil(PAGE_SIZE);
        let dir_bytes = num_pages.saturating_mul(std::mem::size_of::<u32>());
        if dir_bytes > self.max_dense_bytes {
            self.spill_blocked = true;
            return false;
        }
        if self.page_dir.len() < num_pages {
            self.page_dir.resize(num_pages, UNALLOC_PAGE);
        }
        true
    }

    #[cold]
    fn alloc_page(&mut self, page_idx: usize) -> Option<usize> {
        let existing = self.page_dir[page_idx];
        if existing != UNALLOC_PAGE {
            return Some(existing as usize);
        }
        let pool_idx = self.dirty_pages.len();
        let dir_bytes = self.page_dir.len().saturating_mul(std::mem::size_of::<u32>());
        let needed = dir_bytes.saturating_add((pool_idx + 1).saturating_mul(std::mem::size_of::<DensePage>()));
        if needed > self.max_dense_bytes {
            self.spill_blocked = true;
            return None;
        }
        if pool_idx == self.page_pool.len() {
            self.page_pool.push(DensePage::new_boxed());
        }
        self.page_dir[page_idx] = pool_idx as u32;
        self.dirty_pages.push(page_idx as u32);
        Some(pool_idx)
    }

    #[cold]
    fn spill_to_dense(&mut self) {
        if !self.ensure_dense_dir() {
            return;
        }
        let active = self.sparse_active_cap;
        for i in 0..active {
            let slot = self.sparse[i];
            if slot.node != EMPTY_SLOT {
                let u = slot.node;
                let page_idx = (u as usize) >> PAGE_SHIFT;
                let off = (u as usize) & PAGE_MASK;
                let pool_idx = match self.page_dir[page_idx] {
                    UNALLOC_PAGE => {
                        let Some(p) = self.alloc_page(page_idx) else {
                            // Clean remaining sparse entries so the next `reset()` starts fresh.
                            self.sparse[i..active].fill(SparseSlot::EMPTY);
                            self.sparse_active_cap = 0;
                            self.sparse_len = 0;
                            return;
                        };
                        p
                    }
                    existing => existing as usize,
                };
                let page = &mut self.page_pool[pool_idx];
                page.dist[off] = slot.dist;
                page.level[off] = slot.level;
                self.sparse[i] = SparseSlot::EMPTY;
            }
        }
        self.sparse_active_cap = 0;
        self.sparse_len = 0;
    }

    #[inline]
    fn relax_label_dense<const PUSH_NEXT: bool>(&mut self, v: NodeId, nc: f64, round: u8, settled: &mut u64) -> bool {
        let page_idx = (v as usize) >> PAGE_SHIFT;
        let off = (v as usize) & PAGE_MASK;
        let pool_idx = match self.page_dir[page_idx] {
            UNALLOC_PAGE => {
                let Some(p) = self.alloc_page(page_idx) else {
                    return false;
                };
                p
            }
            existing => existing as usize,
        };
        let page = &mut self.page_pool[pool_idx];
        let dv = page.dist[off];
        if nc < dv {
            page.dist[off] = nc;
            if dv.is_infinite() {
                *settled += 1;
                page.level[off] = round;
                if PUSH_NEXT {
                    self.next.push(v);
                }
            } else {
                let lv = page.level[off];
                if lv != round {
                    page.level[off] = round;
                    self.supersede(v, lv, dv);
                    if PUSH_NEXT {
                        self.next.push(v);
                    }
                }
            }
            return true;
        }
        false
    }

    #[inline]
    fn relax_label_sparse<const PUSH_NEXT: bool>(&mut self, v: NodeId, nc: f64, round: u8, settled: &mut u64) -> bool {
        let mask = self.sparse_active_cap - 1;
        let mut idx = sparse_hash(v) & mask;
        loop {
            let slot = self.sparse[idx];
            if slot.node == v {
                if nc < slot.dist {
                    let lv = slot.level;
                    if lv != round {
                        self.supersede(v, lv, slot.dist);
                        if PUSH_NEXT {
                            self.next.push(v);
                        }
                    }
                    self.sparse[idx].dist = nc;
                    self.sparse[idx].level = round;
                    return true;
                }
                return false;
            }
            if slot.node == EMPTY_SLOT {
                self.sparse[idx] = SparseSlot { node: v, level: round, dist: nc };
                self.sparse_len += 1;
                *settled += 1;
                if PUSH_NEXT {
                    self.next.push(v);
                }
                if self.sparse_len * 2 >= self.sparse_active_cap {
                    self.grow_or_spill();
                }
                return true;
            }
            idx = (idx + 1) & mask;
        }
    }

    #[inline]
    fn relax_label<const PUSH_NEXT: bool>(&mut self, v: NodeId, nc: f64, round: u8, settled: &mut u64) -> bool {
        if self.sparse_active_cap > 0 {
            self.relax_label_sparse::<PUSH_NEXT>(v, nc, round, settled)
        } else {
            self.relax_label_dense::<PUSH_NEXT>(v, nc, round, settled)
        }
    }

    /// Single-source search up to `max_hops` edges and `cost_cap`.
    pub fn run<F: HopFilter>(&mut self, gv: View<'_, F>, source: NodeId, cost_cap: f64, max_hops: u8) -> SearchStats {
        self.run_masked(gv, source, cost_cap, max_hops, Mask::default())
    }

    /// [`Self::run`] with node and first-hop exclusions.
    pub fn run_masked<F: HopFilter>(
        &mut self,
        gv: View<'_, F>,
        source: NodeId,
        cost_cap: f64,
        max_hops: u8,
        mask: Mask<'_>,
    ) -> SearchStats {
        self.search::<false, F, std::collections::hash_map::RandomState>(
            gv,
            source,
            NodeId::MAX,
            cost_cap,
            max_hops,
            mask,
            Terminals::Any,
            None,
            CancelToken::none(),
        )
    }

    /// Single-source search towards a known set of target terminals (cross-product).
    pub fn run_towards<F: HopFilter, S: BuildHasher>(
        &mut self,
        gv: View<'_, F>,
        source: NodeId,
        cost_cap: f64,
        max_hops: u8,
        terminals: Terminals<'_, S>,
    ) -> SearchStats {
        self.run_towards_with_cancel(gv, source, cost_cap, max_hops, terminals, None, CancelToken::none())
    }

    /// [`Self::run_towards`] with an optional reverse [`Potential`] and [`CancelToken`].
    pub fn run_towards_with_cancel<F: HopFilter, S: BuildHasher>(
        &mut self,
        gv: View<'_, F>,
        source: NodeId,
        cost_cap: f64,
        max_hops: u8,
        terminals: Terminals<'_, S>,
        potential: Option<&Potential>,
        cancel: CancelToken<'_>,
    ) -> SearchStats {
        self.search::<false, F, S>(
            gv,
            source,
            NodeId::MAX,
            cost_cap,
            max_hops,
            Mask::default(),
            terminals,
            potential,
            cancel,
        )
    }

    /// Target-bounded pair search (`source -> target`) with optional exclusions.
    pub fn run_to<F: HopFilter>(
        &mut self,
        gv: View<'_, F>,
        source: NodeId,
        target: NodeId,
        cost_cap: f64,
        max_hops: u8,
        mask: Mask<'_>,
    ) -> SearchStats {
        self.run_to_with_cancel(gv, source, target, cost_cap, max_hops, mask, None, CancelToken::none())
    }

    /// [`Self::run_to`] with an optional reverse [`Potential`] and [`CancelToken`].
    pub fn run_to_with_cancel<F: HopFilter>(
        &mut self,
        gv: View<'_, F>,
        source: NodeId,
        target: NodeId,
        cost_cap: f64,
        max_hops: u8,
        mask: Mask<'_>,
        potential: Option<&Potential>,
        cancel: CancelToken<'_>,
    ) -> SearchStats {
        self.search::<true, F, std::collections::hash_map::RandomState>(
            gv,
            source,
            target,
            cost_cap,
            max_hops,
            mask,
            Terminals::One(target),
            potential,
            cancel,
        )
    }

    #[allow(clippy::too_many_lines)]
    fn pull_back_terminal<F: HopFilter>(
        &self,
        gv: View<'_, F>,
        source: NodeId,
        t: NodeId,
        round: u8,
        eff_cap: f64,
        strict_cap: bool,
        mask: Mask<'_>,
        rev_thresholds: &TypeThresholds,
        relaxed: &mut u64,
        cancel: CancelToken<'_>,
    ) -> (Option<f64>, bool) {
        if mask.bans_node(t) {
            return (None, false);
        }
        let g = gv.graph();
        let eff_base = g.eff_base();
        let has_penalties = g.has_penalties();
        let endpoint_pen_both_mask = g.endpoint_pen_both_mask();
        let endpoint_pen_any_mask = g.endpoint_pen_any_mask();
        let has_endpoint_penalties = has_penalties && endpoint_pen_any_mask != 0;
        let has_explicit_weights = g.has_explicit_weights();
        let has_rules_or_filter = gv.rules().is_some() || !F::IS_NOOP || gv.has_label_filter() || gv.has_delta();
        let has_cancel = cancel.is_enabled();
        let cur_d = self.best_terminal_label(t).0;
        let mut best_nc = cur_d;
        let t_pen_f32 = if has_penalties { g.penalty(t) } else { 0.0 };
        let (mut masks, _) = rev_thresholds.masks_for(eff_cap - f64::from(t_pen_f32) + cost_eps(eff_cap));
        if let Some(r) = gv.rules() {
            masks[0] &= !r.rev_blocked_mask(g.degree(t), r.exempt_endpoints);
        }
        let t_biz_pen = if has_endpoint_penalties {
            let bp = g.business_penalty_of(t);
            if bp > t_pen_f32 && !has_explicit_weights && !gv.has_delta() {
                let rem_biz = eff_cap - f64::from(bp) + cost_eps(eff_cap);
                let mut m0 = masks[0] & endpoint_pen_any_mask;
                while m0 != 0 {
                    let et = m0.trailing_zeros() as usize;
                    m0 &= m0 - 1;
                    if eff_base[1][et] > rem_biz {
                        masks[0] &= !(1u64 << et);
                    }
                }
                let mut m1 = masks[1] & endpoint_pen_both_mask;
                while m1 != 0 {
                    let et = m1.trailing_zeros() as usize;
                    m1 &= m1 - 1;
                    if eff_base[0][et] > rem_biz {
                        masks[1] &= !(1u64 << et);
                    }
                }
            }
            bp
        } else {
            t_pen_f32
        };
        if (masks[0] | masks[1]) == 0 {
            return (None, false);
        }
        let reject_ge = if strict_cap { eff_cap } else { eff_cap.next_up() };
        let prev_round = round - 1;
        let mut ops = 0u64;
        let mut cancelled = false;

        match g.csr_storage() {
            CsrStorage::Flat { off, adj, etype } => {
                let arcs = off.arcs(t);
                let adj_row = &adj[arcs.start..arcs.end];
                let etype_row = &etype[arcs.start..arcs.end];

                for idx in 0..etype_row.len() {
                    if has_cancel {
                        ops += 1;
                        if ops.trailing_zeros() >= 10 && cancel.is_cancelled() {
                            return (None, true);
                        }
                    }
                    let code = etype_row[idx];
                    let et = code & TYPE_MASK;
                    let is_fwd = (code >> 7) as usize;
                    if (masks[is_fwd] & (1u64 << et)) == 0 {
                        continue;
                    }
                    let u = adj_row[idx];
                    if u == t {
                        continue;
                    }
                    let (du, lu) = self.get_label(u);
                    if du.is_infinite() || lu != prev_round || du >= reject_ge {
                        continue;
                    }
                    let at_source = u == source;
                    if !at_source && gv.is_hub(u) {
                        continue;
                    }
                    let is_fwd_ut = (code & FORWARD) == 0;
                    if at_source && mask.bans_first_hop(t, et, is_fwd_ut) {
                        continue;
                    }
                    let weight = if has_explicit_weights {
                        gv.reverse_arc_weight_decoded(t, u, code, arcs.start + idx)
                    } else {
                        let pen = if has_penalties {
                            if has_endpoint_penalties {
                                f64::from(g.hop_penalty(t, u, et as usize, is_fwd != 0, t_pen_f32, t_biz_pen))
                            } else {
                                f64::from(t_pen_f32.max(g.penalty(u)))
                            }
                        } else {
                            0.0
                        };
                        eff_base[is_fwd ^ 1][et as usize] + pen
                    };
                    let nc = du + weight;
                    if nc >= reject_ge {
                        continue;
                    }
                    if has_rules_or_filter {
                        let u_is_source = at_source && !mask.source_is_spur;
                        if !gv.hop_allowed_reverse_decoded(t, u, code, arcs.start + idx, u_is_source, true) {
                            continue;
                        }
                    }
                    *relaxed += 1;
                    if nc < best_nc {
                        best_nc = nc;
                    }
                }
            }
            CsrStorage::Compressed { byte_off, data, arc_off, .. } => {
                let row_range = byte_off.arcs(t);
                let arc_base = arc_off.as_ref().map_or(0, |ao| ao.get(t as usize) as usize);
                for run in RowRuns::new(&data[row_range]) {
                    let code = run.code;
                    let et = code & TYPE_MASK;
                    let is_fwd = (code >> 7) as usize;
                    if (masks[is_fwd] & (1u64 << et)) == 0 {
                        continue;
                    }
                    let is_fwd_ut = (code & FORWARD) == 0;
                    let run_arc_base = arc_base + run.arc_offset;
                    csr_codec::decode_run_batches(run.delta_payload, run.run_len, |batch, rel_start| {
                        for (k, &u) in batch.iter().enumerate() {
                            if has_cancel {
                                ops += 1;
                                if ops.trailing_zeros() >= 10 && cancel.is_cancelled() {
                                    cancelled = true;
                                    return false;
                                }
                            }
                            if u == t {
                                continue;
                            }
                            let (du, lu) = self.get_label(u);
                            if du.is_infinite() || lu != prev_round || du >= reject_ge {
                                continue;
                            }
                            let at_source = u == source;
                            if !at_source && gv.is_hub(u) {
                                continue;
                            }
                            if at_source && mask.bans_first_hop(t, et, is_fwd_ut) {
                                continue;
                            }
                            let arc_id = run_arc_base + rel_start + k;
                            let weight = if has_explicit_weights {
                                gv.reverse_arc_weight_decoded(t, u, code, arc_id)
                            } else {
                                let pen = if has_penalties {
                                    if has_endpoint_penalties {
                                        f64::from(g.hop_penalty(t, u, et as usize, is_fwd != 0, t_pen_f32, t_biz_pen))
                                    } else {
                                        f64::from(t_pen_f32.max(g.penalty(u)))
                                    }
                                } else {
                                    0.0
                                };
                                eff_base[is_fwd ^ 1][et as usize] + pen
                            };
                            let nc = du + weight;
                            if nc >= reject_ge {
                                continue;
                            }
                            if has_rules_or_filter {
                                let u_is_source = at_source && !mask.source_is_spur;
                                if !gv.hop_allowed_reverse_decoded(t, u, code, arc_id, u_is_source, true) {
                                    continue;
                                }
                            }
                            *relaxed += 1;
                            if nc < best_nc {
                                best_nc = nc;
                            }
                        }
                        true
                    });
                    if cancelled {
                        return (None, true);
                    }
                }
            }
        }
        if let Some(delta) = gv.delta() {
            let node_count = gv.node_count();
            for darc in delta.delta_arcs(t) {
                if has_cancel {
                    ops += 1;
                    if ops.trailing_zeros() >= 10 && cancel.is_cancelled() {
                        return (None, true);
                    }
                }
                let code = darc.code;
                let et = code & TYPE_MASK;
                let is_fwd = (code >> 7) as usize;
                if (masks[is_fwd] & (1u64 << et)) == 0 {
                    continue;
                }
                let u = darc.target;
                if u == t || (u as usize) >= node_count {
                    continue;
                }
                let (du, lu) = self.get_label(u);
                if du.is_infinite() || lu != prev_round || du >= reject_ge {
                    continue;
                }
                let at_source = u == source;
                if !at_source && gv.is_hub(u) {
                    continue;
                }
                let is_fwd_ut = (code & FORWARD) == 0;
                if at_source && mask.bans_first_hop(t, et, is_fwd_ut) {
                    continue;
                }
                let nc = du + gv.reverse_delta_arc_weight(t, darc);
                if nc >= reject_ge {
                    continue;
                }
                let u_is_source = at_source && !mask.source_is_spur;
                if !gv.delta_hop_allowed_reverse(t, darc, u_is_source, true) {
                    continue;
                }
                *relaxed += 1;
                if nc < best_nc {
                    best_nc = nc;
                }
            }
        }
        ((best_nc < cur_d).then_some(best_nc), false)
    }

    /// Fast specialized row relaxation for flat CSR when `!last_round && !has_explicit_weights
    /// && !has_delta && F::IS_NOOP && !has_label_filter && !has_mask`.
    ///
    /// Handles `pair`, `pair + A*`, profiled `HopRules`, `EndpointPenalty`, `cross`, and Yen's
    /// initial pass with compile-time dense/sparse dispatch and sorted-CSR code-range slicing.
    #[allow(clippy::too_many_lines, clippy::too_many_arguments)]
    fn relax_row_fast<const BOUNDED: bool, const DENSE: bool, S: BuildHasher>(
        &mut self,
        ctx: &FastSearchCtx<'_, S>,
        adj: &[NodeId],
        etype: &[u8],
        u: NodeId,
        du: f64,
        u_pen_f32: f32,
        u_biz_pen: f32,
        masks: [u64; 2],
        capped_any: bool,
        arcs: std::ops::Range<usize>,
        round: u8,
        bound: &mut f64,
        stats: &mut SearchStats,
        ops: &mut u64,
    ) {
        let g = ctx.g;
        let eff_base = ctx.eff_base;
        let has_penalties = ctx.has_penalties;
        let has_endpoint_penalties = ctx.has_endpoint_penalties;
        let endpoint_pen_both_mask = ctx.endpoint_pen_both_mask;
        let endpoint_pen_any_mask = ctx.endpoint_pen_any_mask;
        let rules = ctx.rules;
        let has_rules = rules.is_some();
        let limited_mask = rules.map_or(0, |r| r.limited_mask);
        let exempt_endpoints = rules.is_some_and(|r| r.exempt_endpoints);
        let terminals = ctx.terminals;
        let potential = ctx.potential;
        let pot_radius = ctx.pot_radius;
        let cost_cap = ctx.cost_cap;
        let cost_cap_plus_eps = ctx.cost_cap_plus_eps;
        let target = ctx.target;
        let cancel = ctx.cancel;
        let has_cancel = ctx.has_cancel;

        let mut cur_bound = *bound;
        let mut bound_plus_eps = if BOUNDED { cur_bound + cost_eps(cur_bound) } else { f64::INFINITY };
        let mut reject_ge = if BOUNDED && cur_bound <= cost_cap { cur_bound } else { cost_cap.next_up() };
        let mut eff_cur_plus_eps = if BOUNDED && cur_bound < cost_cap { bound_plus_eps } else { cost_cap_plus_eps };
        let mut row_relaxed = 0u64;

        let row_len = arcs.end - arcs.start;
        let use_sorted_codes =
            ctx.is_sorted_csr && row_len >= 64 && (capped_any || (masks[0].count_ones() + masks[1].count_ones()) <= 4);

        if use_sorted_codes {
            'codes: for (is_fwd, &dir_mask) in masks.iter().enumerate() {
                let mut m = dir_mask;
                while m != 0 {
                    let t = m.trailing_zeros() as usize;
                    m &= m - 1;
                    let code = arc_code(t as EdgeTypeId, is_fwd != 0);
                    let sub = g.arcs_of_code(u, code);
                    if sub.is_empty() {
                        continue;
                    }
                    let bit = 1u64 << t;
                    let base_w = eff_base[is_fwd][t];
                    let is_ep = has_endpoint_penalties && (endpoint_pen_any_mask & bit) != 0;
                    let is_both = is_ep && (endpoint_pen_both_mask & bit) != 0;
                    let penalize_u = is_both || (is_ep && is_fwd == 0);
                    let penalize_v = is_both || (is_ep && is_fwd != 0);
                    let u_eff = if penalize_u { u_biz_pen } else { u_pen_f32 };
                    if du + (base_w + f64::from(u_eff)) >= reject_ge {
                        continue;
                    }
                    let type_limited = has_rules && is_fwd != 0 && (limited_mask & bit) != 0;
                    let lim = if type_limited { rules.unwrap().limit[t] } else { u32::MAX };

                    for &v in &adj[sub.start..sub.end] {
                        if has_cancel {
                            *ops += 1;
                            if ops.trailing_zeros() >= 10 && cancel.is_cancelled() {
                                stats.cancelled = true;
                                break 'codes;
                            }
                        }
                        if v == u {
                            continue;
                        }
                        let mut v_deg_cached = u32::MAX;
                        let pen = if has_penalties {
                            let v_pen = g.penalty(v);
                            if penalize_v && v_pen <= 0.0 {
                                let deg = g.degree(v);
                                v_deg_cached = deg;
                                f64::from(u_eff.max(g.penalty_of_degree(deg)))
                            } else {
                                f64::from(u_eff.max(v_pen))
                            }
                        } else {
                            0.0
                        };
                        let nc = du + (base_w + pen);
                        if nc >= reject_ge {
                            continue;
                        }
                        if type_limited {
                            let v_deg = if v_deg_cached == u32::MAX { g.degree(v) } else { v_deg_cached };
                            if v_deg > lim {
                                if exempt_endpoints && terminals.may_end(v) {
                                    if !BOUNDED {
                                        row_relaxed += 1;
                                        self.record_terminal_only(v, nc, round);
                                        continue;
                                    }
                                } else {
                                    continue;
                                }
                            }
                        }
                        if let Some(pot) = potential
                            && nc + pot_radius >= eff_cur_plus_eps
                        {
                            let est = nc + pot.lower_bound(v);
                            if est > cost_cap_plus_eps || (BOUNDED && est >= bound_plus_eps && v != target) {
                                continue;
                            }
                        }
                        row_relaxed += 1;
                        let updated = if DENSE {
                            self.relax_label_dense::<true>(v, nc, round, &mut stats.settled)
                        } else {
                            self.relax_label::<true>(v, nc, round, &mut stats.settled)
                        };
                        if updated && BOUNDED && v == target {
                            cur_bound = nc;
                            bound_plus_eps = cur_bound + cost_eps(cur_bound);
                            if cur_bound <= cost_cap {
                                reject_ge = cur_bound;
                                eff_cur_plus_eps = bound_plus_eps;
                            }
                        }
                        if self.spill_blocked {
                            stats.spilled_blocked = true;
                            break 'codes;
                        }
                    }
                }
            }
        } else {
            let adj_row = &adj[arcs.start..arcs.end];
            let etype_row = &etype[arcs.start..arcs.end];
            for idx in 0..etype_row.len() {
                if has_cancel {
                    *ops += 1;
                    if ops.trailing_zeros() >= 10 && cancel.is_cancelled() {
                        stats.cancelled = true;
                        break;
                    }
                }
                let code = etype_row[idx];
                let t = (code & TYPE_MASK) as usize;
                let is_fwd = (code >> 7) as usize;
                let bit = 1u64 << t;
                if (masks[is_fwd] & bit) == 0 {
                    continue;
                }
                let v = adj_row[idx];
                if v == u {
                    continue;
                }
                let mut v_deg_cached = u32::MAX;
                let pen = if has_penalties {
                    let v_pen = g.penalty(v);
                    if !has_endpoint_penalties || (endpoint_pen_any_mask & bit) == 0 {
                        f64::from(u_pen_f32.max(v_pen))
                    } else {
                        let is_both = (endpoint_pen_both_mask & bit) != 0;
                        let u_eff = if is_both || is_fwd == 0 { u_biz_pen } else { u_pen_f32 };
                        if (is_both || is_fwd != 0) && v_pen <= 0.0 {
                            let deg = g.degree(v);
                            v_deg_cached = deg;
                            f64::from(u_eff.max(g.penalty_of_degree(deg)))
                        } else {
                            f64::from(u_eff.max(v_pen))
                        }
                    }
                } else {
                    0.0
                };
                let nc = du + (eff_base[is_fwd][t] + pen);
                if nc >= reject_ge {
                    continue;
                }
                if has_rules && is_fwd != 0 && (limited_mask & bit) != 0 {
                    let v_deg = if v_deg_cached == u32::MAX { g.degree(v) } else { v_deg_cached };
                    if v_deg > rules.unwrap().limit[t] {
                        if exempt_endpoints && terminals.may_end(v) {
                            if !BOUNDED {
                                row_relaxed += 1;
                                self.record_terminal_only(v, nc, round);
                                continue;
                            }
                        } else {
                            continue;
                        }
                    }
                }
                if let Some(pot) = potential
                    && nc + pot_radius >= eff_cur_plus_eps
                {
                    let est = nc + pot.lower_bound(v);
                    if est > cost_cap_plus_eps || (BOUNDED && est >= bound_plus_eps && v != target) {
                        continue;
                    }
                }
                row_relaxed += 1;
                let updated = if DENSE {
                    self.relax_label_dense::<true>(v, nc, round, &mut stats.settled)
                } else {
                    self.relax_label::<true>(v, nc, round, &mut stats.settled)
                };
                if updated && BOUNDED && v == target {
                    cur_bound = nc;
                    bound_plus_eps = cur_bound + cost_eps(cur_bound);
                    if cur_bound <= cost_cap {
                        reject_ge = cur_bound;
                        eff_cur_plus_eps = bound_plus_eps;
                    }
                }
                if self.spill_blocked {
                    stats.spilled_blocked = true;
                    break;
                }
            }
        }

        *bound = cur_bound;
        stats.relaxed += row_relaxed;
    }

    /// Fast specialized row relaxation for compressed CSR: skips non-matching `(etype, dir)` runs
    /// in `O(1)` and decodes matching runs into L1-resident `[NodeId; 64]` stack batches.
    #[allow(clippy::too_many_lines, clippy::too_many_arguments)]
    fn relax_row_fast_compressed<const BOUNDED: bool, const DENSE: bool, S: BuildHasher>(
        &mut self,
        ctx: &FastSearchCtx<'_, S>,
        row_bytes: &[u8],
        u: NodeId,
        du: f64,
        u_pen_f32: f32,
        u_biz_pen: f32,
        masks: [u64; 2],
        round: u8,
        bound: &mut f64,
        stats: &mut SearchStats,
        ops: &mut u64,
    ) {
        let g = ctx.g;
        let eff_base = ctx.eff_base;
        let has_penalties = ctx.has_penalties;
        let has_endpoint_penalties = ctx.has_endpoint_penalties;
        let endpoint_pen_both_mask = ctx.endpoint_pen_both_mask;
        let endpoint_pen_any_mask = ctx.endpoint_pen_any_mask;
        let rules = ctx.rules;
        let has_rules = rules.is_some();
        let limited_mask = rules.map_or(0, |r| r.limited_mask);
        let exempt_endpoints = rules.is_some_and(|r| r.exempt_endpoints);
        let terminals = ctx.terminals;
        let potential = ctx.potential;
        let pot_radius = ctx.pot_radius;
        let cost_cap = ctx.cost_cap;
        let cost_cap_plus_eps = ctx.cost_cap_plus_eps;
        let target = ctx.target;
        let cancel = ctx.cancel;
        let has_cancel = ctx.has_cancel;

        let mut cur_bound = *bound;
        let mut bound_plus_eps = if BOUNDED { cur_bound + cost_eps(cur_bound) } else { f64::INFINITY };
        let mut reject_ge = if BOUNDED && cur_bound <= cost_cap { cur_bound } else { cost_cap.next_up() };
        let mut eff_cur_plus_eps = if BOUNDED && cur_bound < cost_cap { bound_plus_eps } else { cost_cap_plus_eps };
        let mut row_relaxed = 0u64;

        for run in RowRuns::new(row_bytes) {
            let code = run.code;
            let t = (code & TYPE_MASK) as usize;
            let is_fwd = (code >> 7) as usize;
            let bit = 1u64 << t;
            if (masks[is_fwd] & bit) == 0 {
                continue;
            }
            let base_w = eff_base[is_fwd][t];
            let is_ep = has_endpoint_penalties && (endpoint_pen_any_mask & bit) != 0;
            let is_both = is_ep && (endpoint_pen_both_mask & bit) != 0;
            let penalize_u = is_both || (is_ep && is_fwd == 0);
            let penalize_v = is_both || (is_ep && is_fwd != 0);
            let u_eff = if penalize_u { u_biz_pen } else { u_pen_f32 };
            if du + (base_w + f64::from(u_eff)) >= reject_ge {
                continue;
            }
            let type_limited = has_rules && is_fwd != 0 && (limited_mask & bit) != 0;
            let lim = if type_limited { rules.unwrap().limit[t] } else { u32::MAX };

            csr_codec::decode_run_batches(run.delta_payload, run.run_len, |batch, _| {
                for &v in batch {
                    if has_cancel {
                        *ops += 1;
                        if ops.trailing_zeros() >= 10 && cancel.is_cancelled() {
                            stats.cancelled = true;
                            return false;
                        }
                    }
                    if v == u {
                        continue;
                    }
                    let mut v_deg_cached = u32::MAX;
                    let pen = if has_penalties {
                        let v_pen = g.penalty(v);
                        if penalize_v && v_pen <= 0.0 {
                            let deg = g.degree(v);
                            v_deg_cached = deg;
                            f64::from(u_eff.max(g.penalty_of_degree(deg)))
                        } else {
                            f64::from(u_eff.max(v_pen))
                        }
                    } else {
                        0.0
                    };
                    let nc = du + (base_w + pen);
                    if nc >= reject_ge {
                        continue;
                    }
                    if type_limited {
                        let v_deg = if v_deg_cached == u32::MAX { g.degree(v) } else { v_deg_cached };
                        if v_deg > lim {
                            if exempt_endpoints && terminals.may_end(v) {
                                if !BOUNDED {
                                    row_relaxed += 1;
                                    self.record_terminal_only(v, nc, round);
                                    continue;
                                }
                            } else {
                                continue;
                            }
                        }
                    }
                    if let Some(pot) = potential
                        && nc + pot_radius >= eff_cur_plus_eps
                    {
                        let est = nc + pot.lower_bound(v);
                        if est > cost_cap_plus_eps || (BOUNDED && est >= bound_plus_eps && v != target) {
                            continue;
                        }
                    }
                    row_relaxed += 1;
                    let updated = if DENSE {
                        self.relax_label_dense::<true>(v, nc, round, &mut stats.settled)
                    } else {
                        self.relax_label::<true>(v, nc, round, &mut stats.settled)
                    };
                    if updated && BOUNDED && v == target {
                        cur_bound = nc;
                        bound_plus_eps = cur_bound + cost_eps(cur_bound);
                        if cur_bound <= cost_cap {
                            reject_ge = cur_bound;
                            eff_cur_plus_eps = bound_plus_eps;
                        }
                    }
                    if self.spill_blocked {
                        stats.spilled_blocked = true;
                        return false;
                    }
                }
                true
            });
            if stats.cancelled || stats.spilled_blocked {
                break;
            }
        }

        *bound = cur_bound;
        stats.relaxed += row_relaxed;
    }

    #[allow(clippy::too_many_lines)]
    fn search<const BOUNDED: bool, F: HopFilter, S: BuildHasher>(
        &mut self,
        gv: View<'_, F>,
        source: NodeId,
        target: NodeId,
        cost_cap: f64,
        max_hops: u8,
        mask: Mask<'_>,
        terminals: Terminals<'_, S>,
        potential: Option<&Potential>,
        cancel: CancelToken<'_>,
    ) -> SearchStats {
        self.reset();
        self.source = source;
        let mut stats = SearchStats { settled: 1, ..SearchStats::default() };

        let node_count = gv.node_count();
        if node_count > self.n {
            self.n = node_count;
        }
        if (source as usize) >= node_count || mask.bans_node(source) {
            return SearchStats::default();
        }
        if BOUNDED && (target as usize) >= node_count {
            return SearchStats::default();
        }
        if cancel.is_cancelled() {
            stats.cancelled = true;
            return stats;
        }

        if self.sparse_max_cap >= 16 && self.n > 0 && self.n < EMPTY_SLOT as usize {
            let init_cap = self
                .n
                .checked_next_power_of_two()
                .map_or(SPARSE_INIT_CAP, |p| p.saturating_mul(2))
                .clamp(16, SPARSE_INIT_CAP)
                .min(self.sparse_max_cap);
            if self.sparse.len() < init_cap {
                self.sparse.resize(init_cap, SparseSlot::EMPTY);
            }
            self.sparse_active_cap = init_cap;
            let idx = sparse_hash(source) & (init_cap - 1);
            self.sparse[idx] = SparseSlot { node: source, level: 0, dist: 0.0 };
            self.sparse_len = 1;
        } else if !self.allow_dense_spill {
            self.spill_blocked = true;
            stats.spilled_blocked = true;
            return stats;
        } else {
            if !self.ensure_dense_dir() {
                stats.spilled_blocked = true;
                return stats;
            }
            let Some(pool_idx) = self.alloc_page((source as usize) >> PAGE_SHIFT) else {
                stats.spilled_blocked = true;
                return stats;
            };
            let off = (source as usize) & PAGE_MASK;
            self.page_pool[pool_idx].dist[off] = 0.0;
            self.page_pool[pool_idx].level[off] = 0;
        }
        self.frontier.push((source, 0.0));

        let g = gv.graph();
        let eff_base = g.eff_base();
        let has_penalties = g.has_penalties();
        let endpoint_pen_both_mask = g.endpoint_pen_both_mask();
        let endpoint_pen_any_mask = g.endpoint_pen_any_mask();
        let has_endpoint_penalties = has_penalties && endpoint_pen_any_mask != 0;
        let has_explicit_weights = g.has_explicit_weights();
        let has_delta = gv.has_delta();
        let has_label_filter = gv.has_label_filter();
        let rules = gv.rules();
        let has_rules_or_filter = rules.is_some() || !F::IS_NOOP || has_label_filter || has_delta;
        let has_mask = !mask.is_empty();
        let has_cancel = cancel.is_enabled();
        let pot_radius = potential.map_or(0.0, Potential::radius);
        let thresholds = TypeThresholds::for_view(gv);
        if thresholds.is_empty() {
            return stats;
        }
        let fast_ctx = FastSearchCtx {
            g,
            eff_base,
            has_penalties,
            has_endpoint_penalties,
            endpoint_pen_both_mask,
            endpoint_pen_any_mask,
            is_sorted_csr: g.is_sorted_csr(),
            rules,
            terminals,
            potential,
            pot_radius,
            cost_cap,
            cost_cap_plus_eps: cost_cap + cost_eps(cost_cap),
            target,
            cancel,
            has_cancel,
        };
        let can_fast_path = !has_explicit_weights && !has_delta && F::IS_NOOP && !has_label_filter && !has_mask;
        let mut bound = f64::INFINITY;
        let mut ops = 0u64;

        for round in 1..=max_hops {
            if self.frontier.is_empty() {
                break;
            }
            if has_cancel && cancel.is_cancelled() {
                stats.cancelled = true;
                break;
            }
            stats.rounds = round;
            let last_round = round == max_hops;

            // Last-round pull-back optimization when scanning target arcs is cheaper than frontier.
            if last_round {
                if BOUNDED {
                    let target_deg = g.row_arc_count(target) + gv.delta().map_or(0, |d| d.delta_arcs(target).len());
                    let mut f_arcs = 0usize;
                    let mut pull = false;
                    for &(u, _) in &self.frontier {
                        f_arcs += g.row_arc_count(u) + gv.delta().map_or(0, |d| d.delta_arcs(u).len());
                        if f_arcs > target_deg {
                            pull = true;
                            break;
                        }
                    }
                    if pull {
                        let rev_thresholds = TypeThresholds::for_reverse_view(gv);
                        let (eff_cap, strict_cap) = if bound < cost_cap { (bound, true) } else { (cost_cap, false) };
                        let (best, cancelled) = self.pull_back_terminal(
                            gv,
                            source,
                            target,
                            round,
                            eff_cap,
                            strict_cap,
                            mask,
                            &rev_thresholds,
                            &mut stats.relaxed,
                            cancel,
                        );
                        if cancelled {
                            stats.cancelled = true;
                            break;
                        }
                        if let Some(best_nc) = best {
                            self.relax_label::<false>(target, best_nc, round, &mut stats.settled);
                            if self.spill_blocked {
                                stats.spilled_blocked = true;
                            }
                        }
                        self.next.clear();
                        break;
                    }
                } else if let Terminals::Set(set) = terminals {
                    // Sum target arcs first (typically hundreds) then scan frontier with early break.
                    let mut t_arcs = 0usize;
                    for &t in set {
                        if (t as usize) < node_count {
                            t_arcs = t_arcs
                                .saturating_add(g.row_arc_count(t) + gv.delta().map_or(0, |d| d.delta_arcs(t).len()));
                        }
                    }
                    let mut f_arcs = 0usize;
                    let mut pull = false;
                    for &(u, _) in &self.frontier {
                        f_arcs =
                            f_arcs.saturating_add(g.row_arc_count(u) + gv.delta().map_or(0, |d| d.delta_arcs(u).len()));
                        if f_arcs > t_arcs {
                            pull = true;
                            break;
                        }
                    }
                    if pull {
                        let rev_thresholds = TypeThresholds::for_reverse_view(gv);
                        let mut updates: Vec<(NodeId, f64)> = Vec::new();
                        for &t in set {
                            if (t as usize) >= node_count {
                                continue;
                            }
                            let (best, cancelled) = self.pull_back_terminal(
                                gv,
                                source,
                                t,
                                round,
                                cost_cap,
                                false,
                                mask,
                                &rev_thresholds,
                                &mut stats.relaxed,
                                cancel,
                            );
                            if cancelled {
                                stats.cancelled = true;
                                break;
                            }
                            if let Some(best_nc) = best {
                                updates.push((t, best_nc));
                            }
                        }
                        if stats.cancelled {
                            break;
                        }
                        for (t, best_nc) in updates {
                            self.record_terminal_only(t, best_nc, round);
                        }
                        self.next.clear();
                        break;
                    }
                }
            }

            let fast_path = !last_round && can_fast_path;

            let frontier_len = self.frontier.len();
            for i in 0..frontier_len {
                if has_cancel && i.trailing_zeros() >= 6 && cancel.is_cancelled() {
                    stats.cancelled = true;
                    break;
                }
                let (u, du) = self.frontier[i];
                let at_source = u == source;
                if !at_source && gv.is_hub(u) {
                    continue;
                }
                if BOUNDED && du >= bound {
                    continue;
                }
                let eff_cap = if BOUNDED { cost_cap.min(bound) } else { cost_cap };
                if let Some(pot) = potential
                    && !at_source
                    && BOUNDED
                    && bound < cost_cap
                {
                    let bound_eps = cost_eps(bound);
                    if du + pot_radius >= bound + bound_eps && du + pot.lower_bound(u) >= bound + bound_eps {
                        continue;
                    }
                }
                let u_is_source = at_source && !mask.source_is_spur;
                let u_pen_f32 = if has_penalties { g.penalty(u) } else { 0.0 };
                let (mut masks, mut capped_any) =
                    thresholds.masks_for(eff_cap - du - f64::from(u_pen_f32) + cost_eps(eff_cap));
                if let Some(r) = rules {
                    let rev_blocked = r.rev_blocked_mask(g.degree(u), u_is_source && r.exempt_endpoints);
                    if (masks[0] & rev_blocked) != 0 {
                        masks[0] &= !rev_blocked;
                        capped_any = true;
                    }
                }
                let u_biz_pen = if has_endpoint_penalties {
                    let bp = if u_pen_f32 > 0.0 { u_pen_f32 } else { g.penalty_of_degree(g.degree(u)) };
                    if bp > u_pen_f32 && !has_explicit_weights && !has_delta {
                        let rem_biz = eff_cap - du - f64::from(bp) + cost_eps(eff_cap);
                        let mut m0 = masks[0] & endpoint_pen_any_mask;
                        while m0 != 0 {
                            let t = m0.trailing_zeros() as usize;
                            m0 &= m0 - 1;
                            if eff_base[0][t] > rem_biz {
                                masks[0] &= !(1u64 << t);
                                capped_any = true;
                            }
                        }
                        let mut m1 = masks[1] & endpoint_pen_both_mask;
                        while m1 != 0 {
                            let t = m1.trailing_zeros() as usize;
                            m1 &= m1 - 1;
                            if eff_base[1][t] > rem_biz {
                                masks[1] &= !(1u64 << t);
                                capped_any = true;
                            }
                        }
                    }
                    bp
                } else {
                    u_pen_f32
                };
                if (masks[0] | masks[1]) == 0 {
                    continue;
                }

                // Specialized ultra-tight fast path covering all unweighted, delta-free, no-mask,
                // no-custom-filter, non-last-round queries (including A*, HopRules, EndpointPenalty).
                if fast_path {
                    match g.csr_storage() {
                        CsrStorage::Flat { off, adj, etype } => {
                            let arcs = off.arcs(u);
                            if self.sparse_active_cap == 0 {
                                self.relax_row_fast::<BOUNDED, true, S>(
                                    &fast_ctx, adj, etype, u, du, u_pen_f32, u_biz_pen, masks, capped_any, arcs, round,
                                    &mut bound, &mut stats, &mut ops,
                                );
                            } else {
                                self.relax_row_fast::<BOUNDED, false, S>(
                                    &fast_ctx, adj, etype, u, du, u_pen_f32, u_biz_pen, masks, capped_any, arcs, round,
                                    &mut bound, &mut stats, &mut ops,
                                );
                            }
                        }
                        CsrStorage::Compressed { byte_off, data, .. } => {
                            let row_bytes = &data[byte_off.arcs(u)];
                            if self.sparse_active_cap == 0 {
                                self.relax_row_fast_compressed::<BOUNDED, true, S>(
                                    &fast_ctx, row_bytes, u, du, u_pen_f32, u_biz_pen, masks, round, &mut bound,
                                    &mut stats, &mut ops,
                                );
                            } else {
                                self.relax_row_fast_compressed::<BOUNDED, false, S>(
                                    &fast_ctx, row_bytes, u, du, u_pen_f32, u_biz_pen, masks, round, &mut bound,
                                    &mut stats, &mut ops,
                                );
                            }
                        }
                    }
                    if stats.cancelled || stats.spilled_blocked {
                        break;
                    }
                    continue;
                }

                // General path: handles last_round, explicit weights, delta overlay, custom HopFilter,
                // label filters, and Yen Mask exclusions.
                let mut reject_ge = if BOUNDED && bound <= cost_cap { bound } else { cost_cap.next_up() };

                match g.csr_storage() {
                    CsrStorage::Flat { off, adj, etype } => {
                        let arcs = off.arcs(u);
                        let adj_row = &adj[arcs.start..arcs.end];
                        let etype_row = &etype[arcs.start..arcs.end];

                        for idx in 0..etype_row.len() {
                            if has_cancel {
                                ops += 1;
                                if ops.trailing_zeros() >= 10 && cancel.is_cancelled() {
                                    stats.cancelled = true;
                                    break;
                                }
                            }
                            let code = etype_row[idx];
                            let t = code & TYPE_MASK;
                            let is_fwd = (code >> 7) as usize;
                            if (masks[is_fwd] & (1u64 << t)) == 0 {
                                continue;
                            }
                            let v = adj_row[idx];
                            if v == u {
                                continue;
                            }
                            if last_round {
                                if BOUNDED && v != target {
                                    continue;
                                }
                                if let Terminals::Set(set) = terminals
                                    && !set.contains(&v)
                                {
                                    continue;
                                }
                            }
                            if has_mask && (mask.bans_node(v) || (at_source && mask.bans_first_hop(v, t, is_fwd != 0)))
                            {
                                continue;
                            }
                            let weight = if has_explicit_weights {
                                gv.arc_weight_decoded(u, v, code, arcs.start + idx)
                            } else {
                                let pen = if has_penalties {
                                    if has_endpoint_penalties {
                                        f64::from(g.hop_penalty(u, v, t as usize, is_fwd != 0, u_pen_f32, u_biz_pen))
                                    } else {
                                        f64::from(u_pen_f32.max(g.penalty(v)))
                                    }
                                } else {
                                    0.0
                                };
                                eff_base[is_fwd][t as usize] + pen
                            };
                            let nc = du + weight;
                            if nc >= reject_ge {
                                continue;
                            }
                            let terminal_only = if !has_rules_or_filter
                                || gv.hop_rules_and_filter_allowed(
                                    u,
                                    v,
                                    arcs.start + idx,
                                    t,
                                    is_fwd != 0,
                                    u_is_source,
                                    false,
                                ) {
                                false
                            } else if terminals.may_end(v)
                                && gv.hop_rules_and_filter_allowed(
                                    u,
                                    v,
                                    arcs.start + idx,
                                    t,
                                    is_fwd != 0,
                                    u_is_source,
                                    true,
                                )
                            {
                                true
                            } else {
                                continue;
                            };
                            if terminal_only && !BOUNDED {
                                stats.relaxed += 1;
                                self.record_terminal_only(v, nc, round);
                                continue;
                            }
                            if let Some(pot) = potential
                                && !last_round
                            {
                                let eff_cur = if BOUNDED { cost_cap.min(bound) } else { cost_cap };
                                if nc + pot_radius >= eff_cur + cost_eps(eff_cur) {
                                    let est = nc + pot.lower_bound(v);
                                    if est > cost_cap + cost_eps(cost_cap)
                                        || (BOUNDED && est >= bound + cost_eps(bound) && v != target)
                                    {
                                        continue;
                                    }
                                }
                            }
                            stats.relaxed += 1;
                            let updated = if last_round {
                                self.relax_label::<false>(v, nc, round, &mut stats.settled)
                            } else {
                                self.relax_label::<true>(v, nc, round, &mut stats.settled)
                            };
                            if updated && BOUNDED && v == target {
                                bound = nc;
                                if bound <= cost_cap {
                                    reject_ge = bound;
                                }
                            }
                            if self.spill_blocked {
                                stats.spilled_blocked = true;
                                break;
                            }
                        }
                    }
                    CsrStorage::Compressed { byte_off, data, arc_off, .. } => {
                        let row_range = byte_off.arcs(u);
                        let arc_base = arc_off.as_ref().map_or(0, |ao| ao.get(u as usize) as usize);
                        for run in RowRuns::new(&data[row_range]) {
                            let code = run.code;
                            let t = code & TYPE_MASK;
                            let is_fwd = (code >> 7) as usize;
                            if (masks[is_fwd] & (1u64 << t)) == 0 {
                                continue;
                            }
                            let run_arc_base = arc_base + run.arc_offset;
                            csr_codec::decode_run_batches(run.delta_payload, run.run_len, |batch, rel_start| {
                                for (k, &v) in batch.iter().enumerate() {
                                    if has_cancel {
                                        ops += 1;
                                        if ops.trailing_zeros() >= 10 && cancel.is_cancelled() {
                                            stats.cancelled = true;
                                            return false;
                                        }
                                    }
                                    if v == u {
                                        continue;
                                    }
                                    if last_round {
                                        if BOUNDED && v != target {
                                            continue;
                                        }
                                        if let Terminals::Set(set) = terminals
                                            && !set.contains(&v)
                                        {
                                            continue;
                                        }
                                    }
                                    if has_mask
                                        && (mask.bans_node(v) || (at_source && mask.bans_first_hop(v, t, is_fwd != 0)))
                                    {
                                        continue;
                                    }
                                    let arc_id = run_arc_base + rel_start + k;
                                    let weight = if has_explicit_weights {
                                        gv.arc_weight_decoded(u, v, code, arc_id)
                                    } else {
                                        let pen = if has_penalties {
                                            if has_endpoint_penalties {
                                                f64::from(g.hop_penalty(
                                                    u,
                                                    v,
                                                    t as usize,
                                                    is_fwd != 0,
                                                    u_pen_f32,
                                                    u_biz_pen,
                                                ))
                                            } else {
                                                f64::from(u_pen_f32.max(g.penalty(v)))
                                            }
                                        } else {
                                            0.0
                                        };
                                        eff_base[is_fwd][t as usize] + pen
                                    };
                                    let nc = du + weight;
                                    if nc >= reject_ge {
                                        continue;
                                    }
                                    let terminal_only = if !has_rules_or_filter
                                        || gv.hop_rules_and_filter_allowed(
                                            u,
                                            v,
                                            arc_id,
                                            t,
                                            is_fwd != 0,
                                            u_is_source,
                                            false,
                                        ) {
                                        false
                                    } else if terminals.may_end(v)
                                        && gv.hop_rules_and_filter_allowed(
                                            u,
                                            v,
                                            arc_id,
                                            t,
                                            is_fwd != 0,
                                            u_is_source,
                                            true,
                                        )
                                    {
                                        true
                                    } else {
                                        continue;
                                    };
                                    if terminal_only && !BOUNDED {
                                        stats.relaxed += 1;
                                        self.record_terminal_only(v, nc, round);
                                        continue;
                                    }
                                    if let Some(pot) = potential
                                        && !last_round
                                    {
                                        let eff_cur = if BOUNDED { cost_cap.min(bound) } else { cost_cap };
                                        if nc + pot_radius >= eff_cur + cost_eps(eff_cur) {
                                            let est = nc + pot.lower_bound(v);
                                            if est > cost_cap + cost_eps(cost_cap)
                                                || (BOUNDED && est >= bound + cost_eps(bound) && v != target)
                                            {
                                                continue;
                                            }
                                        }
                                    }
                                    stats.relaxed += 1;
                                    let updated = if last_round {
                                        self.relax_label::<false>(v, nc, round, &mut stats.settled)
                                    } else {
                                        self.relax_label::<true>(v, nc, round, &mut stats.settled)
                                    };
                                    if updated && BOUNDED && v == target {
                                        bound = nc;
                                        if bound <= cost_cap {
                                            reject_ge = bound;
                                        }
                                    }
                                    if self.spill_blocked {
                                        stats.spilled_blocked = true;
                                        return false;
                                    }
                                }
                                true
                            });
                            if stats.cancelled || stats.spilled_blocked {
                                break;
                            }
                        }
                    }
                }
                if !stats.cancelled
                    && !stats.spilled_blocked
                    && let Some(delta) = gv.delta()
                {
                    for darc in delta.delta_arcs(u) {
                        if has_cancel {
                            ops += 1;
                            if ops.trailing_zeros() >= 10 && cancel.is_cancelled() {
                                stats.cancelled = true;
                                break;
                            }
                        }
                        let code = darc.code;
                        let t = code & TYPE_MASK;
                        let is_fwd = (code >> 7) as usize;
                        if (masks[is_fwd] & (1u64 << t)) == 0 {
                            continue;
                        }
                        let v = darc.target;
                        if v == u || (v as usize) >= node_count {
                            continue;
                        }
                        if last_round {
                            if BOUNDED && v != target {
                                continue;
                            }
                            if let Terminals::Set(set) = terminals
                                && !set.contains(&v)
                            {
                                continue;
                            }
                        }
                        if has_mask && (mask.bans_node(v) || (at_source && mask.bans_first_hop(v, t, is_fwd != 0))) {
                            continue;
                        }
                        let nc = du + gv.delta_arc_weight(u, darc);
                        if nc >= reject_ge {
                            continue;
                        }
                        let terminal_only = if gv.delta_hop_allowed(u, darc, u_is_source, false) {
                            false
                        } else if terminals.may_end(v) && gv.delta_hop_allowed(u, darc, u_is_source, true) {
                            true
                        } else {
                            continue;
                        };
                        if terminal_only && !BOUNDED {
                            stats.relaxed += 1;
                            self.record_terminal_only(v, nc, round);
                            continue;
                        }
                        if let Some(pot) = potential
                            && !last_round
                        {
                            let eff_cur = if BOUNDED { cost_cap.min(bound) } else { cost_cap };
                            if nc + pot_radius >= eff_cur + cost_eps(eff_cur) {
                                let est = nc + pot.lower_bound(v);
                                if est > cost_cap + cost_eps(cost_cap)
                                    || (BOUNDED && est >= bound + cost_eps(bound) && v != target)
                                {
                                    continue;
                                }
                            }
                        }
                        stats.relaxed += 1;
                        let updated = if last_round {
                            self.relax_label::<false>(v, nc, round, &mut stats.settled)
                        } else {
                            self.relax_label::<true>(v, nc, round, &mut stats.settled)
                        };
                        if updated && BOUNDED && v == target {
                            bound = nc;
                            if bound <= cost_cap {
                                reject_ge = bound;
                            }
                        }
                        if self.spill_blocked {
                            stats.spilled_blocked = true;
                            break;
                        }
                    }
                }
                if stats.cancelled || stats.spilled_blocked {
                    break;
                }
            }
            if stats.cancelled || stats.spilled_blocked {
                break;
            }

            if last_round {
                self.next.clear();
                break;
            }
            self.frontier.clear();
            self.frontier.reserve(self.next.len());
            if self.sparse_active_cap > 0 {
                let smask = self.sparse_active_cap - 1;
                for i in 0..self.next.len() {
                    let v = self.next[i];
                    if (BOUNDED && v == target) || gv.is_hub(v) {
                        continue;
                    }
                    let d = self.sparse_dist(v, smask);
                    if !BOUNDED || d < bound {
                        self.frontier.push((v, d));
                    }
                }
            } else {
                for &v in &self.next {
                    if (BOUNDED && v == target) || gv.is_hub(v) {
                        continue;
                    }
                    let d = self.dense_dist(v);
                    if !BOUNDED || d < bound {
                        self.frontier.push((v, d));
                    }
                }
            }
            self.next.clear();
        }
        stats
    }

    /// Collect all nodes settled during the last search as `(node, cost, hops)`.
    /// Runs in `O(|settled|)` in sparse mode and `O(dirty_pages * 256)` in paged dense mode.
    #[must_use]
    pub fn settled_entries(&self) -> Vec<(NodeId, f64, u8)> {
        let mut out = Vec::new();
        if self.sparse_active_cap > 0 {
            out.reserve(self.sparse_len);
            for slot in &self.sparse[..self.sparse_active_cap] {
                if slot.node != EMPTY_SLOT && slot.dist.is_finite() {
                    out.push((slot.node, slot.dist, slot.level));
                }
            }
        } else {
            for (pool_idx, &page_idx) in self.dirty_pages.iter().enumerate() {
                let page = &self.page_pool[pool_idx];
                let base = (page_idx as usize) << PAGE_SHIFT;
                let count = PAGE_SIZE.min(self.n.saturating_sub(base));
                for off in 0..count {
                    let d = page.dist[off];
                    if d.is_finite() {
                        out.push(((base + off) as NodeId, d, page.level[off]));
                    }
                }
            }
        }
        if !self.terminal_best.is_empty() {
            let mut by_node: FastMap<NodeId, (f64, u8)> = out.into_iter().map(|(n, d, h)| (n, (d, h))).collect();
            for (&v, &(td, th)) in &self.terminal_best {
                by_node
                    .entry(v)
                    .and_modify(|cur| {
                        if td < cur.0 || (td.to_bits() == cur.0.to_bits() && th < cur.1) {
                            *cur = (td, th);
                        }
                    })
                    .or_insert((td, th));
            }
            return by_node.into_iter().map(|(n, (d, h))| (n, d, h)).collect();
        }
        out
    }

    /// Cheapest cost to `v` within the hop limit, if reachable.
    #[must_use]
    pub fn cost(&self, v: NodeId) -> Option<f64> {
        if (v as usize) >= self.n {
            return None;
        }
        let d = self.best_terminal_label(v).0;
        if d.is_finite() { Some(d) } else { None }
    }

    /// Hop count of the path achieving [`Self::cost`].
    #[must_use]
    pub fn hop_count(&self, v: NodeId) -> u8 {
        if (v as usize) >= self.n {
            return 0;
        }
        self.best_terminal_label(v).1
    }

    /// Verified backward reconstruction of the cheapest path to `target`.
    #[must_use]
    pub fn path<F: HopFilter>(&mut self, view: View<'_, F>, target: NodeId) -> Option<Path> {
        self.path_masked(view, target, Mask::default())
    }

    /// Verified backward reconstruction matching a run that used `mask`.
    #[must_use]
    pub fn path_masked<F: HopFilter>(&mut self, view: View<'_, F>, target: NodeId, mask: Mask<'_>) -> Option<Path> {
        if (target as usize) >= view.node_count() {
            return None;
        }
        self.cost(target)?;
        if let Some(path) = self.walk_final(view, target, mask) {
            return Some(path);
        }
        self.fallbacks += 1;
        self.walk_history(view, target, mask)
    }

    fn walk_final<F: HopFilter>(&self, view: View<'_, F>, target: NodeId, mask: Mask<'_>) -> Option<Path> {
        let (target_cost, target_level) = self.best_terminal_label(target);
        let mut hops_rev: Vec<Hop> = Vec::new();
        let mut nodes_rev: Vec<NodeId> = vec![target];
        let (mut v, mut dv, mut lv) = (target, target_cost, target_level);
        while v != self.source {
            if lv == 0 {
                return None;
            }
            // Deterministic tie-break: smallest level, then smallest node id, then edge_type, then direction.
            let mut step: Option<(u8, NodeId, EdgeTypeId, bool, f64)> = None;
            let g = view.graph();
            g.for_each_arc(v, |u, code, arc| {
                if !view.code_allowed(code ^ FORWARD) || u == v {
                    return true;
                }
                let (du, lu) = self.get_label(u);
                if du.is_infinite() || lu >= lv {
                    return true;
                }
                let u_is_source = u == self.source && !mask.source_is_spur;
                if (u != self.source && view.is_hub(u))
                    || !view.hop_allowed_reverse_decoded(v, u, code, arc, u_is_source, v == target)
                {
                    return true;
                }
                let t = code & TYPE_MASK;
                let is_fwd_uv = (code & FORWARD) == 0;
                if u == self.source && mask.bans_first_hop(v, t, is_fwd_uv) {
                    return true;
                }
                let w = view.reverse_arc_weight_decoded(v, u, code, arc);
                if (du + w - dv).abs() <= cost_eps(dv) {
                    let candidate = (lu, u, t, is_fwd_uv, du);
                    if step.is_none_or(|best| {
                        (candidate.0, candidate.1, candidate.2, candidate.3) < (best.0, best.1, best.2, best.3)
                    }) {
                        step = Some(candidate);
                    }
                }
                true
            });
            if let Some(delta) = view.delta() {
                for darc in delta.delta_arcs(v) {
                    let code = darc.code;
                    if !view.code_allowed(code ^ FORWARD) {
                        continue;
                    }
                    let u = darc.target;
                    if u == v || (u as usize) >= view.node_count() {
                        continue;
                    }
                    let (du, lu) = self.get_label(u);
                    if du.is_infinite() || lu >= lv {
                        continue;
                    }
                    let u_is_source = u == self.source && !mask.source_is_spur;
                    if (u != self.source && view.is_hub(u))
                        || !view.delta_hop_allowed_reverse(v, darc, u_is_source, v == target)
                    {
                        continue;
                    }
                    let t = code & TYPE_MASK;
                    let is_fwd_uv = (code & FORWARD) == 0;
                    if u == self.source && mask.bans_first_hop(v, t, is_fwd_uv) {
                        continue;
                    }
                    let w = view.reverse_delta_arc_weight(v, darc);
                    if (du + w - dv).abs() <= cost_eps(dv) {
                        let candidate = (lu, u, t, is_fwd_uv, du);
                        if step.is_none_or(|best| {
                            (candidate.0, candidate.1, candidate.2, candidate.3) < (best.0, best.1, best.2, best.3)
                        }) {
                            step = Some(candidate);
                        }
                    }
                }
            }
            let (lu, u, edge_type, forward, du) = step?;
            hops_rev.push(Hop { from: u, to: v, edge_type, forward });
            nodes_rev.push(u);
            (v, dv, lv) = (u, du, lu);
        }
        Some(assemble(nodes_rev, hops_rev, target_cost))
    }

    fn walk_history<F: HopFilter>(&mut self, view: View<'_, F>, target: NodeId, mask: Mask<'_>) -> Option<Path> {
        if !self.superseded_sorted {
            self.superseded.sort_unstable_by_key(|e| (e.0, e.1));
            self.superseded_sorted = true;
        }
        let (target_cost, target_level) = self.best_terminal_label(target);
        let mut hops_rev: Vec<Hop> = Vec::new();
        let mut nodes_rev: Vec<NodeId> = vec![target];
        let (mut v, mut dv, mut lv) = (target, target_cost, target_level);
        while v != self.source {
            if lv == 0 {
                return None;
            }
            let mut step: Option<(u8, NodeId, EdgeTypeId, bool, f64)> = None;
            let g = view.graph();
            g.for_each_arc(v, |u, code, arc| {
                if u == v {
                    return true;
                }
                let u_is_source = u == self.source && !mask.source_is_spur;
                if (u != self.source && view.relay_blocked(u))
                    || !view.hop_allowed_reverse_decoded(v, u, code, arc, u_is_source, v == target)
                {
                    return true;
                }
                let t = code & TYPE_MASK;
                let is_fwd_uv = (code & FORWARD) == 0;
                if u == self.source && mask.bans_first_hop(v, t, is_fwd_uv) {
                    return true;
                }
                let Some((lu, ru)) = self.published(u, lv - 1) else {
                    return true;
                };
                let w = view.reverse_arc_weight_decoded(v, u, code, arc);
                if (lu + w - dv).abs() <= cost_eps(dv) {
                    let candidate = (ru, u, t, is_fwd_uv, lu);
                    if step.is_none_or(|best| {
                        (candidate.0, candidate.1, candidate.2, candidate.3) < (best.0, best.1, best.2, best.3)
                    }) {
                        step = Some(candidate);
                    }
                }
                true
            });
            if let Some(delta) = view.delta() {
                for darc in delta.delta_arcs(v) {
                    let u = darc.target;
                    if u == v || (u as usize) >= view.node_count() {
                        continue;
                    }
                    let u_is_source = u == self.source && !mask.source_is_spur;
                    if (u != self.source && view.relay_blocked(u))
                        || !view.delta_hop_allowed_reverse(v, darc, u_is_source, v == target)
                    {
                        continue;
                    }
                    let t = darc.edge_type();
                    let is_fwd_uv = !darc.is_forward();
                    if u == self.source && mask.bans_first_hop(v, t, is_fwd_uv) {
                        continue;
                    }
                    let Some((lu, ru)) = self.published(u, lv - 1) else {
                        continue;
                    };
                    let w = view.reverse_delta_arc_weight(v, darc);
                    if (lu + w - dv).abs() <= cost_eps(dv) {
                        let candidate = (ru, u, t, is_fwd_uv, lu);
                        if step.is_none_or(|best| {
                            (candidate.0, candidate.1, candidate.2, candidate.3) < (best.0, best.1, best.2, best.3)
                        }) {
                            step = Some(candidate);
                        }
                    }
                }
            }
            let (ru, u, edge_type, forward, lu) = step?;
            hops_rev.push(Hop { from: u, to: v, edge_type, forward });
            nodes_rev.push(u);
            (v, dv, lv) = (u, lu, ru);
        }
        Some(assemble(nodes_rev, hops_rev, target_cost))
    }

    fn published(&self, u: NodeId, upto: u8) -> Option<(f64, u8)> {
        let (d, l) = self.get_label(u);
        if d.is_infinite() {
            return None;
        }
        if l <= upto {
            return Some((d, l));
        }
        let from = self.superseded.partition_point(|e| e.0 < u);
        self.superseded[from..].iter().take_while(|e| e.0 == u && e.1 <= upto).last().map(|e| (e.2, e.1))
    }
}

fn assemble(mut nodes_rev: Vec<NodeId>, mut hops_rev: Vec<Hop>, cost: f64) -> Path {
    hops_rev.reverse();
    nodes_rev.reverse();
    Path { nodes: nodes_rev, hops: hops_rev, cost }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::graph::build_csr;
    use crate::schema::Schema;

    #[test]
    fn hop_limit_and_superseded_history_reconstruction() {
        // 0 --(10)--> 1 --(1)--> 2  (2 hops, cost 11)
        // 0 --(1)--> 3 --(1)--> 4 --(1)--> 1  (3 hops to 1, cost 3, overwrites 1's label!)
        // With max_hops = 3:
        // Round 1: 1=10 (l=1), 3=1 (l=1)
        // Round 2: 2=11 (l=2), 4=2 (l=2)
        // Round 3: 1=3 (l=3, overwrites l=1!), 2 cannot be improved in 3 hops!
        // Final labels have dist[1]=3 (l=3) > level[2]=2, so walk_final fails and walk_history
        // MUST reconstruct 0 -> 1 -> 2 using superseded (1, round=1, dist=10).
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let l = s.add_label("N", false).unwrap();
        let e = s.add_edge_type("E", 1.0, true).unwrap();
        let g = build_csr(
            &s,
            5,
            vec![l; 5],
            &[
                (0, 1, e, Some(10.0)),
                (1, 2, e, Some(1.0)),
                (0, 3, e, Some(1.0)),
                (3, 4, e, Some(1.0)),
                (4, 1, e, Some(1.0)),
            ],
            None,
        );
        let view = g.view(s.all_edge_types_mask(), 1000, Direction::Outgoing);
        let mut sc = Searcher::new(g.node_count());
        sc.run(view, 0, 50.0, 3);
        assert_eq!(sc.cost(2), Some(11.0));
        let path = sc.path(view, 2).expect("must reconstruct via superseded history");
        assert_eq!(path.nodes, vec![0, 1, 2]);
        assert!((path.cost - 11.0).abs() < 1e-9);
        assert!(sc.fallbacks() >= 1);
    }

    #[test]
    fn directed_asymmetric_and_fractional_weights_with_potential() {
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let l = s.add_label("Account", false).unwrap();
        let e = s.add_edge_type_with_reverse("PAY", 0.25, true, Some(5.0)).unwrap();
        // 0 -> 1 -> 2 (forward cost 0.50; reverse cost 10.0)
        // 0 <- 3 <- 2 (outgoing from 0 cannot go via 3; undirected via 3 costs 10.0)
        let g =
            build_csr(&s, 4, vec![l; 4], &[(0, 1, e, None), (1, 2, e, None), (2, 3, e, None), (3, 0, e, None)], None);

        let out = g.view(s.all_edge_types_mask(), 1000, Direction::Outgoing);
        let pot = Potential::build(out, &[2], 10.0, 1000, 10_000).expect("potential");
        let mut sc = Searcher::new(g.node_count());
        sc.run_to_with_cancel(out, 0, 2, 10.0, 4, Mask::default(), Some(&pot), CancelToken::none());
        let p = sc.path(out, 2).expect("outgoing path");
        assert_eq!(p.nodes, vec![0, 1, 2]);
        assert!((p.cost - 0.5).abs() < 1e-9);

        // Undirected reverse direction 2 -> 0: 2->3->0 costs 0.50 (both forward), whereas 2->1->0 costs 10.0 (both reverse).
        let undir = g.view(s.all_edge_types_mask(), 1000, Direction::Undirected);
        let pot2 = Potential::build(undir, &[0], 10.0, 1000, 10_000).expect("potential");
        sc.run_to_with_cancel(undir, 2, 0, 10.0, 4, Mask::default(), Some(&pot2), CancelToken::none());
        let p2 = sc.path(undir, 0).expect("undirected asymmetric path");
        assert_eq!(p2.nodes, vec![2, 3, 0]);
        assert!((p2.cost - 0.5).abs() < 1e-9);
    }

    #[test]
    fn cooperative_cancellation_stops_search() {
        let mut s = Schema::new(0.0);
        let l = s.add_label("N", false).unwrap();
        let e = s.add_edge_type("E", 1.0, false).unwrap();
        let g = build_csr(&s, 3, vec![l; 3], &[(0, 1, e, None), (1, 2, e, None)], None);
        let view = g.view(s.all_edge_types_mask(), 1000, Direction::Undirected);
        let flag = AtomicBool::new(true);
        let mut sc = Searcher::new(g.node_count());
        let stats = sc.run_to_with_cancel(view, 0, 2, 10.0, 4, Mask::default(), None, CancelToken::from_flag(&flag));
        assert!(stats.cancelled);
        assert!(sc.cost(2).is_none());
    }

    #[test]
    fn lazy_dense_allocation_stays_unallocated_for_sparse_and_spills_cleanly() {
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let l = s.add_label("N", false).unwrap();
        let e = s.add_edge_type("E", 1.0, false).unwrap();
        let n = 100usize;
        let edges: Vec<_> = (0..n as NodeId - 1).map(|u| (u, u + 1, e, None)).collect();
        let g = build_csr(&s, n, vec![l; n], &edges, None);
        let view = g.view(s.all_edge_types_mask(), 1000, Direction::Undirected);

        let mut sc = Searcher::new(100_000);
        assert_eq!(sc.capacity(), 100_000);
        assert_eq!(Searcher::fixed_bytes(100_000), 900_000);
        assert_eq!(sc.resident_bytes(), 0);
        assert!(sc.cost(0).is_none());
        assert_eq!(sc.hop_count(0), 0);
        assert!(sc.settled_entries().is_empty());
        sc.release();

        // Sparse query must NOT allocate paged dense structures.
        sc.run_to(view, 0, 3, 10.0, 4, Mask::default());
        assert_eq!(sc.cost(3), Some(3.0));
        assert!(!sc.dense_allocated());
        assert_eq!(sc.dense_pages_allocated(), 0);
        assert!(sc.resident_bytes() < 64_000);
        sc.release();
        assert!(!sc.dense_allocated());

        // Forcing spill to paged dense allocates only touched 256-node pages (far less than 9 * N!).
        sc.set_sparse_max_cap(16);
        sc.run_to(view, 0, 25, 40.0, 30, Mask::default());
        assert_eq!(sc.cost(25), Some(25.0));
        assert!(sc.dense_allocated());
        assert_eq!(sc.dense_pages_allocated(), 1);
        assert!(sc.resident_bytes() < 32_000, "paged dense should stay tiny, got {}", sc.resident_bytes());
        sc.release();
        assert!(!sc.dense_allocated());
        assert_eq!(sc.dense_pages_allocated(), 0);

        // After spilling to dense and releasing, subsequent sparse queries work cleanly.
        sc.set_sparse_max_cap(SPARSE_MAX_CAP);
        sc.run_to(view, 0, 2, 10.0, 4, Mask::default());
        assert_eq!(sc.cost(2), Some(2.0));
        assert!(sc.cost(25).is_none());

        // Direct-dense mode (`sparse_max_cap == 0`) lazily allocates on first run and resets cleanly.
        let mut dense_sc = Searcher::new(n);
        assert!(!dense_sc.dense_allocated());
        dense_sc.set_sparse_max_cap(0);
        dense_sc.run_to(view, 0, 5, 10.0, 6, Mask::default());
        assert!(dense_sc.dense_allocated());
        assert_eq!(dense_sc.dense_pages_allocated(), 1);
        assert_eq!(dense_sc.cost(5), Some(5.0));
        dense_sc.release();
        assert!(!dense_sc.dense_allocated());
        assert!(dense_sc.cost(5).is_none());
        assert!(dense_sc.settled_entries().is_empty());

        // Empty 0-node graph never panics on new/run/cost/settled_entries/release.
        let g0 = build_csr(&s, 0, Vec::new(), &[], None);
        let view0 = g0.view(s.all_edge_types_mask(), 1000, Direction::Undirected);
        let mut sc0 = Searcher::new(0);
        let stats0 = sc0.run_to(view0, 0, 0, 10.0, 4, Mask::default());
        assert_eq!(stats0.settled, 0);
        assert!(sc0.cost(0).is_none());
        assert!(sc0.settled_entries().is_empty());
        sc0.release();
    }

    #[test]
    fn sparse_only_mode_blocks_spill_without_allocating_dense_arrays() {
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let l = s.add_label("N", false).unwrap();
        let e = s.add_edge_type("E", 1.0, false).unwrap();
        let n = 100usize;
        let edges: Vec<_> = (0..n as NodeId - 1).map(|u| (u, u + 1, e, None)).collect();
        let g = build_csr(&s, n, vec![l; n], &edges, None);
        let view = g.view(s.all_edge_types_mask(), 1000, Direction::Undirected);

        let mut sc = Searcher::new(100_000);
        sc.set_allow_dense_spill(false);
        sc.set_sparse_max_cap(32);
        assert!(!sc.allow_dense_spill());

        // Small search (< 16 settled) succeeds in sparse-only mode without spilling.
        let small = sc.run_to(view, 0, 5, 10.0, 6, Mask::default());
        assert!(!small.spilled_blocked);
        assert!(!sc.dense_allocated());
        assert_eq!(sc.cost(5), Some(5.0));

        // Larger search (> 16 settled) aborts cleanly with spilled_blocked=true and zero dense allocation.
        let blocked = sc.run_to(view, 0, 40, 50.0, 45, Mask::default());
        assert!(blocked.spilled_blocked);
        assert!(!blocked.cancelled);
        assert!(!sc.dense_allocated());
        assert_eq!(sc.dense_pages_allocated(), 0);

        // Subsequent small sparse search after a blocked spill resets cleanly and succeeds.
        let after = sc.run_to(view, 0, 4, 10.0, 5, Mask::default());
        assert!(!after.spilled_blocked);
        assert!(!sc.dense_allocated());
        assert_eq!(sc.cost(4), Some(4.0));

        // Re-running with dense spill enabled completes the full path.
        let mut dense_sc = Searcher::new(100_000);
        dense_sc.set_sparse_max_cap(32);
        let promoted = dense_sc.run_to(view, 0, 40, 50.0, 45, Mask::default());
        assert!(!promoted.spilled_blocked);
        assert!(dense_sc.dense_allocated());
        assert_eq!(dense_sc.cost(40), Some(40.0));

        // Non-power-of-two caps (e.g. 24, 100) normalize safely to a power of two and never hang.
        let mut odd_sc = Searcher::new(100_000);
        odd_sc.set_allow_dense_spill(false);
        odd_sc.set_sparse_max_cap(24);
        assert_eq!(odd_sc.sparse_max_cap, 16);
        let odd_ok = odd_sc.run_to(view, 0, 5, 10.0, 6, Mask::default());
        assert!(!odd_ok.spilled_blocked);
        assert_eq!(odd_sc.cost(5), Some(5.0));
        let odd_blocked = odd_sc.run_to(view, 0, 20, 30.0, 25, Mask::default());
        assert!(odd_blocked.spilled_blocked);
        assert!(!odd_sc.dense_allocated());

        odd_sc.set_sparse_max_cap(100);
        assert_eq!(odd_sc.sparse_max_cap, 64);
        let odd_64 = odd_sc.run_to(view, 0, 20, 30.0, 25, Mask::default());
        assert!(!odd_64.spilled_blocked);
        assert_eq!(odd_sc.cost(20), Some(20.0));
    }

    #[test]
    fn large_weight_cost_eps_astar_optimality_and_simple_fast_cancel() {
        // Large weights (~1e8) have f64 ULP ~1.5e-8 > 1e-9; scale-aware cost_eps must preserve
        // A* optimality and predecessor verification in walk_final and walk_history.
        let mut s = Schema::new(0.5);
        s.tie_break_eps = 1e-7;
        let lbl = s.add_label("Node", true).unwrap();
        let e = s.add_edge_type("BIG", 1e8, true).unwrap();
        // 0 -> 1 -> 2 -> 3 (each ~1e8 + penalty) vs 0 -> 4 -> 3 (higher total weight).
        let edges = vec![
            (0, 1, e, None),
            (1, 2, e, None),
            (2, 3, e, None),
            (0, 4, e, None),
            (4, 3, e, None),
            (1, 5, e, None),
            (1, 6, e, None),
            (1, 7, e, None),
        ];
        let g = build_csr(&s, 8, vec![lbl; 8], &edges, None);
        let view = g.view(s.all_edge_types_mask(), 1000, Direction::Outgoing);

        let mut sc = Searcher::new(g.node_count());
        let flag = AtomicBool::new(false);
        let token = CancelToken::from_flag(&flag);

        // Run simple_fast path with an enabled (non-cancelled) CancelToken and penalties.
        let st_fast = sc.run_to_with_cancel(view, 0, 3, 4e8, 4, Mask::default(), None, token);
        assert!(!st_fast.cancelled);
        let p_fast = sc.path(view, 3).expect("reconstruct large-weight path via simple_fast");
        assert_eq!(p_fast.nodes, vec![0, 4, 3]);

        // Also test explicit 1e8 weights with reverse A* Potential on a 3-hop path.
        let mut s2 = Schema::new(0.0);
        s2.tie_break_eps = 0.0;
        let l2 = s2.add_label("N", false).unwrap();
        let e2 = s2.add_edge_type("W", 1.0, true).unwrap();
        // Optimal: 0 -> 1 -> 2 -> 3 (cost 3e8 + 0.3); decoy: 0 -> 4 -> 3 (cost 3e8 + 1.0).
        let g2 = build_csr(
            &s2,
            5,
            vec![l2; 5],
            &[
                (0, 1, e2, Some(1e8)),
                (1, 2, e2, Some(1e8)),
                (2, 3, e2, Some(1e8)),
                (0, 4, e2, Some(1.5e8)),
                (4, 3, e2, Some(1.6e8)),
            ],
            None,
        );
        let v2 = g2.view(s2.all_edge_types_mask(), 1000, Direction::Outgoing);
        let pot = Potential::build(v2, &[3], 4e8, 1000, 10_000).expect("large-weight potential");
        let mut sc2 = Searcher::new(g2.node_count());
        sc2.run_to_with_cancel(v2, 0, 3, 3.05e8, 4, Mask::default(), Some(&pot), CancelToken::none());
        let p2 = sc2.path(v2, 3).expect("optimal large-weight path under A*");
        assert_eq!(p2.nodes, vec![0, 1, 2, 3]);
        assert!((p2.cost - 3e8).abs() <= cost_eps(3e8));

        // fixed_bytes saturates instead of overflowing on 32-bit/extreme inputs.
        assert_eq!(Searcher::fixed_bytes(usize::MAX), usize::MAX);
    }

    #[test]
    fn paged_dense_max_dense_bytes_enforced_across_all_paths() {
        // Chain of 1024 nodes spanning 4 dense pages (256 nodes/page * 2304 B = 9216 B + 16 B dir).
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let l = s.add_label("N", false).unwrap();
        let e = s.add_edge_type("E", 1.0, false).unwrap();
        let n = 1024usize;
        let edges: Vec<_> = (0..n as NodeId - 1).map(|u| (u, u + 1, e, None)).collect();
        let g = build_csr(&s, n, vec![l; n], &edges, None);
        let view = g.view(s.all_edge_types_mask(), 1000, Direction::Undirected);

        // 1. Direct dense mode (`sparse_max_cap == 0`) with tiny cap blocks at directory allocation.
        let mut sc = Searcher::new(n);
        sc.set_sparse_max_cap(0);
        sc.set_max_dense_bytes(8); // smaller than 4*4 = 16 B page_dir
        let st_dir = sc.run(view, 0, 1000.0, 10);
        assert!(st_dir.spilled_blocked);
        assert!(!sc.dense_allocated());

        // 2. Direct dense mode with budget for 1 page (16 B dir + 2304 B = 2320 B) aborts cleanly
        //    mid-search inside `relax_label_dense` when crossing into page 1 (node 256)!
        sc.set_max_dense_bytes(16 + std::mem::size_of::<DensePage>());
        let st_mid = sc.run(view, 0, 1000.0, 255);
        assert!(!st_mid.spilled_blocked, "255 hops stays inside page 0 (nodes 0..=255)");
        assert_eq!(sc.dense_pages_allocated(), 1);
        assert_eq!(sc.cost(255), Some(255.0));

        let st_cross = sc.run(view, 0, 1000.0, 255); // sanity repeat with recycled page
        assert!(!st_cross.spilled_blocked);

        // Now connect 0 -> 300 so a 2-hop search touches page 0 and page 1 inside `relax_row_fast`.
        let mut edges2 = edges.clone();
        edges2.push((1, 300, e, None));
        let g2 = build_csr(&s, n, vec![l; n], &edges2, None);
        let view2 = g2.view(s.all_edge_types_mask(), 1000, Direction::Undirected);
        let st_dense_abort = sc.run(view2, 0, 1000.0, 3);
        assert!(st_dense_abort.spilled_blocked, "dense relax_row_fast MUST abort when hitting max_dense_bytes");
        assert_eq!(sc.dense_pages_allocated(), 1);

        // 3. Spill-from-sparse path hitting max_dense_bytes mid-spill resets cleanly and recovers.
        let mut sc_spill = Searcher::new(n);
        sc_spill.set_sparse_max_cap(16);
        sc_spill.set_max_dense_bytes(16 + std::mem::size_of::<DensePage>());
        // Build edges touching nodes across 2 different pages before spill triggers (page 0 and page 2).
        let mut spread_edges = Vec::new();
        for k in 1..20u32 {
            spread_edges.push((0, k * 30, e, None)); // spans nodes 30..570 -> pages 0, 1, 2
        }
        let g_spread = build_csr(&s, n, vec![l; n], &spread_edges, None);
        let v_spread = g_spread.view(s.all_edge_types_mask(), 1000, Direction::Undirected);
        let st_spill_abort = sc_spill.run(v_spread, 0, 100.0, 2);
        assert!(st_spill_abort.spilled_blocked);
        // Raising the budget allows the very next run on the same Searcher to succeed cleanly!
        sc_spill.set_max_dense_bytes(usize::MAX);
        let st_ok = sc_spill.run(v_spread, 0, 100.0, 2);
        assert!(!st_ok.spilled_blocked);
        assert_eq!(sc_spill.cost(570), Some(1.0));
        assert_eq!(sc_spill.settled_entries().len(), 20);
        sc_spill.release();
        assert!(!sc_spill.dense_allocated());
        assert_eq!(sc_spill.dense_pages_allocated(), 0);

        // 4. Lowering max_dense_bytes between searches trims idle pooled pages, and growing onto a
        //    larger graph after dense allocation resizes page_dir safely.
        let mut sc_reuse = Searcher::new(256);
        sc_reuse.set_sparse_max_cap(0);
        let st_small = sc_reuse.run(v_spread, 0, 100.0, 2); // graph has 1024 nodes -> grows from 256 to 1024!
        assert!(!st_small.spilled_blocked);
        assert!(sc_reuse.dense_pages_allocated() >= 3);
        assert_eq!(sc_reuse.cost(570), Some(1.0));

        // Lower budget to 1 page: next run resets dirty pages and trims page_pool down to <= 1 page.
        sc_reuse.set_max_dense_bytes(16 + std::mem::size_of::<DensePage>());
        let st_trimmed = sc_reuse.run(view, 0, 100.0, 10);
        assert!(!st_trimmed.spilled_blocked);
        assert_eq!(sc_reuse.dense_pages_allocated(), 1);
        assert_eq!(sc_reuse.cost(10), Some(10.0));

        // Lower budget to 0: next run drops dense directory & pages and aborts cleanly.
        sc_reuse.set_max_dense_bytes(0);
        let st_zero = sc_reuse.run(view, 0, 100.0, 10);
        assert!(st_zero.spilled_blocked);
        assert!(!sc_reuse.dense_allocated());
        assert_eq!(sc_reuse.dense_pages_allocated(), 0);
    }
}
