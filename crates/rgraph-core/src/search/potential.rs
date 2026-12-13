use std::collections::BinaryHeap;

use super::{EMPTY_SLOT, cost_eps, sparse_hash};
use crate::csr_codec::{self, RowRuns};
use crate::graph::{CancelToken, CsrStorage, Graph, HopFilter, NodeId, TYPE_MASK, View, arc_code};
use crate::schema::{Direction, MAX_EDGE_TYPES};

/// Cumulative edge-type bitmasks sorted by base weight for one traversal orientation.
#[derive(Clone, Copy)]
pub(super) struct OrientedThresholds {
    entries: [(f64, u64); MAX_EDGE_TYPES],
    len: usize,
    pub(super) min_weight: f64,
    pub(super) max_weight: f64,
    pub(super) all_mask: u64,
    pub(super) has_explicit_weights: bool,
    pub(super) min_explicit_weight: f64,
}

impl OrientedThresholds {
    fn build(g: &Graph, allowed_types: u64, forward: bool, delta_min_explicit: f64) -> Self {
        let count = u8::try_from(g.edge_type_count()).unwrap_or(64);
        let mut pairs = [(0.0f64, 0u8); MAX_EDGE_TYPES];
        let mut n = 0usize;
        for t in 0..count {
            if (allowed_types & (1u64 << t)) != 0 {
                pairs[n] = (g.base_weight(t, forward), t);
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
    pub(super) fn mask_for(&self, rem: f64) -> u64 {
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
pub(super) struct TypeThresholds {
    /// `[0]` = stored reverse arcs (`FORWARD == 0`), `[1]` = stored forward arcs (`FORWARD != 0`).
    pub(super) by_dir: [OrientedThresholds; 2],
}

impl TypeThresholds {
    pub(super) fn for_view<F: HopFilter>(gv: View<'_, F>) -> Self {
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
    pub(super) fn for_reverse_view<F: HopFilter>(gv: View<'_, F>) -> Self {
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
    pub(super) fn is_empty(&self) -> bool {
        (self.by_dir[0].all_mask | self.by_dir[1].all_mask) == 0
    }

    #[inline]
    pub(super) fn masks_for(&self, rem: f64) -> ([u64; 2], bool) {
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
    #[expect(
        clippy::cast_possible_truncation,
        reason = "A* heuristic potential intentionally stores a floor-rounded f32 lower bound"
    )]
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
    #[expect(
        clippy::too_many_lines,
        reason = "multi-step routine kept inline for sequential readability and performance"
    )]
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
                                    let t_u8 = u8::try_from(m.trailing_zeros()).unwrap_or(0);
                                    let t = usize::from(t_u8);
                                    m &= m - 1;
                                    let code = arc_code(t_u8, is_fwd != 0);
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
                                    let w_deg_cap = if is_fwd != 0
                                        && (limited_mask & bit) != 0
                                        && let Some(r) = rules
                                    {
                                        hub_threshold.min(r.limit[t])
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
                                let w_deg_cap = if is_fwd != 0
                                    && (limited_mask & bit) != 0
                                    && let Some(r) = rules
                                {
                                    hub_threshold.min(r.limit[t])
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
                            && delta.is_base_arc_deleted(w, u, code & TYPE_MASK, is_fwd == 0)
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
                        let w_deg_cap = if is_fwd != 0
                            && (limited_mask & bit) != 0
                            && let Some(r) = rules
                        {
                            hub_threshold.min(r.limit[t])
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
                    #[expect(
                        clippy::cast_possible_truncation,
                        reason = "CSR arc offsets are validated <= usize::MAX at snapshot load"
                    )]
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
                        let w_deg_cap = if is_fwd != 0
                            && (limited_mask & bit) != 0
                            && let Some(r) = rules
                        {
                            hub_threshold.min(r.limit[t])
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
                                    && delta.is_base_arc_deleted(w, u, code & TYPE_MASK, is_fwd == 0)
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
                let w_deg_cap = if is_fwd != 0
                    && (limited_mask & bit) != 0
                    && let Some(r) = rules
                {
                    hub_threshold.min(r.limit[t])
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
