use super::arena::{PAGE_SHIFT, PAGE_SIZE};
use super::{EMPTY_SLOT, Hop, Mask, Path, Searcher, cost_eps};
use crate::graph::{FORWARD, HopFilter, NodeId, TYPE_MASK, View};
use crate::hash::FastMap;
use crate::schema::EdgeTypeId;

impl Searcher {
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
                        #[expect(
                            clippy::cast_possible_truncation,
                            reason = "node count <= u32::MAX so dense page node index fits in NodeId"
                        )]
                        let node_id = (base + off) as NodeId;
                        out.push((node_id, d, page.level[off]));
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

    #[expect(
        clippy::many_single_char_names,
        reason = "path reconstruction uses standard graph notation (u, v, g, t, w)"
    )]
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

    #[expect(
        clippy::many_single_char_names,
        reason = "path reconstruction uses standard graph notation (u, v, g, t, w)"
    )]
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
