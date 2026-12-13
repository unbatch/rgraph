//! Hop-bounded path enumeration (`allShortestPaths` and `min_hops..=max_hops` pattern paths).
//!
//! Unlike [`crate::yen`] (which ranks strictly by weight within a cost ceiling), enumeration
//! filters by **hop count** and orders discovered paths deterministically by weight:
//!
//! - `shortest_only = true`: balanced bidirectional BFS discovers the minimum hop length `l`
//!   (`min_hops <= l <= max_hops`) having at least one path passing [`PathFilter`], then builds
//!   an exact layered state DAG and extracts simple paths in non-decreasing cost order.
//! - `shortest_only = false`: builds a reverse BFS distance table up to `floor(max_hops / 2)`
//!   from `target`, then runs guided simple-path DFS from `source` bounded by relaxation budget,
//!   recorded-path cap, and [`CancelToken`].
//!
//! Supports directed and undirected views, arbitrary positive weights, [`HopFilter`], and
//! [`PathFilter`].

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::collections::hash_map::Entry as Slot;

use crate::graph::{CancelToken, HopFilter, NodeId, PathFilter, View, arc_code};
use crate::hash::{FastMap, FastSet};
use crate::schema::EdgeTypeId;
use crate::search::{Hop, Path};

/// Bounds for path enumeration.
#[derive(Debug, Clone, Copy)]
pub struct Bounds {
    /// Minimum hops (`1` allows direct edges).
    pub min_hops: u8,
    /// Maximum hops.
    pub max_hops: u8,
    /// Maximum paths returned after ordering by cost.
    pub limit: usize,
    /// If `true`, return only paths of the minimum hop count (`>= min_hops`) that pass filtering.
    pub shortest_only: bool,
    /// Relaxation budget (`0` selects [`Bounds::DEFAULT_BUDGET`]).
    pub budget: u64,
}

impl Bounds {
    pub const DEFAULT_BUDGET: u64 = 4_000_000;

    #[must_use]
    pub const fn effective_budget(self) -> u64 {
        if self.budget == 0 { Self::DEFAULT_BUDGET } else { self.budget }
    }
}

/// Output of [`enumerate`] / [`enumerate_with_cancel`].
#[derive(Debug, Default, Clone)]
pub struct Enumerated {
    pub paths: Vec<Path>,
    /// `true` if budget, recorded-path cap, cancellation, or `limit` cut off remaining paths.
    pub truncated: bool,
    /// `true` if stopped early due to [`CancelToken`].
    pub cancelled: bool,
    pub relaxed: u64,
    pub rejected: u64,
}

const WALK_SHARE_DIVISOR: u64 = 4;
const MAX_RECORDED_PATHS: usize = 100_000;
const COST_EPS: f64 = 1e-9;

struct Budget<'a> {
    left: u64,
    reserve: u64,
    relaxed: u64,
    max_paths: usize,
    cancel: CancelToken<'a>,
    cancelled: bool,
}

impl<'a> Budget<'a> {
    fn new(total: u64, cancel: CancelToken<'a>) -> Self {
        Self {
            left: total,
            reserve: total / WALK_SHARE_DIVISOR,
            relaxed: 0,
            max_paths: MAX_RECORDED_PATHS,
            cancel,
            cancelled: false,
        }
    }

    #[inline]
    fn check_cancel(&mut self) -> bool {
        if self.relaxed.trailing_zeros() >= 10 && self.cancel.is_cancelled() {
            self.cancelled = true;
            return true;
        }
        self.cancelled
    }

    #[inline]
    fn table(&mut self) -> bool {
        if self.left <= self.reserve || self.check_cancel() {
            return false;
        }
        self.left -= 1;
        self.relaxed += 1;
        true
    }

    #[inline]
    fn walk(&mut self) -> bool {
        if self.left == 0 || self.check_cancel() {
            return false;
        }
        self.left -= 1;
        self.relaxed += 1;
        true
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum PathKey {
    Inline { len: u8, pairs: [(NodeId, EdgeTypeId); 8] },
    Heap(Vec<(NodeId, EdgeTypeId)>),
}

fn path_key(nodes: &[NodeId], hops: &[Hop]) -> PathKey {
    if nodes.len() <= 8 {
        let mut pairs = [(0u32, u8::MAX); 8];
        for (i, &n) in nodes.iter().enumerate() {
            pairs[i] = (n, hops.get(i).map_or(u8::MAX, |h| arc_code(h.edge_type, h.forward)));
        }
        PathKey::Inline { len: u8::try_from(nodes.len()).unwrap_or(8), pairs }
    } else {
        PathKey::Heap(
            nodes
                .iter()
                .copied()
                .zip(hops.iter().map(|h| arc_code(h.edge_type, h.forward)).chain(std::iter::once(u8::MAX)))
                .collect(),
        )
    }
}

fn by_cost(a: &Path, b: &Path) -> Ordering {
    a.cost
        .total_cmp(&b.cost)
        .then_with(|| a.nodes.len().cmp(&b.nodes.len()))
        .then_with(|| a.nodes.cmp(&b.nodes))
        .then_with(|| {
            a.hops.iter().map(|h| (h.edge_type, h.forward)).cmp(b.hops.iter().map(|h| (h.edge_type, h.forward)))
        })
}

/// BFS distance ball from one endpoint (either forward from `source` or reverse from `target`).
struct Ball {
    root: NodeId,
    other: NodeId,
    is_forward: bool,
    dist: FastMap<NodeId, u8>,
    frontier: Vec<NodeId>,
    depth: u8,
    complete: bool,
}

impl Ball {
    fn new(root: NodeId, other: NodeId, is_forward: bool) -> Self {
        let mut dist = FastMap::default();
        dist.insert(root, 0);
        Self { root, other, is_forward, dist, frontier: vec![root], depth: 0, complete: true }
    }

    fn next_cost<F: HopFilter>(&self, gv: View<'_, F>) -> usize {
        self.frontier
            .iter()
            .filter(|&&u| u == self.root || (u != self.other && !gv.relay_blocked(u)))
            .map(|&u| gv.row_arc_count(u) + gv.delta().map_or(0, |d| d.delta_arcs(u).len()))
            .sum()
    }

    fn grow<F: HopFilter>(&mut self, gv: View<'_, F>, budget: &mut Budget<'_>) -> bool {
        if !self.complete || self.frontier.is_empty() {
            return false;
        }
        let next_depth = self.depth.saturating_add(1);
        let mut next_frontier = Vec::new();
        for &u in &self.frontier {
            let at_root = u == self.root;
            if !at_root && (u == self.other || gv.relay_blocked(u)) {
                continue;
            }
            let mut aborted = false;
            gv.graph().for_each_arc(u, |v, code, arc| {
                if !budget.table() {
                    self.complete = false;
                    aborted = true;
                    return false;
                }
                if v == u {
                    return true;
                }
                let allowed = if self.is_forward {
                    gv.hop_allowed_decoded(u, v, code, arc, at_root, v == self.other)
                } else {
                    // Walking backwards from `u` toward `v` represents forward hop `v -> u`.
                    gv.hop_allowed_reverse_decoded(u, v, code, arc, v == self.other, at_root)
                };
                if !allowed {
                    return true;
                }
                if let Slot::Vacant(slot) = self.dist.entry(v) {
                    slot.insert(next_depth);
                    next_frontier.push(v);
                }
                true
            });
            if aborted {
                return false;
            }
            if let Some(delta) = gv.delta() {
                for darc in delta.delta_arcs(u) {
                    if !budget.table() {
                        self.complete = false;
                        return false;
                    }
                    let v = darc.target;
                    if v == u || (v as usize) >= gv.node_count() {
                        continue;
                    }
                    let allowed = if self.is_forward {
                        gv.delta_hop_allowed(u, darc, at_root, v == self.other)
                    } else {
                        gv.delta_hop_allowed_reverse(u, darc, v == self.other, at_root)
                    };
                    if !allowed {
                        continue;
                    }
                    if let Slot::Vacant(slot) = self.dist.entry(v) {
                        slot.insert(next_depth);
                        next_frontier.push(v);
                    }
                }
            }
        }
        self.depth = next_depth;
        self.frontier = next_frontier;
        true
    }

    #[inline]
    fn get(&self, v: NodeId) -> Option<u8> {
        self.dist.get(&v).copied()
    }
}

/// Enumerate simple paths between `source` and `target` under `bounds`.
#[must_use]
pub fn enumerate<F: HopFilter, P: PathFilter + ?Sized>(
    gv: View<'_, F>,
    path_filter: &P,
    source: NodeId,
    target: NodeId,
    bounds: Bounds,
) -> Enumerated {
    enumerate_with_cancel(gv, path_filter, source, target, bounds, CancelToken::none())
}

/// [`enumerate`] with cooperative cancellation via [`CancelToken`].
#[must_use]
pub fn enumerate_with_cancel<F: HopFilter, P: PathFilter + ?Sized>(
    gv: View<'_, F>,
    path_filter: &P,
    source: NodeId,
    target: NodeId,
    bounds: Bounds,
    cancel: CancelToken<'_>,
) -> Enumerated {
    let mut out = Enumerated::default();
    let n = gv.node_count();
    if (source as usize) >= n
        || (target as usize) >= n
        || bounds.limit == 0
        || bounds.max_hops == 0
        || bounds.min_hops > bounds.max_hops
        || source == target
    {
        return out;
    }
    if cancel.is_cancelled() {
        out.cancelled = true;
        out.truncated = true;
        return out;
    }
    let min_hops = bounds.min_hops.max(1);
    let mut budget = Budget::new(bounds.effective_budget(), cancel);

    if bounds.shortest_only {
        run_shortest(gv, path_filter, source, target, min_hops, bounds.max_hops, bounds.limit, &mut budget, &mut out);
    } else {
        run_pattern(gv, path_filter, source, target, min_hops, bounds.max_hops, bounds.limit, &mut budget, &mut out);
    }

    out.relaxed = budget.relaxed;
    out.cancelled = budget.cancelled;
    if budget.cancelled {
        out.truncated = true;
    }
    out
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
#[expect(
    clippy::too_many_arguments,
    reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
)]
fn run_shortest<F: HopFilter, P: PathFilter + ?Sized>(
    gv: View<'_, F>,
    path_filter: &P,
    source: NodeId,
    target: NodeId,
    min_hops: u8,
    max_hops: u8,
    limit: usize,
    budget: &mut Budget<'_>,
    out: &mut Enumerated,
) {
    let mut fwd = Ball::new(source, target, true);
    let mut rev = Ball::new(target, source, false);

    // Balanced bidirectional BFS to find the shortest reachable distance within `max_hops`.
    // We intentionally do NOT filter by `min_hops` here: even if every vertex's shortest-walk
    // meeting depth is `< min_hops` (due to shortcuts), a simple path of length `>= min_hops`
    // may still exist and will be discovered when enumerating `start_len..=max_hops`.
    let mut best_meet: Option<u8> = None;
    while fwd.depth.saturating_add(rev.depth) < max_hops {
        if let Some(d) = best_meet
            && fwd.depth.saturating_add(rev.depth) >= d.max(min_hops)
        {
            break;
        }
        let grow_fwd = if fwd.frontier.is_empty() && rev.frontier.is_empty() {
            break;
        } else if fwd.frontier.is_empty() {
            false
        } else if rev.frontier.is_empty() {
            true
        } else {
            fwd.next_cost(gv) <= rev.next_cost(gv)
        };

        if grow_fwd {
            if !fwd.grow(gv, budget) {
                out.truncated = true;
                break;
            }
            for &v in &fwd.frontier {
                if let Some(rd) = rev.get(v) {
                    let total = fwd.depth.saturating_add(rd);
                    if total <= max_hops {
                        best_meet = Some(best_meet.map_or(total, |cur| cur.min(total)));
                    }
                }
            }
        } else {
            if !rev.grow(gv, budget) {
                out.truncated = true;
                break;
            }
            for &v in &rev.frontier {
                if let Some(fd) = fwd.get(v) {
                    let total = fd.saturating_add(rev.depth);
                    if total <= max_hops {
                        best_meet = Some(best_meet.map_or(total, |cur| cur.min(total)));
                    }
                }
            }
        }
    }

    let start_len = if let Some(d) = best_meet {
        // If bidirectional BFS stopped early due to table budget before exhausting all layers
        // below `d`, a shorter path in `min_hops..d` may still exist.
        if out.truncated && fwd.depth.saturating_add(rev.depth) < d { min_hops } else { d.max(min_hops) }
    } else {
        if !out.truncated {
            // No path within max_hops exists.
            return;
        }
        min_hops
    };

    for len in start_len..=max_hops {
        if budget.cancelled {
            return;
        }
        // Ensure fwd.depth + rev.depth >= len so every layer has exact distance guidance.
        while fwd.depth.saturating_add(rev.depth) < len {
            let grow_fwd = if fwd.frontier.is_empty() && rev.frontier.is_empty() {
                break;
            } else if fwd.frontier.is_empty() {
                false
            } else if rev.frontier.is_empty() {
                true
            } else {
                fwd.next_cost(gv) <= rev.next_cost(gv)
            };
            let ok = if grow_fwd { fwd.grow(gv, budget) } else { rev.grow(gv, budget) };
            if !ok {
                out.truncated = true;
                break;
            }
        }

        let mut layer_paths = Vec::new();
        let mut layer_truncated = false;
        let mut layer_rejected = 0u64;
        enumerate_exact_length(
            gv,
            path_filter,
            source,
            target,
            len,
            &fwd,
            &rev,
            limit,
            budget,
            &mut layer_paths,
            &mut layer_truncated,
            &mut layer_rejected,
        );
        out.rejected += layer_rejected;
        if !layer_paths.is_empty() {
            out.paths = layer_paths;
            out.truncated |= layer_truncated;
            return;
        }
        if layer_truncated || budget.cancelled {
            out.truncated = true;
            return;
        }
    }
}

type LayerAdj = FastMap<NodeId, Vec<(NodeId, EdgeTypeId, bool, f64)>>;

struct DagState {
    est: f64,
    cost: f64,
    nodes: Vec<NodeId>,
    hops: Vec<Hop>,
}

impl PartialEq for DagState {
    fn eq(&self, other: &Self) -> bool {
        self.est.to_bits() == other.est.to_bits() && self.nodes == other.nodes && self.hops == other.hops
    }
}

impl Eq for DagState {}

impl PartialOrd for DagState {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for DagState {
    fn cmp(&self, other: &Self) -> Ordering {
        // Min-heap by est, then lexicographic tie-break on nodes and oriented edge types.
        other.est.total_cmp(&self.est).then_with(|| other.nodes.cmp(&self.nodes)).then_with(|| {
            other.hops.iter().map(|h| (h.edge_type, h.forward)).cmp(self.hops.iter().map(|h| (h.edge_type, h.forward)))
        })
    }
}

/// Build an acyclic layered graph of states `(node, step)` for paths of exact length `len`
/// and extract simple paths in non-decreasing cost order via best-first search over the DAG.
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
#[expect(
    clippy::too_many_arguments,
    reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
)]
fn enumerate_exact_length<F: HopFilter, P: PathFilter + ?Sized>(
    gv: View<'_, F>,
    path_filter: &P,
    source: NodeId,
    target: NodeId,
    len: u8,
    fwd: &Ball,
    rev: &Ball,
    limit: usize,
    budget: &mut Budget<'_>,
    out_paths: &mut Vec<Path>,
    truncated: &mut bool,
    rejected: &mut u64,
) {
    let l = len as usize;
    let mut adj_layer: Vec<LayerAdj> = (0..l).map(|_| FastMap::default()).collect();
    let mut active_nodes: Vec<FastSet<NodeId>> = (0..=l).map(|_| FastSet::default()).collect();
    active_nodes[0].insert(source);

    // Forward pass constructing candidate transitions respecting both `fwd` and `rev` bounds.
    for step_u8 in 0..len {
        let step = usize::from(step_u8);
        let remaining_after = len - step_u8 - 1;
        let next_step_u8 = step_u8 + 1;
        let cur_nodes: Vec<NodeId> = active_nodes[step].iter().copied().collect();
        for u in cur_nodes {
            if step > 0 && (u == target || gv.relay_blocked(u)) {
                continue;
            }
            let mut edges_out: Vec<(NodeId, EdgeTypeId, bool, f64)> = Vec::new();
            let mut aborted = false;
            gv.graph().for_each_arc(u, |v, code, arc| {
                if !budget.walk() {
                    *truncated = true;
                    aborted = true;
                    return false;
                }
                if v == u {
                    return true;
                }
                if step + 1 == l {
                    if v != target {
                        return true;
                    }
                } else {
                    if v == source || v == target {
                        return true;
                    }
                    // Prune using reverse ball if within its complete radius.
                    if rev.complete && remaining_after <= rev.depth {
                        if rev.get(v).is_none_or(|rd| rd > remaining_after) {
                            return true;
                        }
                    } else if let Some(rd) = rev.get(v)
                        && rd > remaining_after
                    {
                        return true;
                    }
                    // Prune using forward ball if within its complete radius.
                    if fwd.complete && next_step_u8 <= fwd.depth && fwd.get(v).is_none_or(|fd| fd > next_step_u8) {
                        return true;
                    }
                }
                if !gv.hop_allowed_decoded(u, v, code, arc, u == source, v == target) {
                    return true;
                }
                let t = code & crate::graph::TYPE_MASK;
                let is_fwd = (code & crate::graph::FORWARD) != 0;
                let w = gv.arc_weight_decoded(u, v, code, arc);
                edges_out.push((v, t, is_fwd, w));
                true
            });
            if aborted {
                return;
            }
            if let Some(delta) = gv.delta() {
                for darc in delta.delta_arcs(u) {
                    if !budget.walk() {
                        *truncated = true;
                        return;
                    }
                    let v = darc.target;
                    if v == u || (v as usize) >= gv.node_count() {
                        continue;
                    }
                    if step + 1 == l {
                        if v != target {
                            continue;
                        }
                    } else {
                        if v == source || v == target {
                            continue;
                        }
                        if rev.complete && remaining_after <= rev.depth {
                            if rev.get(v).is_none_or(|rd| rd > remaining_after) {
                                continue;
                            }
                        } else if let Some(rd) = rev.get(v)
                            && rd > remaining_after
                        {
                            continue;
                        }
                        if fwd.complete && next_step_u8 <= fwd.depth && fwd.get(v).is_none_or(|fd| fd > next_step_u8) {
                            continue;
                        }
                    }
                    if !gv.delta_hop_allowed(u, darc, u == source, v == target) {
                        continue;
                    }
                    edges_out.push((v, darc.edge_type(), darc.is_forward(), gv.delta_arc_weight(u, darc)));
                }
            }
            if !edges_out.is_empty() {
                // Deduplicate parallel arcs of the same (v, edge_type, forward), keeping cheapest.
                edges_out
                    .sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)).then(a.3.total_cmp(&b.3)));
                edges_out.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1 && a.2 == b.2);
                for &(v, _, _, _) in &edges_out {
                    active_nodes[step + 1].insert(v);
                }
                adj_layer[step].insert(u, edges_out);
            }
        }
    }

    if !active_nodes[l].contains(&target) {
        return;
    }

    // Bottom-up DP: minimum suffix cost from `(u, step)` to `(target, len)`.
    let mut best_rem: Vec<FastMap<NodeId, f64>> = (0..=l).map(|_| FastMap::default()).collect();
    best_rem[l].insert(target, 0.0);
    for step in (0..l).rev() {
        for (&u, edges) in &adj_layer[step] {
            let mut best = f64::INFINITY;
            for &(v, _, _, w) in edges {
                if let Some(&rem) = best_rem[step + 1].get(&v) {
                    best = best.min(w + rem);
                }
            }
            if best.is_finite() {
                best_rem[step].insert(u, best);
            }
        }
    }

    let Some(&init_est) = best_rem[0].get(&source) else {
        return;
    };

    // Best-first A* extraction of simple paths in non-decreasing cost order.
    let mut heap: BinaryHeap<DagState> = BinaryHeap::new();
    heap.push(DagState { est: init_est, cost: 0.0, nodes: vec![source], hops: Vec::with_capacity(l) });

    let mut seen: FastSet<PathKey> = FastSet::default();
    let mut accepted: Vec<Path> = Vec::new();
    let mut recorded = 0usize;
    let mut limit_cutoff = f64::INFINITY;

    while let Some(st) = heap.pop() {
        if accepted.len() >= limit && st.est > limit_cutoff + COST_EPS {
            *truncated = true;
            break;
        }
        let step = st.hops.len();
        if step == l {
            let p = Path { nodes: st.nodes, hops: st.hops, cost: st.cost };
            if seen.insert(path_key(&p.nodes, &p.hops)) {
                recorded += 1;
                if path_filter.is_allowed(gv.graph(), &p) {
                    accepted.push(p);
                    if accepted.len() == limit {
                        limit_cutoff = accepted.iter().map(|x| x.cost).fold(f64::NEG_INFINITY, f64::max);
                    }
                } else {
                    *rejected += 1;
                }
                if recorded >= budget.max_paths {
                    *truncated = true;
                    break;
                }
            }
            continue;
        }
        let Some(&u) = st.nodes.last() else {
            continue;
        };
        let Some(edges) = adj_layer[step].get(&u) else {
            continue;
        };
        for &(v, edge_type, forward, w) in edges {
            if !budget.walk() {
                *truncated = true;
                break;
            }
            let Some(&suffix_cost) = best_rem[step + 1].get(&v) else {
                continue;
            };
            if st.nodes.contains(&v) {
                continue;
            }
            let next_cost = st.cost + w;
            let next_est = next_cost + suffix_cost;
            if accepted.len() >= limit && next_est > limit_cutoff + COST_EPS {
                *truncated = true;
                continue;
            }
            let mut next_nodes = st.nodes.clone();
            next_nodes.push(v);
            let mut next_hops = st.hops.clone();
            next_hops.push(Hop { from: u, to: v, edge_type, forward });
            heap.push(DagState { est: next_est, cost: next_cost, nodes: next_nodes, hops: next_hops });
        }
        if budget.cancelled || budget.left == 0 {
            *truncated = true;
            break;
        }
    }

    accepted.sort_by(by_cost);
    if accepted.len() > limit {
        accepted.truncate(limit);
        *truncated = true;
    }
    *out_paths = accepted;
}

/// Adjacency-list size cap for pre-indexing `target`'s incoming arcs in [`run_pattern`]
/// and for swapping a mega-hub `source` with a smaller `target` on symmetric queries.
const PATTERN_ADJ_LIMIT: usize = 262_144;

type TargetAdjMap = FastMap<NodeId, Vec<(EdgeTypeId, bool, f64)>>;

fn build_target_adj<F: HopFilter>(
    gv: View<'_, F>,
    source: NodeId,
    target: NodeId,
    budget: &mut Budget<'_>,
) -> Option<TargetAdjMap> {
    if gv.has_delta() || gv.row_arc_count(target) > PATTERN_ADJ_LIMIT {
        return None;
    }
    let mut map: TargetAdjMap = FastMap::default();
    let mut aborted = false;
    gv.graph().for_each_arc(target, |u, code_vu, arc_vu| {
        if !budget.table() {
            aborted = true;
            return false;
        }
        if u == target {
            return true;
        }
        if !gv.hop_allowed_reverse_decoded(target, u, code_vu, arc_vu, u == source, true) {
            return true;
        }
        let edge_type = code_vu & crate::graph::TYPE_MASK;
        let forward = (code_vu & crate::graph::FORWARD) == 0;
        let w = gv.reverse_arc_weight_decoded(target, u, code_vu, arc_vu);
        map.entry(u).or_default().push((edge_type, forward, w));
        true
    });
    if aborted {
        return None;
    }
    for arcs in map.values_mut() {
        if arcs.len() > 1 {
            arcs.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)).then(a.2.total_cmp(&b.2)));
            arcs.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1);
        }
    }
    Some(map)
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal call passes explicit algorithmic parameters without wrapper allocation"
)]
fn run_pattern<F: HopFilter, P: PathFilter + ?Sized>(
    gv: View<'_, F>,
    path_filter: &P,
    source: NodeId,
    target: NodeId,
    min_hops: u8,
    max_hops: u8,
    limit: usize,
    budget: &mut Budget<'_>,
    out: &mut Enumerated,
) {
    let swapped = gv.is_reversible()
        && path_filter.is_symmetric()
        && gv.row_arc_count(source) > PATTERN_ADJ_LIMIT
        && gv.row_arc_count(target) <= PATTERN_ADJ_LIMIT;
    let (src, dst) = if swapped { (target, source) } else { (source, target) };

    let target_adj = build_target_adj(gv, src, dst, budget);
    if budget.cancelled {
        out.truncated = true;
        return;
    }

    let half = (max_hops / 2).max(1);
    let mut rev = Ball::new(dst, src, false);
    for _ in 0..half {
        if !rev.grow(gv, budget) {
            out.truncated = true;
            break;
        }
        if rev.frontier.is_empty() {
            break;
        }
    }

    let mut nodes = vec![src];
    let mut hops: Vec<Hop> = Vec::with_capacity(max_hops as usize);
    let mut seen: FastSet<PathKey> = FastSet::default();
    let mut recorded = 0usize;

    dfs_pattern(
        gv,
        path_filter,
        dst,
        min_hops,
        max_hops,
        &rev,
        target_adj.as_ref(),
        0.0,
        &mut nodes,
        &mut hops,
        &mut seen,
        &mut recorded,
        budget,
        out,
    );

    if swapped {
        for p in &mut out.paths {
            *p = p.reversed();
        }
    }

    out.paths.sort_by(by_cost);
    if out.paths.len() > limit {
        out.paths.truncate(limit);
        out.truncated = true;
    }
}

#[expect(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "hot-path algorithm keeps state and parameters flat to avoid indirection"
)]
fn dfs_pattern<F: HopFilter, P: PathFilter + ?Sized>(
    gv: View<'_, F>,
    path_filter: &P,
    target: NodeId,
    min_hops: u8,
    max_hops: u8,
    rev: &Ball,
    target_adj: Option<&TargetAdjMap>,
    cost: f64,
    nodes: &mut Vec<NodeId>,
    hops: &mut Vec<Hop>,
    seen: &mut FastSet<PathKey>,
    recorded: &mut usize,
    budget: &mut Budget<'_>,
    out: &mut Enumerated,
) {
    let depth = u8::try_from(hops.len()).unwrap_or(u8::MAX);
    let Some(&u) = nodes.last() else {
        return;
    };
    if depth >= max_hops {
        return;
    }
    if depth > 0 && gv.relay_blocked(u) {
        return;
    }
    let rem_after = max_hops - depth - 1;
    let at_source = depth == 0;

    // Fast path on the final hop: look up incoming arcs to `target` in O(1) instead of scanning `u`.
    if rem_after == 0
        && let Some(adj_map) = target_adj
    {
        if depth + 1 < min_hops {
            return;
        }
        let Some(arcs) = adj_map.get(&u) else {
            return;
        };
        for &(edge_type, forward, w) in arcs {
            if !budget.walk() || budget.cancelled || *recorded >= budget.max_paths {
                out.truncated = true;
                return;
            }
            nodes.push(target);
            hops.push(Hop { from: u, to: target, edge_type, forward });
            if seen.insert(path_key(nodes, hops)) {
                *recorded += 1;
                let p = Path { nodes: nodes.clone(), hops: hops.clone(), cost: cost + w };
                if path_filter.is_allowed(gv.graph(), &p) {
                    out.paths.push(p);
                } else {
                    out.rejected += 1;
                }
            }
            hops.pop();
            nodes.pop();
        }
        return;
    }

    // Collect deduplicated parallel arcs of same (v, edge_type) per step.
    let mut step_arcs: Vec<(NodeId, EdgeTypeId, bool, f64)> = Vec::new();
    let mut aborted = false;
    gv.graph().for_each_arc(u, |v, code, arc| {
        if !budget.walk() {
            out.truncated = true;
            aborted = true;
            return false;
        }
        if v == u {
            return true;
        }
        if v == target {
            if depth + 1 < min_hops {
                return true;
            }
        } else {
            if rem_after == 0 || nodes.contains(&v) {
                return true;
            }
            if rev.complete && rem_after <= rev.depth {
                if rev.get(v).is_none_or(|rd| rd > rem_after) {
                    return true;
                }
            } else if let Some(rd) = rev.get(v)
                && rd > rem_after
            {
                return true;
            }
        }
        if !gv.hop_allowed_decoded(u, v, code, arc, at_source, v == target) {
            return true;
        }
        let et = code & crate::graph::TYPE_MASK;
        let fwd = (code & crate::graph::FORWARD) != 0;
        step_arcs.push((v, et, fwd, gv.arc_weight_decoded(u, v, code, arc)));
        true
    });
    if aborted {
        return;
    }
    if let Some(delta) = gv.delta() {
        for darc in delta.delta_arcs(u) {
            if !budget.walk() {
                out.truncated = true;
                return;
            }
            let v = darc.target;
            if v == u || (v as usize) >= gv.node_count() {
                continue;
            }
            if v == target {
                if depth + 1 < min_hops {
                    continue;
                }
            } else {
                if rem_after == 0 || nodes.contains(&v) {
                    continue;
                }
                if rev.complete && rem_after <= rev.depth {
                    if rev.get(v).is_none_or(|rd| rd > rem_after) {
                        continue;
                    }
                } else if let Some(rd) = rev.get(v)
                    && rd > rem_after
                {
                    continue;
                }
            }
            if !gv.delta_hop_allowed(u, darc, at_source, v == target) {
                continue;
            }
            step_arcs.push((v, darc.edge_type(), darc.is_forward(), gv.delta_arc_weight(u, darc)));
        }
    }
    step_arcs.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)).then(a.3.total_cmp(&b.3)));
    step_arcs.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1 && a.2 == b.2);

    for (v, edge_type, forward, w) in step_arcs {
        if budget.cancelled || *recorded >= budget.max_paths {
            out.truncated = true;
            return;
        }
        nodes.push(v);
        hops.push(Hop { from: u, to: v, edge_type, forward });
        let next_cost = cost + w;

        if v == target {
            if seen.insert(path_key(nodes, hops)) {
                *recorded += 1;
                let p = Path { nodes: nodes.clone(), hops: hops.clone(), cost: next_cost };
                if path_filter.is_allowed(gv.graph(), &p) {
                    out.paths.push(p);
                } else {
                    out.rejected += 1;
                }
            }
        } else {
            dfs_pattern(
                gv,
                path_filter,
                target,
                min_hops,
                max_hops,
                rev,
                target_adj,
                next_cost,
                nodes,
                hops,
                seen,
                recorded,
                budget,
                out,
            );
        }

        hops.pop();
        nodes.pop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::{Graph, NoopPathFilter, build_csr};
    use crate::schema::{Direction, Schema};

    struct RejectMiddle(NodeId);
    impl PathFilter for RejectMiddle {
        fn reject_reason(&self, _g: &Graph, path: &Path) -> Option<String> {
            path.nodes.contains(&self.0).then(|| "rejected".into())
        }
    }

    #[test]
    fn shortest_only_steps_up_when_filtered() {
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let l = s.add_label("N", false).unwrap();
        let e = s.add_edge_type("E", 1.0, false).unwrap();
        // 2-hop: 0 - 1 - 4 (cost 2)
        // 3-hop: 0 - 2 - 3 - 4 (cost 3)
        let g = build_csr(
            &s,
            5,
            vec![l; 5],
            &[(0, 1, e, None), (1, 4, e, None), (0, 2, e, None), (2, 3, e, None), (3, 4, e, None)],
            None,
        );
        let view = g.view(s.all_edge_types_mask(), 1000, Direction::Undirected);

        let r1 = enumerate(
            view,
            &NoopPathFilter,
            0,
            4,
            Bounds { min_hops: 1, max_hops: 5, limit: 10, shortest_only: true, budget: 0 },
        );
        assert_eq!(r1.paths.len(), 1);
        assert_eq!(r1.paths[0].nodes, vec![0, 1, 4]);

        // Rejecting node 1 causes shortest_only to step up to 3 hops!
        let r2 = enumerate(
            view,
            &RejectMiddle(1),
            0,
            4,
            Bounds { min_hops: 1, max_hops: 5, limit: 10, shortest_only: true, budget: 0 },
        );
        assert_eq!(r2.paths.len(), 1);
        assert_eq!(r2.paths[0].nodes, vec![0, 2, 3, 4]);
        assert_eq!(r2.rejected, 1);

        // Pattern mode returns both 2-hop and 3-hop paths ordered by cost.
        let r3 = enumerate(
            view,
            &NoopPathFilter,
            0,
            4,
            Bounds { min_hops: 1, max_hops: 5, limit: 10, shortest_only: false, budget: 0 },
        );
        assert_eq!(r3.paths.len(), 2);
        assert_eq!(r3.paths[0].nodes, vec![0, 1, 4]);
        assert_eq!(r3.paths[1].nodes, vec![0, 2, 3, 4]);
    }

    #[test]
    fn pattern_target_adj_handles_parallel_directed_and_exact_min_max_hops() {
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let l = s.add_label("N", false).unwrap();
        let e_fast = s.add_edge_type("FAST", 1.0, true).unwrap();
        let e_slow = s.add_edge_type("SLOW", 5.0, true).unwrap();
        // 0 -> 1 (FAST), 1 -> 2 (FAST + SLOW parallel), 0 -> 2 (SLOW direct)
        let g = build_csr(
            &s,
            3,
            vec![l; 3],
            &[(0, 1, e_fast, None), (1, 2, e_fast, None), (1, 2, e_slow, None), (0, 2, e_slow, None)],
            None,
        );
        let view = g.view(s.all_edge_types_mask(), 1000, Direction::Outgoing);

        // Exact 2-hop pattern uses target_adj fast path on the final hop (1 -> 2).
        let r = enumerate(
            view,
            &NoopPathFilter,
            0,
            2,
            Bounds { min_hops: 2, max_hops: 2, limit: 10, shortest_only: false, budget: 0 },
        );
        assert_eq!(r.paths.len(), 2);
        assert_eq!(r.paths[0].nodes, vec![0, 1, 2]);
        assert!((r.paths[0].cost - 2.0).abs() < 1e-9);
        assert_eq!(r.paths[1].nodes, vec![0, 1, 2]);
        assert!((r.paths[1].cost - 6.0).abs() < 1e-9);
        assert!(r.paths.iter().all(|p| p.hops.iter().all(|h| h.forward)));
    }
}
