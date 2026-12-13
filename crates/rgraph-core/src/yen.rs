//! Hop-constrained Yen's `k`-shortest simple paths.
//!
//! Computes the `k` cheapest loopless paths between `source` and `target`, each with at most
//! `max_hops` edges and total cost `<= cost_cap`, under any [`View`] (including directed and
//! asymmetric graphs, custom [`HopFilter`]s, and custom [`PathFilter`]s).
//!
//! Optimizations:
//! - **Lawler's restriction**: deviations of a newly accepted path are only explored starting
//!   at its own deviation index.
//! - **Dynamic cost-cap tightening**: once `k - accepted.len()` valid candidates sit in the
//!   priority pool, subsequent spur searches tighten `eff_cap` to the `(k - accepted)`-th cost.
//! - **Shared reverse A* [`Potential`]**: built once from `target` and reused across every
//!   spur search.
//! - **Degree-based endpoint swap**: when both the [`View`] is reversible (undirected,
//!   symmetric weights, no custom hop filter) and the [`PathFilter`] is symmetric, the search
//!   roots at the lower-degree endpoint and reverses the final paths.
//! - **Cooperative cancellation**: checks [`CancelToken`] before each spur search and inside
//!   every underlying [`Searcher`] call.

use crate::graph::{CancelToken, HopFilter, NodeId, PathFilter, View, arc_code};
use crate::hash::FastSet;
use crate::schema::EdgeTypeId;
use crate::search::{Hop, Mask, Path, Potential, Searcher};

const YEN_POT_MAX_SETTLED: usize = 65_536;
const YEN_POT_MAX_ARCS: usize = 500_000;
const CAP_EPS: f64 = 1e-9;

/// Work counters for one `k`-shortest-paths query.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
#[expect(
    clippy::struct_excessive_bools,
    reason = "public stats struct reports four independent termination/limit flags"
)]
pub struct YenStats {
    pub spur_searches: u32,
    pub candidates: u32,
    pub rejected: u32,
    pub settled: u64,
    pub relaxed: u64,
    /// `true` if `max_candidates` was hit before collecting `k` paths while candidates remained.
    pub budget_exhausted: bool,
    /// `true` if some spur search had a finite target cost whose chain could not be rebuilt.
    pub path_lost: bool,
    /// `true` if stopped early due to [`CancelToken`].
    pub cancelled: bool,
    /// `true` if any spur search hit the sparse ceiling while dense spilling was disabled.
    pub spilled_blocked: bool,
}

/// One ranked result path returned by Yen's algorithm.
#[derive(Debug, Clone)]
pub struct Ranked {
    pub path: Path,
    /// Zero-based rank in non-decreasing cost order among accepted paths.
    pub index: usize,
}

struct Deviation {
    path: Path,
    dev_index: usize,
    allowed: bool,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum PathKey {
    Inline { len: u8, pairs: [(NodeId, EdgeTypeId); 8] },
    Heap(Vec<(NodeId, EdgeTypeId)>),
}

/// Compute up to `k` cheapest simple paths from `source` to `target`.
///
/// The borrowed [`Searcher`] arena is overwritten with the labels of the last spur search.
#[expect(clippy::too_many_arguments, reason = "public Yen k-shortest-paths API exposes explicit query bounds")]
pub fn run<F: HopFilter, P: PathFilter + ?Sized>(
    sc: &mut Searcher,
    gv: View<'_, F>,
    path_filter: &P,
    source: NodeId,
    target: NodeId,
    k: usize,
    cost_cap: f64,
    max_hops: u8,
    max_candidates: usize,
) -> (Vec<Ranked>, YenStats) {
    run_with_cancel(sc, gv, path_filter, source, target, k, cost_cap, max_hops, max_candidates, CancelToken::none())
}

/// [`run`] with cooperative cancellation via [`CancelToken`].
#[expect(
    clippy::too_many_arguments,
    reason = "public Yen k-shortest-paths API exposes explicit query bounds and cancel token"
)]
pub fn run_with_cancel<F: HopFilter, P: PathFilter + ?Sized>(
    sc: &mut Searcher,
    gv: View<'_, F>,
    path_filter: &P,
    source: NodeId,
    target: NodeId,
    k: usize,
    cost_cap: f64,
    max_hops: u8,
    max_candidates: usize,
    cancel: CancelToken<'_>,
) -> (Vec<Ranked>, YenStats) {
    let n = gv.node_count();
    if (source as usize) >= n || (target as usize) >= n || k == 0 || max_hops == 0 {
        return (Vec::new(), YenStats::default());
    }
    if gv.is_reversible() && path_filter.is_symmetric() && gv.degree(source) > gv.degree(target) {
        let (mut ranked, stats) =
            run_rooted(sc, gv, path_filter, target, source, k, cost_cap, max_hops, max_candidates, cancel);
        for r in &mut ranked {
            r.path = r.path.reversed();
        }
        return (ranked, stats);
    }
    run_rooted(sc, gv, path_filter, source, target, k, cost_cap, max_hops, max_candidates, cancel)
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal Yen driver threads explicit query bounds without wrapper allocation"
)]
fn run_rooted<F: HopFilter, P: PathFilter + ?Sized>(
    sc: &mut Searcher,
    gv: View<'_, F>,
    path_filter: &P,
    source: NodeId,
    target: NodeId,
    k: usize,
    cost_cap: f64,
    max_hops: u8,
    max_candidates: usize,
    cancel: CancelToken<'_>,
) -> (Vec<Ranked>, YenStats) {
    let mut stats = YenStats::default();
    let mut accepted: Vec<Ranked> = Vec::new();
    if k == 0 || max_hops == 0 || source == target {
        return (accepted, stats);
    }
    if cancel.is_cancelled() {
        stats.cancelled = true;
        return (accepted, stats);
    }

    let potential = if max_hops > 1 && cost_cap.is_finite() {
        let pot =
            Potential::build_with_cancel(gv, &[target], cost_cap * 0.5, YEN_POT_MAX_SETTLED, YEN_POT_MAX_ARCS, cancel);
        if let Some(ref p) = pot {
            stats.settled += p.settled;
            stats.relaxed += p.relaxed;
        }
        pot
    } else {
        None
    };

    if cancel.is_cancelled() {
        stats.cancelled = true;
        return (accepted, stats);
    }

    let stat =
        sc.run_to_with_cancel(gv, source, target, cost_cap, max_hops, Mask::default(), potential.as_ref(), cancel);
    stats.spur_searches += 1;
    stats.settled += stat.settled;
    stats.relaxed += stat.relaxed;
    if stat.cancelled {
        stats.cancelled = true;
        return (accepted, stats);
    }
    if stat.spilled_blocked {
        stats.spilled_blocked = true;
        return (accepted, stats);
    }

    let Some(first) = sc.path(gv, target) else {
        stats.path_lost = sc.cost(target).is_some();
        debug_assert!(!stats.path_lost || !sc.history_complete(), "walker rejected a chain the search built");
        return (accepted, stats);
    };

    let mut seen: FastSet<PathKey> = FastSet::default();
    seen.insert(path_key(&first));
    stats.candidates += 1;
    let first_allowed = path_filter.is_allowed(gv.graph(), &first);
    let mut settled: Vec<Deviation> = Vec::new();
    let mut pool: Vec<Deviation> = vec![Deviation { path: first, dev_index: 0, allowed: first_allowed }];
    let mut banned_first_hops: Vec<(NodeId, EdgeTypeId, bool)> = Vec::new();

    while accepted.len() < k && !pool.is_empty() && (stats.candidates as usize) <= max_candidates {
        if cancel.is_cancelled() {
            stats.cancelled = true;
            break;
        }
        let best = pop_cheapest(&mut pool);
        if best.allowed {
            accepted.push(Ranked { path: best.path.clone(), index: accepted.len() });
            if accepted.len() == k {
                break;
            }
        } else {
            stats.rejected += 1;
        }
        let need = k - accepted.len();
        expand(
            sc,
            gv,
            path_filter,
            &best,
            &settled,
            target,
            cost_cap,
            max_hops,
            need,
            potential.as_ref(),
            &mut banned_first_hops,
            &mut seen,
            &mut pool,
            &mut stats,
            cancel,
        );
        if stats.cancelled || stats.spilled_blocked {
            break;
        }
        settled.push(best);
    }

    stats.budget_exhausted = !stats.cancelled
        && !stats.spilled_blocked
        && accepted.len() < k
        && !pool.is_empty()
        && (stats.candidates as usize) > max_candidates;
    (accepted, stats)
}

fn effective_cap(pool: &[Deviation], need: usize, cost_cap: f64, scratch: &mut Vec<f64>) -> f64 {
    scratch.clear();
    scratch.extend(pool.iter().filter(|d| d.allowed).map(|d| d.path.cost));
    if scratch.len() < need {
        return cost_cap;
    }
    let (_, nth, _) = scratch.select_nth_unstable_by(need - 1, f64::total_cmp);
    (*nth + CAP_EPS).min(cost_cap)
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal Yen deviation expansion threads scratch buffers without wrapper allocation"
)]
fn expand<F: HopFilter, P: PathFilter + ?Sized>(
    sc: &mut Searcher,
    gv: View<'_, F>,
    path_filter: &P,
    parent: &Deviation,
    settled: &[Deviation],
    target: NodeId,
    cost_cap: f64,
    max_hops: u8,
    need: usize,
    potential: Option<&Potential>,
    banned_first_hops: &mut Vec<(NodeId, EdgeTypeId, bool)>,
    seen: &mut FastSet<PathKey>,
    pool: &mut Vec<Deviation>,
    stats: &mut YenStats,
    cancel: CancelToken<'_>,
) {
    let prev = &parent.path;
    let mut root_cost = prefix_cost(gv, prev, parent.dev_index);
    let mut cap_scratch = Vec::with_capacity(pool.len());
    let mut eff_cap = effective_cap(pool, need, cost_cap, &mut cap_scratch);
    let min_w = gv.min_edge_weight();

    for i in parent.dev_index..prev.hops.len() {
        if cancel.is_cancelled() {
            stats.cancelled = true;
            return;
        }
        if i > parent.dev_index {
            let hop_idx = i - 1;
            root_cost += hop_cost(gv, &prev.hops[hop_idx], hop_idx == 0, hop_idx + 1 == prev.hops.len());
        }
        if root_cost + min_w > eff_cap + CAP_EPS {
            break;
        }
        let spur = prev.nodes[i];
        let banned_nodes = &prev.nodes[..i];
        banned_first_hops.clear();
        banned_first_hops.push((prev.nodes[i + 1], prev.hops[i].edge_type, prev.hops[i].forward));
        for other in settled {
            if shares_root(&other.path, prev, i) {
                banned_first_hops.push((
                    other.path.nodes[i + 1],
                    other.path.hops[i].edge_type,
                    other.path.hops[i].forward,
                ));
            }
        }
        let mask = Mask { banned_nodes, banned_first_hops, source_is_spur: i > 0 };
        let rem_cap = (eff_cap - root_cost).max(0.0);
        let rem_hops = max_hops.saturating_sub(u8::try_from(i).unwrap_or(u8::MAX));
        if rem_hops == 0 {
            continue;
        }
        let stat = sc.run_to_with_cancel(gv, spur, target, rem_cap, rem_hops, mask, potential, cancel);
        stats.spur_searches += 1;
        stats.settled += stat.settled;
        stats.relaxed += stat.relaxed;
        if stat.cancelled {
            stats.cancelled = true;
            return;
        }
        if stat.spilled_blocked {
            stats.spilled_blocked = true;
            return;
        }
        let Some(tail) = sc.path_masked(gv, target, mask) else {
            let lost = sc.cost(target).is_some();
            debug_assert!(!lost || !sc.history_complete(), "walker rejected a chain the search built");
            stats.path_lost |= lost;
            continue;
        };
        let candidate = splice(prev, i, &tail, root_cost);
        if seen.insert(path_key(&candidate)) {
            let allowed = path_filter.is_allowed(gv.graph(), &candidate);
            stats.candidates += 1;
            pool.push(Deviation { path: candidate, dev_index: i, allowed });
            if allowed {
                eff_cap = effective_cap(pool, need, cost_cap, &mut cap_scratch);
            }
        }
    }
}

fn path_key(p: &Path) -> PathKey {
    if p.nodes.len() <= 8 {
        let mut pairs = [(0u32, u8::MAX); 8];
        for (i, &n) in p.nodes.iter().enumerate() {
            pairs[i] = (n, p.hops.get(i).map_or(u8::MAX, |h| arc_code(h.edge_type, h.forward)));
        }
        PathKey::Inline { len: u8::try_from(p.nodes.len()).unwrap_or(8), pairs }
    } else {
        let mut out = Vec::with_capacity(p.nodes.len());
        for (i, &n) in p.nodes.iter().enumerate() {
            out.push((n, p.hops.get(i).map_or(u8::MAX, |h| arc_code(h.edge_type, h.forward))));
        }
        PathKey::Heap(out)
    }
}

fn pop_cheapest(pool: &mut Vec<Deviation>) -> Deviation {
    let mut best_i = 0usize;
    for i in 1..pool.len() {
        let a = &pool[i].path;
        let b = &pool[best_i].path;
        let ord = a
            .cost
            .total_cmp(&b.cost)
            .then_with(|| a.nodes.len().cmp(&b.nodes.len()))
            .then_with(|| a.nodes.cmp(&b.nodes))
            .then_with(|| {
                a.hops.iter().map(|h| (h.edge_type, h.forward)).cmp(b.hops.iter().map(|h| (h.edge_type, h.forward)))
            });
        if ord.is_lt() {
            best_i = i;
        }
    }
    pool.swap_remove(best_i)
}

fn shares_root(a: &Path, b: &Path, spur_idx: usize) -> bool {
    if a.hops.len() <= spur_idx || b.hops.len() <= spur_idx {
        return false;
    }
    if a.nodes[..=spur_idx] != b.nodes[..=spur_idx] {
        return false;
    }
    for i in 0..spur_idx {
        if a.hops[i].edge_type != b.hops[i].edge_type || a.hops[i].forward != b.hops[i].forward {
            return false;
        }
    }
    true
}

fn hop_cost<F: HopFilter>(gv: View<'_, F>, h: &Hop, u_is_source: bool, v_is_terminal: bool) -> f64 {
    let g = gv.graph();
    // O(1) exact cost when weights come purely from the schema and no delta overlay is attached
    // (avoids scanning hub adjacency rows).
    if !g.has_explicit_weights() && !gv.has_delta() {
        let pen = if g.has_penalties() {
            let u_pen = g.penalty(h.from);
            if g.endpoint_pen_any_mask() != 0 {
                let u_biz = g.business_penalty_of(h.from);
                f64::from(g.hop_penalty(h.from, h.to, h.edge_type as usize, h.forward, u_pen, u_biz))
            } else {
                f64::from(u_pen.max(g.penalty(h.to)))
            }
        } else {
            0.0
        };
        return g.eff_base()[usize::from(h.forward)][h.edge_type as usize] + pen;
    }
    let want = crate::graph::arc_code(h.edge_type, h.forward);
    let mut best = f64::INFINITY;
    g.for_each_arc_matching_target(h.from, want, h.to, |arc| {
        if gv.hop_allowed_decoded(h.from, h.to, want, arc, u_is_source, v_is_terminal) {
            best = best.min(gv.arc_weight_decoded(h.from, h.to, want, arc));
        }
        true
    });
    if let Some(delta) = gv.delta() {
        for darc in delta.delta_arcs(h.from) {
            if darc.target == h.to
                && darc.edge_type() == h.edge_type
                && darc.is_forward() == h.forward
                && gv.delta_hop_allowed(h.from, darc, u_is_source, v_is_terminal)
            {
                best = best.min(gv.delta_arc_weight(h.from, darc));
            }
        }
    }
    if best.is_finite() {
        return best;
    }
    if let Some(arc) = g.find_arc_exact(h.from, h.to, h.edge_type, h.forward) {
        return gv.arc_weight_decoded(h.from, h.to, want, arc);
    }
    g.base_weight(h.edge_type, h.forward)
}

fn prefix_cost<F: HopFilter>(gv: View<'_, F>, p: &Path, up_to_hop: usize) -> f64 {
    let total_hops = p.hops.len();
    p.hops[..up_to_hop].iter().enumerate().map(|(idx, h)| hop_cost(gv, h, idx == 0, idx + 1 == total_hops)).sum()
}

fn splice(root: &Path, spur_idx: usize, tail: &Path, root_cost: f64) -> Path {
    let mut nodes = Vec::with_capacity(spur_idx + tail.nodes.len());
    nodes.extend_from_slice(&root.nodes[..spur_idx]);
    nodes.extend_from_slice(&tail.nodes);
    let mut hops = Vec::with_capacity(spur_idx + tail.hops.len());
    hops.extend_from_slice(&root.hops[..spur_idx]);
    hops.extend_from_slice(&tail.hops);
    Path { nodes, hops, cost: root_cost + tail.cost }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::{Graph, NoopPathFilter, build_csr};
    use crate::schema::{Direction, Schema};

    struct BanNodeFilter(NodeId);

    impl PathFilter for BanNodeFilter {
        fn reject_reason(&self, _graph: &Graph, path: &Path) -> Option<String> {
            path.nodes.contains(&self.0).then(|| format!("banned node {}", self.0))
        }

        fn is_symmetric(&self) -> bool {
            true
        }
    }

    #[test]
    fn yen_returns_k_shortest_and_skips_filtered_paths() {
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let l = s.add_label("N", false).unwrap();
        let e = s.add_edge_type("E", 1.0, false).unwrap();
        // 3 disjoint 2-hop paths from 0 to 4:
        // via 1 (cost 2.0), via 2 (cost 3.0), via 3 (cost 4.0)
        let g = build_csr(
            &s,
            5,
            vec![l; 5],
            &[
                (0, 1, e, Some(1.0)),
                (1, 4, e, Some(1.0)),
                (0, 2, e, Some(1.5)),
                (2, 4, e, Some(1.5)),
                (0, 3, e, Some(2.0)),
                (3, 4, e, Some(2.0)),
            ],
            None,
        );
        let view = g.view(s.all_edge_types_mask(), 1000, Direction::Undirected);
        let mut sc = Searcher::new(g.node_count());

        let (ranked, stats) = run(&mut sc, view, &NoopPathFilter, 0, 4, 3, 20.0, 4, 50);
        assert_eq!(ranked.len(), 3);
        assert_eq!(ranked[0].path.nodes, vec![0, 1, 4]);
        assert_eq!(ranked[1].path.nodes, vec![0, 2, 4]);
        assert_eq!(ranked[2].path.nodes, vec![0, 3, 4]);
        assert_eq!(stats.rejected, 0);

        // Now ban node 1 via PathFilter: should skip 0-1-4 and return 0-2-4 and 0-3-4.
        let (filtered, fstats) = run(&mut sc, view, &BanNodeFilter(1), 0, 4, 2, 20.0, 4, 50);
        assert_eq!(filtered.len(), 2);
        assert_eq!(filtered[0].path.nodes, vec![0, 2, 4]);
        assert_eq!(filtered[1].path.nodes, vec![0, 3, 4]);
        assert_eq!(fstats.rejected, 1);
    }

    #[test]
    fn yen_respects_directed_graph_without_flipping() {
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let l = s.add_label("N", false).unwrap();
        let e = s.add_edge_type("DIR", 1.0, true).unwrap();
        // Give source (0) higher degree than target (3) so an invalid flip would break direction!
        // 0 -> 1 -> 3, 0 -> 2 -> 3, plus extra edges out of 0 to 4, 5, 6.
        let g = build_csr(
            &s,
            7,
            vec![l; 7],
            &[
                (0, 1, e, Some(1.0)),
                (1, 3, e, Some(1.0)),
                (0, 2, e, Some(2.0)),
                (2, 3, e, Some(2.0)),
                (0, 4, e, Some(1.0)),
                (0, 5, e, Some(1.0)),
                (0, 6, e, Some(1.0)),
            ],
            None,
        );
        let view = g.view(s.all_edge_types_mask(), 1000, Direction::Outgoing);
        let mut sc = Searcher::new(g.node_count());
        let (ranked, _) = run(&mut sc, view, &NoopPathFilter, 0, 3, 2, 20.0, 4, 50);
        assert_eq!(ranked.len(), 2);
        assert_eq!(ranked[0].path.nodes, vec![0, 1, 3]);
        assert_eq!(ranked[1].path.nodes, vec![0, 2, 3]);
    }
}
