//! Deterministic k-hop neighbourhood expansion returning an induced subgraph.
//!
//! Unlike path-limited queries (such as Cypher `MATCH (n)-[*1..d]-(m) LIMIT L`), bounding by
//! **node count** and traversing level-by-level guarantees:
//! - Deterministic output tied only to CSR order;
//! - Closest neighbours are always kept first when `node_limit` truncates;
//! - Full induced subgraph: all allowed edges between discovered nodes are included, including
//!   cross-edges between nodes at the same hop depth;
//! - Hub nodes (`degree > hub_threshold`) are included in the result but not expanded further
//!   (unless the hub itself is the requested `source`), with [`Neighbourhood::hubs_held`]
//!   reporting how many frontier hubs were held back.

use crate::graph::{CancelToken, FORWARD, HopFilter, NodeId, TYPE_MASK, View, arc_code};
use crate::hash::FastSet;
use crate::schema::EdgeTypeId;

/// Induced subgraph around a source node.
#[derive(Debug, Default, Clone)]
pub struct Neighbourhood {
    /// Discovered nodes in BFS order; `nodes[0]` is always `source`.
    pub nodes: Vec<NodeId>,
    /// Hop distance from `source` for each node, parallel to `nodes`.
    pub hops: Vec<u8>,
    /// Induced edges `(u, v, edge_type, u_to_v)` normalized with `u < v`, deduplicated.
    /// `u_to_v == true` means the stored edge orientation is `u -> v`.
    pub edges: Vec<(NodeId, NodeId, EdgeTypeId, bool)>,
    /// `true` if `node_limit` stopped the traversal while more reachable neighbours existed.
    pub truncated: bool,
    /// `true` if traversal stopped early due to [`CancelToken`].
    pub cancelled: bool,
    /// Number of discovered nodes closer than `depth` hops that were not expanded because
    /// they exceeded `hub_threshold`.
    pub hubs_held: usize,
}

impl Neighbourhood {
    /// Count of nodes at each hop `0..=depth`.
    #[must_use]
    pub fn by_hop(&self, depth: u8) -> Vec<usize> {
        let mut counts = vec![0usize; depth as usize + 1];
        for &h in &self.hops {
            if (h as usize) < counts.len() {
                counts[h as usize] += 1;
            }
        }
        counts
    }
}

/// Expand `source` up to `depth` hops, capping total returned nodes at `node_limit`.
///
/// `node_limit == 0` is treated as `1` (returns only `source`).
#[must_use]
pub fn neighbourhood<F: HopFilter>(gv: View<'_, F>, source: NodeId, depth: u8, node_limit: usize) -> Neighbourhood {
    neighbourhood_with_cancel(gv, source, depth, node_limit, CancelToken::none())
}

/// [`neighbourhood`] with cooperative cancellation via [`CancelToken`].
#[must_use]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
pub fn neighbourhood_with_cancel<F: HopFilter>(
    gv: View<'_, F>,
    source: NodeId,
    depth: u8,
    node_limit: usize,
    cancel: CancelToken<'_>,
) -> Neighbourhood {
    if (source as usize) >= gv.node_count() {
        return Neighbourhood::default();
    }
    let limit = node_limit.max(1);
    let mut out = Neighbourhood { nodes: vec![source], hops: vec![0], ..Default::default() };

    let mut seen: FastSet<NodeId> = FastSet::default();
    seen.reserve(limit.min(1 << 16));
    seen.insert(source);

    let mut frontier = vec![source];
    let has_cancel = cancel.is_enabled();
    let mut checks = 0u64;

    for hop in 1..=depth {
        if frontier.is_empty() {
            break;
        }
        if has_cancel && cancel.is_cancelled() {
            out.cancelled = true;
            out.truncated = true;
            break;
        }
        if out.nodes.len() >= limit {
            out.truncated = has_unseen(gv, &frontier, source, &seen);
            break;
        }
        let mut next = Vec::new();
        for &u in &frontier {
            if !expandable(gv, u, source) {
                continue;
            }
            let u_is_source = u == source;
            gv.graph().for_each_arc_matching_codes(
                u,
                |code| gv.code_allowed(code),
                |v, code, arc| {
                    if has_cancel {
                        checks += 1;
                        if checks.trailing_zeros() >= 10 && cancel.is_cancelled() {
                            out.cancelled = true;
                            out.truncated = true;
                            return false;
                        }
                    }
                    if v == u || seen.contains(&v) {
                        return true;
                    }
                    if !gv.hop_allowed_decoded(u, v, code, arc, u_is_source, false) {
                        return true;
                    }
                    if out.nodes.len() >= limit {
                        out.truncated = true;
                        return false;
                    }
                    seen.insert(v);
                    out.nodes.push(v);
                    out.hops.push(hop);
                    next.push(v);
                    true
                },
            );
            if !out.truncated
                && !out.cancelled
                && let Some(delta) = gv.delta()
            {
                for darc in delta.delta_arcs(u) {
                    if has_cancel {
                        checks += 1;
                        if checks.trailing_zeros() >= 10 && cancel.is_cancelled() {
                            out.cancelled = true;
                            out.truncated = true;
                            break;
                        }
                    }
                    let v = darc.target;
                    if v == u || (v as usize) >= gv.node_count() || seen.contains(&v) {
                        continue;
                    }
                    if !gv.delta_hop_allowed(u, darc, u_is_source, false) {
                        continue;
                    }
                    if out.nodes.len() >= limit {
                        out.truncated = true;
                        break;
                    }
                    seen.insert(v);
                    out.nodes.push(v);
                    out.hops.push(hop);
                    next.push(v);
                }
            }
            if out.truncated || out.cancelled {
                break;
            }
        }
        if out.truncated || out.cancelled {
            break;
        }
        frontier = next;
    }

    out.hubs_held = out.nodes.iter().zip(&out.hops).filter(|&(&v, &h)| h < depth && !expandable(gv, v, source)).count();

    if !out.cancelled {
        out.edges = induced_edges(gv, source, &out.nodes, &seen, cancel, &mut out.cancelled);
        if out.cancelled {
            out.truncated = true;
        }
    }
    out
}

/// Collect induced edges among `nodes` using Chiba–Nishizeki orientation `(deg(u), u) < (deg(v), v)`.
///
/// The highest-degree node in `nodes` has no higher-degree partner and is skipped automatically.
/// When the graph has sorted CSR rows (`is_sorted_csr() == true`) and `deg(u) > 4 * nodes.len()`,
/// probes only allowed `(etype_code, v)` pairs via `O(log deg)` binary search instead of linearly
/// scanning mega-hub adjacency lists.
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn induced_edges<F: HopFilter>(
    gv: View<'_, F>,
    source: NodeId,
    nodes: &[NodeId],
    seen: &FastSet<NodeId>,
    cancel: CancelToken<'_>,
    cancelled: &mut bool,
) -> Vec<(NodeId, NodeId, EdgeTypeId, bool)> {
    let mut edges = Vec::new();
    if nodes.len() < 2 {
        return edges;
    }
    let has_cancel = cancel.is_enabled();
    let mut checks = 0u64;

    let g = gv.graph();
    let sorted_csr = g.is_sorted_csr();
    let probe_threshold = nodes.len().saturating_mul(4);

    // Precompute allowed `(etype, dir)` codes that can pass either `hop_allowed` or
    // `hop_allowed_reverse` (i.e., any `t` permitted by `gv.allowed_types()`).
    let mut allowed_codes = [0u8; 128];
    let mut allowed_codes_len = 0usize;
    if sorted_csr {
        let mask = gv.allowed_types();
        let et_count = u8::try_from(g.edge_type_count()).unwrap_or(64);
        for tid in 0..et_count {
            if (mask & (1u64 << tid)) != 0 {
                allowed_codes[allowed_codes_len] = arc_code(tid, false);
                allowed_codes_len += 1;
                allowed_codes[allowed_codes_len] = arc_code(tid, true);
                allowed_codes_len += 1;
            }
        }
    }
    let allowed_codes = &allowed_codes[..allowed_codes_len];

    // Order discovered nodes by ascending `(deg(u), u)` so each node `ordered[i]` only checks
    // partners in `ordered[i + 1..]` (skipping the highest-degree node completely).
    let mut ordered: Vec<(usize, NodeId)> = nodes.iter().copied().map(|u| (g.row_arc_count(u), u)).collect();
    ordered.sort_unstable();

    for i in 0..ordered.len() - 1 {
        let (du, u) = ordered[i];
        if du == 0 {
            continue;
        }
        let partners = &ordered[i + 1..];
        if sorted_csr && du > probe_threshold {
            for &code in allowed_codes {
                let code_range = g.arcs_of_code(u, code);
                if code_range.is_empty() {
                    continue;
                }
                let et = code & TYPE_MASK;
                let forward = (code & FORWARD) != 0;
                if code_range.len() <= partners.len() {
                    g.for_each_arc_of_code(u, code, |v, arc| {
                        if has_cancel {
                            checks += 1;
                            if checks.trailing_zeros() >= 10 && cancel.is_cancelled() {
                                *cancelled = true;
                                return false;
                            }
                        }
                        if u == v || !seen.contains(&v) || (du, u) >= (g.row_arc_count(v), v) {
                            return true;
                        }
                        if !gv.hop_allowed_decoded(u, v, code, arc, u == source, v == source)
                            && !gv.hop_allowed_reverse_decoded(u, v, code, arc, v == source, u == source)
                        {
                            return true;
                        }
                        let edge = if u < v { (u, v, et, forward) } else { (v, u, et, !forward) };
                        edges.push(edge);
                        true
                    });
                    if *cancelled {
                        return edges;
                    }
                } else {
                    for &(_dv, v) in partners {
                        if has_cancel {
                            checks += 1;
                            if checks.trailing_zeros() >= 10 && cancel.is_cancelled() {
                                *cancelled = true;
                                return edges;
                            }
                        }
                        g.for_each_arc_matching_target(u, code, v, |arc| {
                            if gv.hop_allowed_decoded(u, v, code, arc, u == source, v == source)
                                || gv.hop_allowed_reverse_decoded(u, v, code, arc, v == source, u == source)
                            {
                                let edge = if u < v { (u, v, et, forward) } else { (v, u, et, !forward) };
                                edges.push(edge);
                                return false;
                            }
                            true
                        });
                    }
                }
            }
        } else {
            g.for_each_arc(u, |v, code, arc| {
                if has_cancel {
                    checks += 1;
                    if checks.trailing_zeros() >= 10 && cancel.is_cancelled() {
                        *cancelled = true;
                        return false;
                    }
                }
                if u == v || !seen.contains(&v) || (du, u) >= (g.row_arc_count(v), v) {
                    return true;
                }
                if !gv.hop_allowed_decoded(u, v, code, arc, u == source, v == source)
                    && !gv.hop_allowed_reverse_decoded(u, v, code, arc, v == source, u == source)
                {
                    return true;
                }
                let et = code & TYPE_MASK;
                let forward = (code & FORWARD) != 0;
                let edge = if u < v { (u, v, et, forward) } else { (v, u, et, !forward) };
                edges.push(edge);
                true
            });
            if *cancelled {
                return edges;
            }
        }
    }
    if let Some(delta) = gv.delta() {
        for &u in nodes {
            for darc in delta.delta_arcs(u) {
                let v = darc.target;
                if u == v || (v as usize) >= gv.node_count() || !seen.contains(&v) {
                    continue;
                }
                if !gv.delta_hop_allowed(u, darc, u == source, v == source)
                    && !gv.delta_hop_allowed_reverse(u, darc, v == source, u == source)
                {
                    continue;
                }
                let forward = darc.is_forward();
                let edge = if u < v { (u, v, darc.edge_type(), forward) } else { (v, u, darc.edge_type(), !forward) };
                edges.push(edge);
            }
        }
    }
    edges.sort_unstable();
    edges.dedup();
    edges
}

#[inline]
fn expandable<F: HopFilter>(gv: View<'_, F>, u: NodeId, source: NodeId) -> bool {
    u == source || !gv.is_hub(u)
}

fn has_unseen<F: HopFilter>(gv: View<'_, F>, frontier: &[NodeId], source: NodeId, seen: &FastSet<NodeId>) -> bool {
    frontier.iter().any(|&u| {
        if !expandable(gv, u, source) {
            return false;
        }
        let mut base = false;
        gv.graph().for_each_arc_matching_codes(
            u,
            |code| gv.code_allowed(code),
            |v, code, arc| {
                if v != u && !seen.contains(&v) && gv.hop_allowed_decoded(u, v, code, arc, u == source, false) {
                    base = true;
                    return false;
                }
                true
            },
        );
        if base {
            return true;
        }
        gv.delta().is_some_and(|delta| {
            delta.delta_arcs(u).iter().any(|darc| {
                let v = darc.target;
                v != u
                    && (v as usize) < gv.node_count()
                    && !seen.contains(&v)
                    && gv.delta_hop_allowed(u, darc, u == source, false)
            })
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::build_csr;
    use crate::schema::{Direction, Schema};

    #[test]
    #[expect(clippy::many_single_char_names, reason = "concise graph test bindings (s, l, e, g, n, t)")]
    fn induced_edges_and_hub_holding() {
        let mut s = Schema::new(0.0);
        let l = s.add_label("Node", false).unwrap();
        let e = s.add_edge_type("LINK", 1.0, true).unwrap();
        // 0 -> 1 -> 2 -> 3, plus chord 1 -> 3
        let g =
            build_csr(&s, 4, vec![l; 4], &[(0, 1, e, None), (1, 2, e, None), (2, 3, e, None), (1, 3, e, None)], None);
        let view = g.view(s.all_edge_types_mask(), 100, Direction::Undirected);
        let n = neighbourhood(view, 0, 2, 100);
        assert_eq!(n.nodes, vec![0, 1, 2, 3]);
        assert_eq!(n.hops, vec![0, 1, 2, 2]);
        assert!(!n.truncated);
        assert_eq!(n.edges.len(), 4);
        assert!(n.edges.contains(&(2, 3, e, true)));

        // Truncated to 2 nodes keeps nearest.
        let t = neighbourhood(view, 0, 3, 2);
        assert_eq!(t.nodes, vec![0, 1]);
        assert!(t.truncated);

        // Hub holding: mark node 1 as degree 500 with threshold 10.
        let g_hub = build_csr(&s, 3, vec![l; 3], &[(0, 1, e, None), (1, 2, e, None)], Some(vec![1, 500, 1]));
        let v_hub = g_hub.view(s.all_edge_types_mask(), 10, Direction::Undirected);
        let nh = neighbourhood(v_hub, 0, 3, 100);
        assert_eq!(nh.nodes, vec![0, 1]);
        assert_eq!(nh.hubs_held, 1);

        // Expanding the hub itself works (source exemption).
        let from_hub = neighbourhood(v_hub, 1, 1, 100);
        assert_eq!(from_hub.nodes, vec![1, 0, 2]);
        assert_eq!(from_hub.hubs_held, 0);
    }

    #[test]
    #[expect(clippy::many_single_char_names, reason = "concise graph test bindings (s, l, e, g, n)")]
    fn directed_expand_respects_direction() {
        let mut s = Schema::new(0.0);
        let l = s.add_label("Node", false).unwrap();
        let e = s.add_edge_type("FLOW", 1.0, true).unwrap();
        // 0 -> 1 <- 2
        let g = build_csr(&s, 3, vec![l; 3], &[(0, 1, e, None), (2, 1, e, None)], None);
        let out_view = g.view(s.all_edge_types_mask(), 100, Direction::Outgoing);
        let n = neighbourhood(out_view, 0, 2, 100);
        assert_eq!(n.nodes, vec![0, 1]);
    }

    #[test]
    #[expect(clippy::many_single_char_names, reason = "concise graph test bindings (s, l, n, a, b, u, v, w)")]
    fn sorted_binary_probe_matches_linear_scan_on_multi_hub_and_random_graphs() {
        #[derive(Clone, Copy)]
        struct MinWeightFilter(f32);
        impl HopFilter for MinWeightFilter {
            fn allow_hop(
                &self,
                graph: &crate::graph::Graph,
                _u: NodeId,
                _v: NodeId,
                arc: usize,
                _edge_type: EdgeTypeId,
                _forward: bool,
            ) -> bool {
                graph.arc_explicit_weight(arc).is_none_or(|w| w >= self.0)
            }
        }

        let mut s = Schema::new(0.0);
        let l = s.add_label("Node", false).unwrap();
        let e0 = s.add_edge_type("A", 1.0, false).unwrap();
        let e1 = s.add_edge_type("B", 1.5, true).unwrap();
        let e2 = s.add_edge_type("C", 2.0, true).unwrap();

        // Build a graph with 3 mega-hubs (nodes 0, 1, 2) connected to each other and to many leaves
        // so that under tight `node_limit`, multiple hubs satisfy `deg(u) > 4 * nodes.len()`.
        let n = 400usize;
        let mut edges = Vec::new();
        for leaf in 3..200u32 {
            edges.push((0, leaf, e0, None));
        }
        for leaf in 150..350u32 {
            edges.push((1, leaf, e1, Some(1.2)));
        }
        for leaf in 250..400u32 {
            edges.push((2, leaf, e2, Some(0.8)));
        }
        // Hub-to-hub cross edges in both directions and with parallel edges.
        edges.push((0, 1, e0, None));
        edges.push((1, 0, e1, Some(0.5)));
        edges.push((1, 2, e2, Some(0.7)));
        edges.push((2, 0, e1, Some(1.1)));
        edges.push((0, 1, e0, Some(2.0))); // parallel edge

        let g_sorted = build_csr(&s, n, vec![l; n], &edges, None);
        let mut g_linear = build_csr(&s, n, vec![l; n], &edges, None);
        g_linear.set_sorted_csr_for_test(false);

        for dir in [Direction::Undirected, Direction::Outgoing, Direction::Incoming, Direction::Schema] {
            for mask in [s.all_edge_types_mask(), (1u64 << e0) | (1u64 << e1), 1u64 << e1] {
                for src in [0u32, 1, 2, 175] {
                    for limit in [5usize, 15, 40] {
                        let a = neighbourhood(g_sorted.view(mask, 10_000, dir), src, 2, limit);
                        let b = neighbourhood(g_linear.view(mask, 10_000, dir), src, 2, limit);
                        assert_eq!(a.nodes, b.nodes, "nodes mismatch dir={dir:?} mask={mask} src={src} lim={limit}");
                        assert_eq!(a.hops, b.hops);
                        assert_eq!(a.edges, b.edges, "edges mismatch dir={dir:?} mask={mask} src={src} lim={limit}");
                        assert_eq!(a.truncated, b.truncated);
                        assert_eq!(a.hubs_held, b.hubs_held);
                    }
                }
            }
        }

        // Property test: 40 deterministic pseudo-random graphs with custom HopFilter.
        let mut seed = 0x1234_5678_9abc_def0u64;
        let mut next_u64 = || {
            seed = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = seed;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        };

        for _ in 0..40 {
            let nodes_n = 60u32;
            let nodes_n_u64 = u64::from(nodes_n);
            let mut rand_edges = Vec::new();
            for _ in 0..450 {
                let u = u32::try_from(next_u64() % nodes_n_u64).unwrap();
                let v = u32::try_from(next_u64() % nodes_n_u64).unwrap();
                let et = u8::try_from(next_u64() % 3).unwrap();
                let w = if next_u64() & 1 == 0 {
                    Some(f32::from(u8::try_from((next_u64() % 20) + 1).unwrap()) * 0.25)
                } else {
                    None
                };
                rand_edges.push((u, v, et, w));
            }
            let gs = build_csr(&s, nodes_n as usize, vec![l; nodes_n as usize], &rand_edges, None);
            let mut gl = build_csr(&s, nodes_n as usize, vec![l; nodes_n as usize], &rand_edges, None);
            gl.set_sorted_csr_for_test(false);

            let filter = MinWeightFilter(1.5);
            let dir = match next_u64() % 4 {
                0 => Direction::Undirected,
                1 => Direction::Outgoing,
                2 => Direction::Incoming,
                _ => Direction::Schema,
            };
            let mask = (next_u64() & 0b111).max(1);
            let src = u32::try_from(next_u64() % nodes_n_u64).unwrap();
            let a = neighbourhood(gs.view(mask, 1000, dir).with_filter(filter), src, 2, 12);
            let b = neighbourhood(gl.view(mask, 1000, dir).with_filter(filter), src, 2, 12);
            assert_eq!(a.nodes, b.nodes);
            assert_eq!(a.edges, b.edges);
        }
    }
}
