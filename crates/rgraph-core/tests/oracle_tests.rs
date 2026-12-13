//! Randomized brute-force oracle tests verifying exact parity of `Searcher` (with `Potential`
//! and last-round pull-back), `yen::run`, `enumerate`, and `expand` across random directed,
//! undirected, mixed `Direction::Schema`, asymmetric, fractional-weight, and parallel-edge graphs.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration test helpers panic loudly on setup or invariant failures"
)]

use std::collections::{BTreeMap, BTreeSet, HashSet};

use rgraph_core::accel::{AccelScratch, ProfileAccelerator};
use rgraph_core::analytics;
use rgraph_core::enumerate::{self, Bounds};
use rgraph_core::expand;
use rgraph_core::graph::{
    ALL_LABELS, CancelToken, Graph, HopRules, NodeId, NoopPathFilter, View, arc_code, build_csr,
    build_csr_with_hot_cols,
};
use rgraph_core::hot_cols::MISSING_TIMESTAMP;
use rgraph_core::schema::{Direction, EdgeTypeId, EndpointPenalty, Profile, Schema};
use rgraph_core::search::{Mask, Potential, Searcher, Terminals};
use rgraph_core::temporal::{self, HopStage, HopTemplate, TemporalBounds};
use rgraph_core::yen;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn range(&mut self, upper: usize) -> usize {
        let upper_u64 = u64::try_from(upper).unwrap();
        usize::try_from(self.next() % upper_u64).unwrap()
    }

    fn range_u32(&mut self, upper: usize) -> u32 {
        u32::try_from(self.range(upper)).unwrap()
    }

    fn range_u8(&mut self, upper: usize) -> u8 {
        u8::try_from(self.range(upper)).unwrap()
    }

    fn range_f32(&mut self, upper: u16) -> f32 {
        f32::from(u16::try_from(self.range(usize::from(upper))).unwrap())
    }

    fn range_f64(&mut self, upper: u32) -> f64 {
        f64::from(self.range_u32(usize::try_from(upper).unwrap()))
    }
}

fn wrap_node(val: usize, n: usize) -> NodeId {
    NodeId::try_from(val % n).unwrap()
}

type PathSignature = (Vec<NodeId>, Vec<(EdgeTypeId, bool)>);
type BrutePath = (f64, Vec<NodeId>, Vec<(EdgeTypeId, bool)>);

#[expect(
    clippy::too_many_arguments,
    reason = "internal call passes explicit algorithmic parameters without wrapper allocation"
)]
fn brute_force_dfs(
    view: View<'_>,
    src: NodeId,
    dst: NodeId,
    u: NodeId,
    rem_hops: u8,
    cost: f64,
    cost_cap: f64,
    visited: &mut [bool],
    nodes: &mut Vec<NodeId>,
    hops: &mut Vec<(EdgeTypeId, bool)>,
    out: &mut BTreeMap<PathSignature, f64>,
) {
    if rem_hops == 0 {
        return;
    }
    let u_is_source = u == src;
    if !u_is_source && view.relay_blocked(u) {
        return;
    }
    for arc in view.arcs(u) {
        let v = view.arc_target(arc).expect("flat CSR");
        if visited[v as usize] {
            continue;
        }
        if !view.hop_allowed(u, v, arc, u_is_source, v == dst) {
            continue;
        }
        let w = view.arc_weight(u, arc).expect("flat CSR");
        let nc = cost + w;
        if nc > cost_cap + 1e-9 {
            continue;
        }
        let et = view.arc_type(arc).expect("flat CSR");
        let fwd = view.arc_forward(arc).expect("flat CSR");
        nodes.push(v);
        hops.push((et, fwd));
        if v == dst {
            let key = (nodes.clone(), hops.clone());
            out.entry(key).and_modify(|c| *c = c.min(nc)).or_insert(nc);
        } else if rem_hops > 1 {
            visited[v as usize] = true;
            brute_force_dfs(view, src, dst, v, rem_hops - 1, nc, cost_cap, visited, nodes, hops, out);
            visited[v as usize] = false;
        }
        hops.pop();
        nodes.pop();
    }
}

/// Exhaustive DFS collecting all simple paths from `src` to `dst` of length `1..=max_hops`
/// respecting every rule of `view`. Deduplicates by `(nodes, edge_types, forwards)` keeping
/// the minimum cost (exact multigraph simple-path semantics).
fn brute_force_simple_paths(view: View<'_>, src: NodeId, dst: NodeId, max_hops: u8, cost_cap: f64) -> Vec<BrutePath> {
    let mut best_by_key: BTreeMap<PathSignature, f64> = BTreeMap::new();
    let mut visited = vec![false; view.node_count()];
    visited[src as usize] = true;
    let mut nodes = vec![src];
    let mut hops: Vec<(EdgeTypeId, bool)> = Vec::new();

    brute_force_dfs(
        view,
        src,
        dst,
        src,
        max_hops,
        0.0,
        cost_cap,
        &mut visited,
        &mut nodes,
        &mut hops,
        &mut best_by_key,
    );

    let mut res: Vec<BrutePath> = best_by_key.into_iter().map(|((n, h), c)| (c, n, h)).collect();
    res.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)).then_with(|| a.2.cmp(&b.2)));
    res
}

fn random_graph(rng: &mut Rng) -> (Schema, Graph, Profile) {
    let mut schema = Schema::new(if rng.range(2) == 0 { 0.35 } else { 0.0 });
    let l0 = schema.add_label("Node", false).unwrap();
    let l1 = schema.add_label("Org", true).unwrap();
    // Mix of undirected, directed, asymmetric, and fractional weights.
    let e0 = schema.add_edge_type("UNDIR", 0.25, false).unwrap();
    let e1 = schema.add_edge_type_with_reverse("ASYM", 0.7, true, Some(2.1)).unwrap();
    let e2 = schema.add_edge_type("DIR", 1.3, true).unwrap();
    let e3 = schema.add_edge_type("MASS", 0.9, true).unwrap();

    let node_count = 6 + rng.range(5); // 6..10 nodes
    let labels: Vec<u8> = (0..node_count).map(|_| if rng.range(3) == 0 { l1 } else { l0 }).collect();
    let edge_count = 12 + rng.range(16);
    let mut edges = Vec::with_capacity(edge_count);
    for _ in 0..edge_count {
        let u = rng.range_u32(node_count);
        let mut v = rng.range_u32(node_count);
        if u == v {
            v = wrap_node(v as usize + 1, node_count);
        }
        let et = [e0, e1, e2, e3][rng.range(4)];
        let weight = if rng.range(4) == 0 { Some(0.15 + rng.range_f32(20) * 0.15) } else { None };
        edges.push((u, v, et, weight));
    }
    let graph = build_csr(&schema, node_count, labels, &edges, None);

    let mut mass_limits = BTreeMap::new();
    if rng.range(2) == 0 {
        mass_limits.insert(e3, 4);
    }
    let profile = Profile {
        name: "oracle".into(),
        allowed_types: schema.all_edge_types_mask(),
        direction: Direction::Undirected,
        hub_threshold: if rng.range(2) == 0 { 6 } else { 50 },
        max_hops: 5,
        default_cost_cap: 12.0,
        exempt_endpoints: rng.range(2) == 0,
        mass_limits,
    };
    (schema, graph, profile)
}

#[test]
fn randomized_oracle_matches_search_yen_and_enumerate_across_all_directions() {
    let mut rng = Rng(0xC0FF_EE42);
    let dirs = [Direction::Undirected, Direction::Outgoing, Direction::Incoming, Direction::Schema];

    for trial in 0..40 {
        let (_schema, g, profile) = random_graph(&mut rng);
        let rules = HopRules::from_profile(&profile);
        let n = g.node_count();
        let dir = dirs[trial % dirs.len()];
        let view = g.view_for(&profile).with_rules(&rules).with_direction(dir);

        let src = rng.range_u32(n);
        let mut dst = rng.range_u32(n);
        if dst == src {
            dst = wrap_node(dst as usize + 1, n);
        }
        let max_hops = 3 + rng.range_u8(3); // 3..=5
        let cost_cap = 4.5 + rng.range_f64(6);

        let truth = brute_force_simple_paths(view, src, dst, max_hops, cost_cap);

        // 1. Searcher (with Potential + pull-back) matches brute-force cheapest path cost.
        let mut sc = Searcher::new(n);
        let pot = Potential::build(view, &[dst], cost_cap * 0.5, 1024, 10_000);
        sc.run_to_with_cancel(
            view,
            src,
            dst,
            cost_cap,
            max_hops,
            Mask::default(),
            pot.as_ref(),
            rgraph_core::CancelToken::none(),
        );
        let got_path = sc.path(view, dst);
        match (truth.first(), got_path) {
            (None, None) => {}
            (Some((exp_cost, _, _)), Some(p)) => {
                assert!(
                    (p.cost - exp_cost).abs() < 1e-6,
                    "trial {trial} dir={dir:?} src={src} dst={dst}: expected cost {exp_cost}, got {} (path={:?})",
                    p.cost,
                    p.nodes
                );
                assert!(p.len() <= max_hops as usize);
            }
            (exp, got) => panic!("trial {trial} dir={dir:?} src={src} dst={dst}: exp={exp:?}, got={got:?}"),
        }

        // 2. Yen k=5 matches top-k costs of brute-force simple paths.
        let k = 5;
        let (ranked, _) = yen::run(&mut sc, view, &NoopPathFilter, src, dst, k, cost_cap, max_hops, 100);
        let exp_k = truth.len().min(k);
        assert_eq!(
            ranked.len(),
            exp_k,
            "trial {trial} dir={dir:?}: Yen count {} != brute-force top-k {}",
            ranked.len(),
            exp_k
        );
        for (i, r) in ranked.iter().enumerate() {
            assert!(
                (r.path.cost - truth[i].0).abs() < 1e-6,
                "trial {trial} dir={dir:?} rank {i}: Yen cost {} != oracle {}",
                r.path.cost,
                truth[i].0
            );
        }

        // 3. Enumerate shortest_only matches minimum-hop simple path count & optimal cost.
        let all_unbounded = brute_force_simple_paths(view, src, dst, max_hops, f64::INFINITY);
        let en = enumerate::enumerate(
            view,
            &NoopPathFilter,
            src,
            dst,
            Bounds { min_hops: 1, max_hops, limit: 200, shortest_only: true, budget: 2_000_000 },
        );
        if let Some(min_h) = all_unbounded.iter().map(|(_, ns, _)| ns.len() - 1).min() {
            let exp_shortest: Vec<_> = all_unbounded.iter().filter(|(_, ns, _)| ns.len() - 1 == min_h).collect();
            assert!(!en.truncated, "trial {trial}: unexpected truncation on tiny graph");
            assert_eq!(
                en.paths.len(),
                exp_shortest.len(),
                "trial {trial} dir={dir:?}: shortest count {} != oracle {}",
                en.paths.len(),
                exp_shortest.len()
            );
            if !exp_shortest.is_empty() {
                assert!((en.paths[0].cost - exp_shortest[0].0).abs() < 1e-6);
            }
        } else {
            assert!(en.paths.is_empty(), "trial {trial}: found unexpected shortest path");
        }
    }
}

#[test]
fn out_of_bounds_node_ids_never_panic() {
    let mut s = Schema::new(0.0);
    let l = s.add_label("N", false).unwrap();
    let e = s.add_edge_type("E", 1.0, false).unwrap();
    let g = build_csr(&s, 3, vec![l; 3], &[(0, 1, e, None)], None);
    let view = g.view(s.all_edge_types_mask(), 100, Direction::Undirected);

    let mut sc = Searcher::new(3);
    let st = sc.run_to(view, 99, 1, 10.0, 4, Mask::default());
    assert_eq!(st.settled, 0);
    assert!(sc.path(view, 99).is_none());

    let st2 = sc.run_to(view, 0, 99, 10.0, 4, Mask::default());
    assert_eq!(st2.settled, 0);

    assert!(Potential::build(view, &[99], 5.0, 100, 1000).is_none());
    let (ranked, _) = yen::run(&mut sc, view, &NoopPathFilter, 0, 99, 3, 10.0, 4, 20);
    assert!(ranked.is_empty());
    let en = enumerate::enumerate(
        view,
        &NoopPathFilter,
        99,
        1,
        Bounds { min_hops: 1, max_hops: 4, limit: 10, shortest_only: true, budget: 0 },
    );
    assert_eq!(en.paths.len(), 0);
    let nb = expand::neighbourhood(view, 99, 2, 10);
    assert_eq!(nb.nodes, Vec::<NodeId>::new());
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal call passes explicit algorithmic parameters without wrapper allocation"
)]
fn brute_force_cycles_dfs(
    view: View<'_>,
    seed: NodeId,
    u: NodeId,
    depth: u8,
    min_hops: u8,
    max_hops: u8,
    cost: f64,
    cost_cap: f64,
    reversible: bool,
    visited: &mut [bool],
    cur_hops: &mut Vec<(NodeId, NodeId, EdgeTypeId, bool)>,
    out: &mut BTreeMap<Vec<(NodeId, u8)>, f64>,
) {
    if depth >= max_hops {
        return;
    }
    if u != seed && view.is_hub(u) {
        return;
    }
    let u_is_source = u == seed && depth == 0;
    for arc in view.arcs(u) {
        let v = view.arc_target(arc).expect("flat CSR");
        if v == u {
            continue;
        }
        let next_depth = depth + 1;
        let closing = v == seed;
        let et = view.arc_type(arc).expect("flat CSR");
        let fwd = view.arc_forward(arc).expect("flat CSR");
        if closing {
            if next_depth < min_hops {
                continue;
            }
            if next_depth == 2 {
                let prev = cur_hops[0];
                if prev.2 == et && prev.3 != fwd {
                    continue;
                }
            }
        } else if next_depth >= max_hops || visited[v as usize] {
            continue;
        }
        let nc = cost + view.arc_weight(u, arc).expect("flat CSR");
        if nc > cost_cap + 1e-9 {
            continue;
        }
        if !view.hop_allowed(u, v, arc, u_is_source, closing) {
            continue;
        }
        cur_hops.push((u, v, et, fwd));
        if closing {
            let mut key: Vec<(NodeId, u8)> = cur_hops.iter().map(|h| (h.1, arc_code(h.2, h.3))).collect();
            if reversible {
                let mut rev_key: Vec<(NodeId, u8)> =
                    cur_hops.iter().rev().map(|h| (h.0, arc_code(h.2, !h.3))).collect();
                if rev_key < key {
                    std::mem::swap(&mut key, &mut rev_key);
                }
            }
            out.entry(key).and_modify(|c| *c = c.min(nc)).or_insert(nc);
        } else {
            visited[v as usize] = true;
            brute_force_cycles_dfs(
                view, seed, v, next_depth, min_hops, max_hops, nc, cost_cap, reversible, visited, cur_hops, out,
            );
            visited[v as usize] = false;
        }
        cur_hops.pop();
    }
}

/// Dense power-iteration Personalized `PageRank` oracle with exact dangling-node teleportation
/// and absorbing pruned-hub mass sinks (matching `analytics::ppr`).
fn brute_force_ppr(view: View<'_>, seeds: &[NodeId], alpha: f64) -> Vec<f64> {
    let n = view.node_count();
    let valid_seeds: Vec<NodeId> = seeds.iter().copied().filter(|&s| (s as usize) < n).collect();
    if valid_seeds.is_empty() {
        return vec![0.0; n];
    }
    let seed_set: BTreeSet<NodeId> = valid_seeds.iter().copied().collect();
    let mut adj: Vec<Vec<usize>> = vec![Vec::new(); n];
    let mut is_pruned_hub = vec![false; n];
    for (u_idx, nbrs) in adj.iter_mut().enumerate() {
        let u = NodeId::try_from(u_idx).unwrap();
        let is_seed = seed_set.contains(&u);
        if !is_seed && view.is_hub(u) {
            is_pruned_hub[u_idx] = true;
            continue;
        }
        for arc in view.arcs(u) {
            let v = view.arc_target(arc).expect("flat CSR");
            if v != u && view.hop_allowed(u, v, arc, is_seed, false) {
                nbrs.push(v as usize);
            }
        }
    }

    let mut teleport = vec![0.0f64; n];
    let inv_s = 1.0 / f64::from(u32::try_from(valid_seeds.len()).unwrap());
    for &s in &valid_seeds {
        teleport[s as usize] += inv_s;
    }

    // Residual-push power iteration: `p += alpha * r`, non-pruned dangling nodes teleport back
    // to `teleport`, pruned hubs sink `(1 - alpha) * r[u]` locally.
    let mut p = vec![0.0f64; n];
    let mut r = teleport.clone();
    let mut next_r = vec![0.0f64; n];
    for _ in 0..400 {
        next_r.fill(0.0);
        let mut dangling_mass = 0.0;
        let mut r_sum = 0.0;
        for (u, &ru) in r.iter().enumerate() {
            if ru == 0.0 {
                continue;
            }
            r_sum += ru;
            p[u] += alpha * ru;
            if is_pruned_hub[u] {
                continue;
            }
            let deg = adj[u].len();
            if deg == 0 {
                dangling_mass += ru;
            } else {
                let share = (1.0 - alpha) * ru / f64::from(u32::try_from(deg).unwrap());
                for &v in &adj[u] {
                    next_r[v] += share;
                }
            }
        }
        if dangling_mass > 0.0 {
            let tele_add = (1.0 - alpha) * dangling_mass;
            for (dst, &tp) in next_r.iter_mut().zip(&teleport) {
                *dst += tele_add * tp;
            }
        }
        std::mem::swap(&mut r, &mut next_r);
        if r_sum < 1e-13 {
            break;
        }
    }
    p
}

#[test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn randomized_analytics_oracle_matches_reach_meet_cycles_and_ppr() {
    let mut rng = Rng(0xA11A_171C_5EED);
    let dirs = [Direction::Undirected, Direction::Outgoing, Direction::Incoming, Direction::Schema];

    for trial in 0..32 {
        let (_schema, g, mut profile) = random_graph(&mut rng);
        // Also exercise partial edge-type bitmasks (never 0).
        if trial % 3 == 1 {
            profile.allowed_types = 0b0101;
        } else if trial % 3 == 2 {
            profile.allowed_types = 0b1011;
        }
        let rules = HopRules::from_profile(&profile);
        let n = g.node_count();
        let dir = dirs[trial % dirs.len()];
        let view = g.view_for(&profile).with_rules(&rules).with_direction(dir);
        let mut sc = Searcher::new(n);

        let src = rng.range_u32(n);
        let max_hops = 3 + rng.range_u8(2); // 3..=4
        let cost_cap = 4.0 + rng.range_f64(6);
        let n_id = NodeId::try_from(n).unwrap();

        // 1. analytics::reach vs brute-force cheapest simple path to every node v != src.
        let r = analytics::reach(&mut sc, view, src, max_hops, cost_cap, 0, CancelToken::none());
        let mut expected_reach: BTreeMap<NodeId, f64> = BTreeMap::new();
        for v in 0..n_id {
            if v == src {
                continue;
            }
            let paths = brute_force_simple_paths(view, src, v, max_hops, cost_cap);
            if let Some(best) = paths.first() {
                expected_reach.insert(v, best.0);
            }
        }
        assert_eq!(
            r.entries.len(),
            expected_reach.len(),
            "trial {trial} dir={dir:?}: reach count {} != oracle {}",
            r.entries.len(),
            expected_reach.len()
        );
        for e in &r.entries {
            let exp_cost = expected_reach[&e.node];
            assert!(
                (e.cost - exp_cost).abs() < 1e-6,
                "trial {trial} dir={dir:?} node {}: reach cost {} != oracle {exp_cost}",
                e.node,
                e.cost
            );
        }

        // 2. analytics::meet vs brute-force per-seed reach intersection.
        let s1 = src;
        let s2 = wrap_node(src as usize + 1 + rng.range(n - 1), n);
        let s3 = wrap_node(s2 as usize + 1 + rng.range(n - 1), n);
        let seeds = if s3 == s1 { vec![s1, s2] } else { vec![s1, s2, s3] };
        let seed_set: BTreeSet<NodeId> = seeds.iter().copied().collect();
        let min_seeds = 2;
        let m = analytics::meet(&mut sc, view, &seeds, max_hops, cost_cap, min_seeds, 0, CancelToken::none());

        let mut expected_meet: BTreeMap<NodeId, (usize, f64)> = BTreeMap::new();
        for v in 0..n_id {
            if seed_set.contains(&v) {
                continue;
            }
            let mut legs = Vec::new();
            for &s in &seeds {
                if let Some(best) = brute_force_simple_paths(view, s, v, max_hops, cost_cap).first() {
                    legs.push(best.0);
                }
            }
            if legs.len() >= min_seeds {
                expected_meet.insert(v, (legs.len(), legs.iter().sum()));
            }
        }
        assert_eq!(
            m.bridges.len(),
            expected_meet.len(),
            "trial {trial} dir={dir:?}: meet count {} != oracle {}",
            m.bridges.len(),
            expected_meet.len()
        );
        for b in &m.bridges {
            let (exp_cnt, exp_tot) = expected_meet[&b.node];
            assert_eq!(b.seeds_reached, exp_cnt);
            assert!(
                (b.total_cost - exp_tot).abs() < 1e-6,
                "trial {trial} dir={dir:?} bridge {}: meet cost {} != oracle {exp_tot}",
                b.node,
                b.total_cost
            );
        }

        // 3. analytics::cycles vs brute-force exhaustive cycle enumeration.
        let cyc_max_hops = 4;
        let cyc = analytics::cycles(view, src, 2, cyc_max_hops, cost_cap, 10_000, 10_000_000, CancelToken::none());
        let mut visited = vec![false; n];
        visited[src as usize] = true;
        let mut cur_hops = Vec::new();
        let mut exp_cycles: BTreeMap<Vec<(NodeId, u8)>, f64> = BTreeMap::new();
        brute_force_cycles_dfs(
            view,
            src,
            src,
            0,
            2,
            cyc_max_hops,
            0.0,
            cost_cap,
            view.is_reversible(),
            &mut visited,
            &mut cur_hops,
            &mut exp_cycles,
        );
        let mut exp_costs: Vec<f64> = exp_cycles.values().copied().collect();
        exp_costs.sort_by(f64::total_cmp);
        assert!(!cyc.truncated, "trial {trial}: unexpected cycle truncation");
        assert_eq!(
            cyc.cycles.len(),
            exp_costs.len(),
            "trial {trial} dir={dir:?} seed={src}: cycles count {} != oracle {}",
            cyc.cycles.len(),
            exp_costs.len()
        );
        for (i, (got, exp)) in cyc.cycles.iter().zip(&exp_costs).enumerate() {
            assert!(
                (got.cost - exp).abs() < 1e-6,
                "trial {trial} dir={dir:?} cycle #{i}: cost {} != oracle {exp}",
                got.cost
            );
            assert_eq!(got.nodes.first().copied(), Some(src));
            assert_eq!(got.nodes.last().copied(), Some(src));
        }

        // 4. analytics::ppr vs dense power-iteration oracle.
        let alpha = 0.2;
        let ppr_seeds = &seeds[..2];
        let ppr = analytics::ppr(view, ppr_seeds, alpha, 1e-7, 500_000, 0, CancelToken::none());
        let truth_ppr = brute_force_ppr(view, ppr_seeds, alpha);
        let mut got_ppr = vec![0.0f64; n];
        for &(node, score) in &ppr.scores {
            got_ppr[node as usize] = score;
        }
        let sum_scores: f64 = got_ppr.iter().sum();
        let truth_sum: f64 = truth_ppr.iter().sum();
        assert!(
            sum_scores + ppr.residual_sum <= 1.0 + 1e-6 && (sum_scores - truth_sum).abs() < 1e-4,
            "trial {trial} dir={dir:?}: PPR mass mismatch: scores={sum_scores}, residual={}, truth_sum={truth_sum}",
            ppr.residual_sum
        );
        for (node, (&got, &exp)) in got_ppr.iter().zip(&truth_ppr).enumerate() {
            assert!(
                (got - exp).abs() < 1e-4,
                "trial {trial} dir={dir:?} node={node}: PPR {got} != power-iter {exp} (residual_sum={})",
                ppr.residual_sum
            );
        }
    }
}

#[test]
fn ppr_does_not_stall_on_high_indegree_dangling_sink_blocked_hub_or_masked_edges() {
    // Case A: High-in-degree dangling sink in Direction::Outgoing.
    // Seed 0 points to sink 1; 150 other nodes also point INTO sink 1 (raw arc count at 1 = 151,
    // filtered outgoing degree at 1 = 0). With eps = 1e-3, raw-degree dilution would stall mass at 1.
    let mut s = Schema::new(0.0);
    let acc = s.add_label("Account", false).unwrap();
    let wire = s.add_edge_type("WIRE", 1.0, true).unwrap();
    let noise = s.add_edge_type("NOISE", 1.0, true).unwrap();

    let n = 160usize;
    let mut edges = Vec::new();
    edges.push((0, 1, wire, None));
    for u in 2..NodeId::try_from(n).unwrap() {
        edges.push((u, 1, wire, None));
    }
    let g = build_csr(&s, n, vec![acc; n], &edges, None);
    let view = g.view(s.all_edge_types_mask(), 1000, Direction::Outgoing);
    let alpha = 0.2;
    let ppr = analytics::ppr(view, &[0], alpha, 1e-3, 100_000, 0, CancelToken::none());
    let truth = brute_force_ppr(view, &[0], alpha);
    assert!(ppr.residual_sum < 2e-3, "dangling sink stalled mass: residual_sum={}", ppr.residual_sum);
    let score_0 = ppr.scores.iter().find(|&&(id, _)| id == 0).map_or(0.0, |x| x.1);
    let score_1 = ppr.scores.iter().find(|&&(id, _)| id == 1).map_or(0.0, |x| x.1);
    assert!((score_0 - truth[0]).abs() < 2e-3, "seed score {score_0} vs truth {}", truth[0]);
    assert!((score_1 - truth[1]).abs() < 2e-3, "sink score {score_1} vs truth {}", truth[1]);

    // Case B: Blocked hub (degree > hub_threshold) reached from seed 0.
    // Hub node 1 has 80 outgoing edges, but hub_threshold = 5 blocks expansion from hub 1,
    // making hub 1 effectively dangling (deg = 0) while raw arcs = 81.
    let mut hub_edges = vec![(0, 1, wire, None)];
    for v in 2..82u32 {
        hub_edges.push((1, v, wire, None));
    }
    let g_hub = build_csr(&s, 82, vec![acc; 82], &hub_edges, None);
    let view_hub = g_hub.view(s.all_edge_types_mask(), 5, Direction::Outgoing);
    let ppr_hub = analytics::ppr(view_hub, &[0], alpha, 1e-3, 100_000, 0, CancelToken::none());
    let truth_hub = brute_force_ppr(view_hub, &[0], alpha);
    assert!(ppr_hub.residual_sum < 2e-3, "blocked hub stalled mass: residual_sum={}", ppr_hub.residual_sum);
    for &(id, sc) in &ppr_hub.scores {
        assert!((sc - truth_hub[id as usize]).abs() < 2e-3, "hub case node {id}: {sc} vs {}", truth_hub[id as usize]);
    }

    // Case C: Edge-type masked node: node 1 has 120 NOISE outgoing edges and only 1 WIRE edge 1->2.
    // Query allows ONLY WIRE (mask = 1 << wire). Raw arcs(1) = 122, filtered deg(1) = 1.
    // Mass must flow 0 -> 1 -> 2 without stalling at 1!
    let mut masked_edges = vec![(0, 1, wire, None), (1, 2, wire, None), (2, 0, wire, None)];
    for v in 3..123u32 {
        masked_edges.push((1, v, noise, None));
    }
    let g_mask = build_csr(&s, 123, vec![acc; 123], &masked_edges, None);
    let wire_only = 1u64 << wire;
    let view_mask = g_mask.view(wire_only, 1000, Direction::Outgoing);
    let ppr_mask = analytics::ppr(view_mask, &[0], alpha, 1e-3, 100_000, 0, CancelToken::none());
    let truth_mask = brute_force_ppr(view_mask, &[0], alpha);
    assert!(ppr_mask.residual_sum < 3e-3, "edge-masked node stalled mass: residual_sum={}", ppr_mask.residual_sum);
    let score_2 = ppr_mask.scores.iter().find(|&&(id, _)| id == 2).map_or(0.0, |x| x.1);
    assert!((score_2 - truth_mask[2]).abs() < 3e-3, "node 2 score {score_2} vs truth {}", truth_mask[2]);

    // Case D: Cached-degree accumulation across many small sub-threshold incoming pushes.
    // Seed 0 fans out to 40 relays (1..=40), all pointing to collector 41 which has 30 outgoing
    // edges (42..72). At eps = 1e-3 each relay push (~0.016) is below 30 * 1e-3 = 0.03, so 41 is
    // popped once sub-threshold (populating deg_cache[41] = 30) and then re-enqueued once
    // accumulated residual crosses 30 * 1e-3.
    let mut acc_edges = Vec::new();
    for r in 1..=40u32 {
        acc_edges.push((0, r, wire, None));
        acc_edges.push((r, 41, wire, None));
    }
    for leaf in 42..72u32 {
        acc_edges.push((41, leaf, wire, None));
    }
    let g_acc = build_csr(&s, 72, vec![acc; 72], &acc_edges, None);
    let view_acc = g_acc.view(s.all_edge_types_mask(), 1000, Direction::Outgoing);
    let truth_acc = brute_force_ppr(view_acc, &[0], alpha);
    let ppr_acc_coarse = analytics::ppr(view_acc, &[0], alpha, 1e-3, 100_000, 0, CancelToken::none());
    let mut got_coarse = vec![0.0f64; 72];
    for &(id, sc) in &ppr_acc_coarse.scores {
        got_coarse[id as usize] = sc;
    }
    assert!(
        (got_coarse[41] - truth_acc[41]).abs() < 1e-2,
        "coarse collector 41: {} vs {}",
        got_coarse[41],
        truth_acc[41]
    );
    assert!((got_coarse[42] - truth_acc[42]).abs() < 1e-2, "coarse leaf 42: {} vs {}", got_coarse[42], truth_acc[42]);

    let ppr_acc_fine = analytics::ppr(view_acc, &[0], alpha, 1e-5, 200_000, 0, CancelToken::none());
    let mut got_fine = vec![0.0f64; 72];
    for &(id, sc) in &ppr_acc_fine.scores {
        got_fine[id as usize] = sc;
    }
    for (node, (&got, &exp)) in got_fine.iter().zip(&truth_acc).enumerate() {
        assert!((got - exp).abs() < 1e-3, "fine node {node}: {got} vs {exp}");
    }
}

#[test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn randomized_oracle_matches_with_allowed_labels_across_all_directions() {
    let mut rng = Rng(0x1ABE_1FA5_7001);
    let dirs = [Direction::Undirected, Direction::Outgoing, Direction::Incoming, Direction::Schema];

    for trial in 0..36 {
        let mut schema = Schema::new(if rng.range(2) == 0 { 0.3 } else { 0.0 });
        let l0 = schema.add_label("Person", false).unwrap();
        let l1 = schema.add_label("Company", true).unwrap();
        let l2 = schema.add_label("Account", false).unwrap();
        let e0 = schema.add_edge_type("UNDIR", 0.5, false).unwrap();
        let e1 = schema.add_edge_type_with_reverse("ASYM", 0.8, true, Some(1.9)).unwrap();
        let e2 = schema.add_edge_type("DIR", 1.1, true).unwrap();

        let node_count = 7 + rng.range(4); // 7..10 nodes
        let label_choices = [l0, l1, l2];
        let labels: Vec<u8> = (0..node_count).map(|_| label_choices[rng.range(3)]).collect();
        let edge_count = 14 + rng.range(14);
        let mut edges = Vec::with_capacity(edge_count);
        for _ in 0..edge_count {
            let u = rng.range_u32(node_count);
            let mut v = rng.range_u32(node_count);
            if u == v {
                v = wrap_node(v as usize + 1, node_count);
            }
            let et = [e0, e1, e2][rng.range(3)];
            let weight = if rng.range(4) == 0 { Some(0.25 + rng.range_f32(12) * 0.2) } else { None };
            edges.push((u, v, et, weight));
        }
        let graph = build_csr(&schema, node_count, labels, &edges, None);
        let dir = dirs[trial % dirs.len()];

        // Construct non-trivial allowed_labels masks (1 or 2 of the 3 labels allowed).
        let mut mask = [0u64; 4];
        let pick = 1 + rng.range(6); // 1..=6 (proper subsets of 3 labels)
        if (pick & 1) != 0 {
            mask[0] |= 1u64 << l0;
        }
        if (pick & 2) != 0 {
            mask[0] |= 1u64 << l1;
        }
        if (pick & 4) != 0 {
            mask[0] |= 1u64 << l2;
        }

        let hub_threshold = if rng.range(2) == 0 { 6 } else { 50 };
        let allowed_types = if trial % 4 == 0 { 1u64 << e0 } else { schema.all_edge_types_mask() };
        let view = graph.view(allowed_types, hub_threshold, dir).with_allowed_labels(mask);

        let src = rng.range_u32(node_count);
        let mut dst = rng.range_u32(node_count);
        if dst == src {
            dst = wrap_node(dst as usize + 1, node_count);
        }
        let max_hops = 3 + rng.range_u8(2);
        let cost_cap = 5.0 + rng.range_f64(5);

        let truth = brute_force_simple_paths(view, src, dst, max_hops, cost_cap);

        // 1. Searcher (with Potential + pull-back) matches brute-force optimal path cost.
        let mut sc = Searcher::new(node_count);
        let pot = Potential::build(view, &[dst], cost_cap * 0.5, 1024, 10_000);
        sc.run_to_with_cancel(view, src, dst, cost_cap, max_hops, Mask::default(), pot.as_ref(), CancelToken::none());
        let got_path = sc.path(view, dst);
        match (truth.first(), got_path) {
            (None, None) => {}
            (Some((exp_cost, _, _)), Some(path)) => {
                assert!((path.cost - exp_cost).abs() < 1e-6, "trial {trial}: pair {} != {exp_cost}", path.cost);
                for &mid in &path.nodes[1..path.nodes.len() - 1] {
                    assert!(view.is_label_allowed(graph.label(mid)), "disallowed intermediate {mid}");
                }
            }
            (exp, got) => panic!("trial {trial} dir={dir:?}: pair exp={exp:?} got={got:?}"),
        }

        // 2. If view.is_reversible(), flipping src <-> dst must yield identical optimal cost.
        if view.is_reversible() {
            let rev_truth = brute_force_simple_paths(view, dst, src, max_hops, cost_cap);
            #[expect(clippy::cast_possible_truncation, reason = "oracle path costs are small bounded finite floats")]
            {
                assert_eq!(truth.first().map(|x| x.0.round() as i64), rev_truth.first().map(|x| x.0.round() as i64));
            }
        }

        // 3. Yen k=4 matches brute-force top-k costs (also exercises endpoint-swap on reversible views).
        let (ranked, _) = yen::run(&mut sc, view, &NoopPathFilter, src, dst, 4, cost_cap, max_hops, 100);
        assert_eq!(ranked.len(), truth.len().min(4), "trial {trial} dir={dir:?}: yen count mismatch");
        for (i, item) in ranked.iter().enumerate() {
            assert!((item.path.cost - truth[i].0).abs() < 1e-6, "trial {trial} rank {i}: yen cost mismatch");
        }

        // 4. Enumerate (shortest_only = true and false) matches brute-force paths.
        let all_unbounded = brute_force_simple_paths(view, src, dst, max_hops, f64::INFINITY);
        let en_pat = enumerate::enumerate(
            view,
            &NoopPathFilter,
            src,
            dst,
            Bounds { min_hops: 1, max_hops, limit: 200, shortest_only: false, budget: 2_000_000 },
        );
        assert_eq!(en_pat.paths.len(), all_unbounded.len(), "trial {trial} dir={dir:?}: pattern count mismatch");

        // 5. Reach matches brute-force paths to allowed-label targets.
        let node_limit = NodeId::try_from(node_count).unwrap();
        let reach_res = analytics::reach(&mut sc, view, src, max_hops, cost_cap, 0, CancelToken::none());
        let mut exp_reach: BTreeMap<NodeId, f64> = BTreeMap::new();
        for v in 0..node_limit {
            if v == src || !view.is_label_allowed(graph.label(v)) {
                continue;
            }
            if let Some(best) = brute_force_simple_paths(view, src, v, max_hops, cost_cap).first() {
                exp_reach.insert(v, best.0);
            }
        }
        assert_eq!(reach_res.entries.len(), exp_reach.len(), "trial {trial} dir={dir:?}: reach count mismatch");
        for entry in &reach_res.entries {
            assert!((entry.cost - exp_reach[&entry.node]).abs() < 1e-6);
        }

        // 6. Meet matches intersection of per-seed allowed-label reach sets + leg count parity.
        let m_res = analytics::meet(&mut sc, view, &[src, dst], max_hops, cost_cap, 2, 0, CancelToken::none());
        let mut exp_meet: BTreeMap<NodeId, f64> = BTreeMap::new();
        for v in 0..node_limit {
            if v == src || v == dst || !view.is_label_allowed(graph.label(v)) {
                continue;
            }
            if let (Some(left_best), Some(right_best)) = (
                brute_force_simple_paths(view, src, v, max_hops, cost_cap).first(),
                brute_force_simple_paths(view, dst, v, max_hops, cost_cap).first(),
            ) {
                exp_meet.insert(v, left_best.0 + right_best.0);
            }
        }
        assert_eq!(m_res.bridges.len(), exp_meet.len(), "trial {trial} dir={dir:?}: meet count mismatch");
        for bridge in &m_res.bridges {
            assert_eq!(bridge.legs.len(), 2);
            assert!((bridge.total_cost - exp_meet[&bridge.node]).abs() < 1e-6);
        }

        // 7. Cycles matches brute-force cycles under allowed_labels.
        let c_res = analytics::cycles(view, src, 2, max_hops, cost_cap, 50, 2_000_000, CancelToken::none());
        let mut exp_cycles: BTreeMap<Vec<(NodeId, u8)>, f64> = BTreeMap::new();
        let mut visited = vec![false; node_count];
        visited[src as usize] = true;
        let mut cur_hops = Vec::new();
        brute_force_cycles_dfs(
            view,
            src,
            src,
            0,
            2,
            max_hops,
            0.0,
            cost_cap,
            view.is_reversible(),
            &mut visited,
            &mut cur_hops,
            &mut exp_cycles,
        );
        assert_eq!(c_res.cycles.len(), exp_cycles.len(), "trial {trial} dir={dir:?}: cycles count mismatch");

        // 8. PPR matches dense power iteration under allowed_labels.
        let p_res = analytics::ppr(view, &[src], 0.15, 1e-5, 200_000, 0, CancelToken::none());
        let p_truth = brute_force_ppr(view, &[src], 0.15);
        let mut got_p = vec![0.0f64; node_count];
        for &(id, sc_v) in &p_res.scores {
            got_p[id as usize] = sc_v;
        }
        for (node, (&got, &exp)) in got_p.iter().zip(&p_truth).enumerate() {
            assert!((got - exp).abs() < 2e-3, "trial {trial} ppr node {node}: {got} vs {exp}");
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal call passes explicit algorithmic parameters without wrapper allocation"
)]
fn brute_force_temporal_dfs(
    view: View<'_>,
    dst: NodeId,
    u: NodeId,
    depth: u8,
    max_hops: u8,
    cost: f64,
    cost_cap: f64,
    prev_ts: Option<i64>,
    temporal: TemporalBounds,
    hop_template: Option<&HopTemplate>,
    visited: &mut [bool],
    nodes: &mut Vec<NodeId>,
    hops: &mut Vec<(EdgeTypeId, bool)>,
    out: &mut BTreeMap<PathSignature, f64>,
) {
    let target_len = hop_template.filter(|t| !t.is_empty()).map(|t| u8::try_from(t.len()).unwrap());
    let limit_hops = target_len.unwrap_or(max_hops);
    if depth >= limit_hops {
        return;
    }
    let u_is_source = depth == 0;
    if !u_is_source && view.relay_blocked(u) {
        return;
    }
    let g = view.graph();
    let stage = hop_template.filter(|t| !t.is_empty()).map(|t| t.stages[depth as usize]);
    for arc in view.arcs(u) {
        let v = g.arc_target(arc).expect("flat CSR");
        if visited[v as usize] {
            continue;
        }
        let next_depth = depth + 1;
        if let Some(req_len) = target_len
            && v == dst
            && next_depth != req_len
        {
            continue;
        }
        let et = g.arc_type(arc).expect("flat CSR");
        if let Some(st) = stage
            && !st.allows(et, g.label(v))
        {
            continue;
        }
        let ts = g.arc_timestamp(arc);
        if !temporal.allows_transition(prev_ts, ts) {
            continue;
        }
        if !view.hop_allowed(u, v, arc, u_is_source, v == dst) {
            continue;
        }
        let w = view.arc_weight(u, arc).expect("flat CSR");
        let nc = cost + w;
        if nc > cost_cap + 1e-9 {
            continue;
        }
        let fwd = g.arc_forward(arc).expect("flat CSR");
        nodes.push(v);
        hops.push((et, fwd));
        if v == dst {
            if target_len.is_none_or(|req| next_depth == req) {
                let key = (nodes.clone(), hops.clone());
                out.entry(key).and_modify(|c| *c = c.min(nc)).or_insert(nc);
            }
        } else if next_depth < limit_hops {
            visited[v as usize] = true;
            brute_force_temporal_dfs(
                view,
                dst,
                v,
                next_depth,
                max_hops,
                nc,
                cost_cap,
                ts,
                temporal,
                hop_template,
                visited,
                nodes,
                hops,
                out,
            );
            visited[v as usize] = false;
        }
        hops.pop();
        nodes.pop();
    }
}

fn brute_force_temporal_paths(
    view: View<'_>,
    src: NodeId,
    dst: NodeId,
    max_hops: u8,
    cost_cap: f64,
    temporal: TemporalBounds,
    hop_template: Option<&HopTemplate>,
) -> Vec<BrutePath> {
    let mut best_by_key: BTreeMap<PathSignature, f64> = BTreeMap::new();
    let mut visited = vec![false; view.node_count()];
    visited[src as usize] = true;
    let mut nodes = vec![src];
    let mut hops = Vec::new();
    brute_force_temporal_dfs(
        view,
        dst,
        src,
        0,
        max_hops,
        0.0,
        cost_cap,
        None,
        temporal,
        hop_template,
        &mut visited,
        &mut nodes,
        &mut hops,
        &mut best_by_key,
    );
    let mut res: Vec<BrutePath> = best_by_key.into_iter().map(|((n, h), c)| (c, n, h)).collect();
    res.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)).then_with(|| a.2.cmp(&b.2)));
    res
}

fn random_temporal_graph(rng: &mut Rng) -> (Schema, Graph, Profile) {
    let mut schema = Schema::new(if rng.range(2) == 0 { 0.25 } else { 0.0 });
    let l0 = schema.add_label("Person", false).unwrap();
    let l1 = schema.add_label("Account", false).unwrap();
    let l2 = schema.add_label("Org", true).unwrap();
    let e0 = schema.add_edge_type("OWNS", 0.5, false).unwrap();
    let e1 = schema.add_edge_type_with_reverse("WIRE", 0.8, true, Some(1.9)).unwrap();
    let e2 = schema.add_edge_type("PAYS", 1.1, true).unwrap();
    let e3 = schema.add_edge_type("LINK", 0.7, false).unwrap();

    let node_count = 6 + rng.range(4); // 6..9 nodes
    let labels: Vec<u8> = (0..node_count).map(|_| [l0, l1, l2][rng.range(3)]).collect();
    let edge_count = 16 + rng.range(16);
    let mut edges = Vec::with_capacity(edge_count);
    let mut timestamps = Vec::with_capacity(edge_count);
    for _ in 0..edge_count {
        let u = rng.range_u32(node_count);
        let mut v = rng.range_u32(node_count);
        if u == v {
            v = wrap_node(v as usize + 1, node_count);
        }
        let et = [e0, e1, e2, e3][rng.range(4)];
        let weight = if rng.range(3) == 0 { Some(0.2 + rng.range_f32(15) * 0.2) } else { None };
        let ts = if rng.range(10) == 0 { MISSING_TIMESTAMP } else { 100 + i64::try_from(rng.range(20)).unwrap() * 10 };
        edges.push((u, v, et, weight));
        timestamps.push(ts);
    }
    let graph = build_csr_with_hot_cols(&schema, node_count, labels, &edges, None, Some(&timestamps), None, None, None);
    let mut mass_limits = BTreeMap::new();
    if rng.range(3) == 0 {
        mass_limits.insert(e3, 6);
    }
    let profile = Profile {
        name: "temporal-oracle".into(),
        allowed_types: schema.all_edge_types_mask(),
        direction: Direction::Undirected,
        hub_threshold: if rng.range(3) == 0 { 8 } else { 50 },
        max_hops: 4,
        default_cost_cap: 15.0,
        exempt_endpoints: rng.range(2) == 0,
        mass_limits,
    };
    (schema, graph, profile)
}

#[test]
fn randomized_differential_temporal_oracle_matches_shortest_and_k_shortest() {
    let mut rng = Rng(0x7E49_0A11_CAFE);
    let dirs = [Direction::Undirected, Direction::Outgoing, Direction::Incoming, Direction::Schema];

    for trial in 0..80 {
        let (_schema, g, profile) = random_temporal_graph(&mut rng);
        let rules = HopRules::from_profile(&profile);
        let n = g.node_count();
        let dir = dirs[trial % dirs.len()];
        let view = g.view_for(&profile).with_rules(&rules).with_direction(dir);

        let src = rng.range_u32(n);
        let mut dst = rng.range_u32(n);
        if dst == src {
            dst = wrap_node(dst as usize + 1, n);
        }
        let max_hops = 2 + rng.range_u8(3); // 2..=4
        let cost_cap = 5.0 + rng.range_f64(8);

        let bounds = match trial % 5 {
            0 => TemporalBounds::monotonic(),
            1 => TemporalBounds::monotonic().with_min_ts(120).with_max_ts(270),
            2 => TemporalBounds::monotonic().with_min_gap(20),
            3 => TemporalBounds::monotonic().with_min_gap(10).with_max_gap(90),
            _ => TemporalBounds::none().with_max_gap(60).with_min_ts(110),
        };

        let truth = brute_force_temporal_paths(view, src, dst, max_hops, cost_cap, bounds, None);

        // 1. temporal::shortest_path matches brute-force minimum cost exactly.
        let (got, _) = temporal::shortest_path(view, src, dst, cost_cap, max_hops, bounds, None, CancelToken::none());
        match (truth.first(), got) {
            (None, None) => {}
            (Some((exp_cost, _, _)), Some(p)) => {
                assert!(
                    (p.cost - exp_cost).abs() < 1e-6,
                    "temporal trial {trial} dir={dir:?} bounds={bounds:?}: expected cost {exp_cost}, got {} (nodes={:?})",
                    p.cost,
                    p.nodes
                );
                assert!(p.len() <= max_hops as usize);
            }
            (exp, got) => {
                panic!("temporal trial {trial} dir={dir:?} bounds={bounds:?}: exp={exp:?}, got={got:?}")
            }
        }

        // 2. temporal::k_shortest_paths matches brute-force top-k costs exactly.
        let k = 5;
        let (ranked, _) = temporal::k_shortest_paths(
            view,
            &NoopPathFilter,
            src,
            dst,
            k,
            cost_cap,
            max_hops,
            400,
            bounds,
            None,
            CancelToken::none(),
        );
        let exp_k = truth.len().min(k);
        assert_eq!(
            ranked.len(),
            exp_k,
            "temporal yen trial {trial} dir={dir:?} bounds={bounds:?}: got {} != oracle {}",
            ranked.len(),
            exp_k
        );
        for (i, r) in ranked.iter().enumerate() {
            assert!(
                (r.path.cost - truth[i].0).abs() < 1e-6,
                "temporal yen trial {trial} rank {i}: got {} != oracle {}",
                r.path.cost,
                truth[i].0
            );
        }
    }
}

#[test]
fn randomized_differential_hop_template_oracle_matches_shortest_and_k_shortest() {
    let mut rng = Rng(0xB00B_7E49_1234);
    let dirs = [Direction::Undirected, Direction::Outgoing, Direction::Incoming, Direction::Schema];

    for trial in 0..60 {
        let (schema, g, profile) = random_temporal_graph(&mut rng);
        let rules = HopRules::from_profile(&profile);
        let n = g.node_count();
        let dir = dirs[trial % dirs.len()];
        let view = g.view_for(&profile).with_rules(&rules).with_direction(dir);

        let src = rng.range_u32(n);
        let mut dst = rng.range_u32(n);
        if dst == src {
            dst = wrap_node(dst as usize + 1, n);
        }

        let stages_len = 2 + rng.range(3); // 2..=4 stages
        let mut stages = Vec::with_capacity(stages_len);
        for _ in 0..stages_len {
            let et_mask = (1u64 << rng.range_u8(4)) | (1u64 << rng.range_u8(4));
            let target_labels = if rng.range(3) == 0 {
                ALL_LABELS
            } else {
                let mut m = [0u64; 4];
                for _ in 0..2 {
                    let lid = schema.labels[rng.range(schema.labels.len())].id;
                    m[(lid >> 6) as usize] |= 1u64 << (lid & 63);
                }
                m
            };
            stages.push(HopStage::new(et_mask, target_labels));
        }
        let tmpl = HopTemplate::new(stages);
        let max_hops = u8::try_from(stages_len).unwrap();
        let cost_cap = 12.0;

        // Test both pure hop template and combined hop template + temporal bounds.
        let bounds =
            if trial % 2 == 0 { TemporalBounds::none() } else { TemporalBounds::monotonic().with_max_gap(120) };

        let truth = brute_force_temporal_paths(view, src, dst, max_hops, cost_cap, bounds, Some(&tmpl));

        let (got, _) =
            temporal::shortest_path(view, src, dst, cost_cap, max_hops, bounds, Some(&tmpl), CancelToken::none());
        match (truth.first(), got) {
            (None, None) => {}
            (Some((exp_cost, _, _)), Some(p)) => {
                assert_eq!(p.len(), tmpl.len());
                assert!(
                    (p.cost - exp_cost).abs() < 1e-6,
                    "template trial {trial} dir={dir:?}: expected cost {exp_cost}, got {}",
                    p.cost
                );
            }
            (exp, got) => panic!("template trial {trial} dir={dir:?}: exp={exp:?}, got={got:?}"),
        }

        let k = 5;
        let (ranked, _) = temporal::k_shortest_paths(
            view,
            &NoopPathFilter,
            src,
            dst,
            k,
            cost_cap,
            max_hops,
            400,
            bounds,
            Some(&tmpl),
            CancelToken::none(),
        );
        let exp_k = truth.len().min(k);
        assert_eq!(
            ranked.len(),
            exp_k,
            "template yen trial {trial} dir={dir:?}: got {} != oracle {}",
            ranked.len(),
            exp_k
        );
        for (i, r) in ranked.iter().enumerate() {
            assert_eq!(r.path.len(), tmpl.len());
            assert!(
                (r.path.cost - truth[i].0).abs() < 1e-6,
                "template yen trial {trial} rank {i}: got {} != oracle {}",
                r.path.cost,
                truth[i].0
            );
        }
    }
}

#[test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn randomized_delta_overlay_replacement_and_predicate_oracle() {
    use rgraph_core::delta::{DeltaEdge, DeltaOverlay};
    use rgraph_core::hot_cols::{EdgePredicate, MISSING_AMOUNT, UNSET_NODE_CODE, UNSET_NODE_SCORE};

    let mut rng = Rng(0xD317_A099_BEEF);
    let dirs =
        [Direction::Undirected, Direction::Outgoing, Direction::Incoming, Direction::Schema, Direction::SchemaReverse];

    for trial in 0..60 {
        let mut schema = Schema::new(if rng.range(2) == 0 { 0.2 } else { 0.0 });
        let l0 = schema.add_label("Person", false).unwrap();
        let l1 = schema.add_label("Account", false).unwrap();
        let l2 = schema.add_label("Org", true).unwrap();
        let e0 = schema.add_edge_type("OWNS", 0.5, false).unwrap();
        let e1 = schema.add_edge_type_with_reverse("WIRE", 0.8, true, Some(1.7)).unwrap();
        let e2 = schema.add_edge_type("PAYS", 1.1, true).unwrap();

        let node_count = 6 + rng.range(3); // 6..8 nodes
        let labels: Vec<u8> = (0..node_count).map(|_| [l0, l1, l2][rng.range(3)]).collect();
        let codes: Vec<u32> = (0..node_count).map(|_| [UNSET_NODE_CODE, 10, 20, 30][rng.range(4)]).collect();
        let scores: Vec<f32> = (0..node_count).map(|_| [UNSET_NODE_SCORE, 0.2, 0.5, 0.9][rng.range(4)]).collect();

        let edge_count = 12 + rng.range(10);
        let mut base_edges = Vec::with_capacity(edge_count);
        let mut base_ts = Vec::with_capacity(edge_count);
        let mut base_amt = Vec::with_capacity(edge_count);
        for _ in 0..edge_count {
            let u = rng.range_u32(node_count);
            let mut v = rng.range_u32(node_count);
            if u == v {
                v = wrap_node(v as usize + 1, node_count);
            }
            let et = [e0, e1, e2][rng.range(3)];
            let weight = if rng.range(3) == 0 { Some(0.3 + rng.range_f32(10) * 0.25) } else { None };
            let ts =
                if rng.range(8) == 0 { MISSING_TIMESTAMP } else { 100 + i64::try_from(rng.range(15)).unwrap() * 10 };
            let amt = if rng.range(8) == 0 { MISSING_AMOUNT } else { 100.0 + rng.range_f64(10) * 100.0 };
            base_edges.push((u, v, et, weight));
            base_ts.push(ts);
            base_amt.push(amt);
        }

        let base_g = build_csr_with_hot_cols(
            &schema,
            node_count,
            labels.clone(),
            &base_edges,
            None,
            Some(&base_ts),
            Some(&base_amt),
            Some(codes.clone()),
            Some(scores.clone()),
        );

        let mut delta = DeltaOverlay::new();
        // Tombstone 2..=4 random base edges (and replace some of them with same (u, v, et) but new weight/ts/amt!).
        let mut tombstoned = BTreeSet::new();
        let del_count = 2 + rng.range(3);
        for _ in 0..del_count {
            let idx = rng.range(base_edges.len());
            let (u, v, et, _) = base_edges[idx];
            delta.delete_edge(u, v, et).unwrap();
            tombstoned.insert((u, v, et));
            if rng.range(2) == 0 {
                // Replace the tombstoned edge with a new delta edge having same (u, v, et) and new attrs!
                let nw = 0.25 + rng.range_f32(8) * 0.3;
                let nts = 110 + i64::try_from(rng.range(15)).unwrap() * 10;
                let namt = 150.0 + rng.range_f64(10) * 100.0;
                delta.add_edge(DeltaEdge::new(u, v, et).with_weight(nw).with_timestamp(nts).with_amount(namt)).unwrap();
            }
        }
        // Add 2..=4 brand new delta edges.
        let add_count = 2 + rng.range(3);
        for _ in 0..add_count {
            let u = rng.range_u32(node_count);
            let mut v = rng.range_u32(node_count);
            if u == v {
                v = wrap_node(v as usize + 1, node_count);
            }
            let et = [e0, e1, e2][rng.range(3)];
            let mut de = DeltaEdge::new(u, v, et);
            if rng.range(2) == 0 {
                de = de.with_weight(0.2 + rng.range_f32(10) * 0.3);
            }
            if rng.range(5) != 0 {
                de = de.with_timestamp(100 + i64::try_from(rng.range(15)).unwrap() * 10);
            }
            if rng.range(5) != 0 {
                de = de.with_amount(100.0 + rng.range_f64(10) * 100.0);
            }
            delta.add_edge(de).unwrap();
        }

        // Materialize exact equivalent CSR graph.
        let mut mat_edges = Vec::new();
        let mut mat_ts = Vec::new();
        let mut mat_amt = Vec::new();
        for (i, &(u, v, et, weight)) in base_edges.iter().enumerate() {
            if !tombstoned.contains(&(u, v, et)) {
                mat_edges.push((u, v, et, weight));
                mat_ts.push(base_ts[i]);
                mat_amt.push(base_amt[i]);
            }
        }
        for edge in delta.iter_added_edges() {
            mat_edges.push((edge.from, edge.to, edge.edge_type, edge.weight));
            mat_ts.push(edge.timestamp.unwrap_or(MISSING_TIMESTAMP));
            mat_amt.push(edge.amount.unwrap_or(MISSING_AMOUNT));
        }
        // Note: use base graph's degrees as explicit degrees on mat_g so hub/penalty behavior matches DeltaOverlay!
        let node_limit = NodeId::try_from(node_count).unwrap();
        let base_degs: Vec<u32> = (0..node_limit).map(|u| base_g.degree(u)).collect();
        let mat_g = build_csr_with_hot_cols(
            &schema,
            node_count,
            labels,
            &mat_edges,
            Some(base_degs),
            Some(&mat_ts),
            Some(&mat_amt),
            Some(codes),
            Some(scores),
        );

        let dir = dirs[trial % dirs.len()];
        let src = rng.range_u32(node_count);
        let mut dst = rng.range_u32(node_count);
        if dst == src {
            dst = wrap_node(dst as usize + 1, node_count);
        }
        let max_hops = 2 + rng.range_u8(3);
        let cost_cap = 8.0;
        let all = schema.all_edge_types_mask();
        let allowed_codes = [10u32, 20, 30];
        let pred = match trial % 4 {
            0 => EdgePredicate::new(),
            1 => EdgePredicate::new().with_min_amount(250.0).with_min_ts(110),
            2 => EdgePredicate::new().with_allowed_node_codes(&allowed_codes),
            _ => EdgePredicate::new().with_min_node_score(0.3).with_max_amount(800.0),
        };

        let dv = base_g.view(all, 50, dir).with_delta(&delta).with_filter(pred);
        let mv = mat_g.view(all, 50, dir).with_filter(pred);

        // 1. Pair search + Potential
        let pot_d = Potential::build(dv, &[dst], cost_cap * 0.5, 100, 1000);
        let pot_m = Potential::build(mv, &[dst], cost_cap * 0.5, 100, 1000);
        let mut sc_d = Searcher::new(node_count);
        let mut sc_m = Searcher::new(node_count);
        sc_d.run_to_with_cancel(dv, src, dst, cost_cap, max_hops, Mask::default(), pot_d.as_ref(), CancelToken::none());
        sc_m.run_to_with_cancel(mv, src, dst, cost_cap, max_hops, Mask::default(), pot_m.as_ref(), CancelToken::none());
        let pd = sc_d.path(dv, dst);
        let pm = sc_m.path(mv, dst);
        match (&pd, &pm) {
            (None, None) => {}
            (Some(lhs), Some(rhs)) => {
                assert!(
                    (lhs.cost - rhs.cost).abs() < 1e-6,
                    "delta pair trial {trial} dir={dir:?} pred={pred:?}: delta={lhs:?} vs mat={rhs:?}"
                );
            }
            _ => panic!("delta pair trial {trial} dir={dir:?} pred={pred:?}: delta={pd:?} vs mat={pm:?}"),
        }

        // 2. Yen k-shortest
        let (yd, _) = yen::run(&mut sc_d, dv, &NoopPathFilter, src, dst, 5, cost_cap, max_hops, 100);
        let (ym, _) = yen::run(&mut sc_m, mv, &NoopPathFilter, src, dst, 5, cost_cap, max_hops, 100);
        assert_eq!(yd.len(), ym.len(), "delta yen len trial {trial} dir={dir:?}");
        for (i, (lhs, rhs)) in yd.iter().zip(&ym).enumerate() {
            assert!(
                (lhs.path.cost - rhs.path.cost).abs() < 1e-6,
                "delta yen cost trial {trial} rank {i} dir={dir:?}: {} vs {}",
                lhs.path.cost,
                rhs.path.cost
            );
        }

        // 3. Enumerate
        for shortest_only in [true, false] {
            let bounds = Bounds { min_hops: 1, max_hops, limit: 30, shortest_only, budget: 0 };
            let ed = enumerate::enumerate(dv, &NoopPathFilter, src, dst, bounds);
            let em = enumerate::enumerate(mv, &NoopPathFilter, src, dst, bounds);
            assert_eq!(ed.paths.len(), em.paths.len(), "delta enum trial {trial} shortest={shortest_only} dir={dir:?}");
        }

        // 4. Temporal (including negative min_gap!)
        let tb = match trial % 4 {
            0 => TemporalBounds::monotonic(),
            1 => TemporalBounds::monotonic().with_min_gap(10).with_max_gap(80),
            2 => TemporalBounds::none().with_min_gap(-20).with_max_gap(50),
            _ => TemporalBounds::none().with_min_gap(-30),
        };
        let (td, _) = temporal::shortest_path(dv, src, dst, cost_cap, max_hops, tb, None, CancelToken::none());
        let (tm, _) = temporal::shortest_path(mv, src, dst, cost_cap, max_hops, tb, None, CancelToken::none());
        match (&td, &tm) {
            (None, None) => {}
            (Some(lhs), Some(rhs)) => {
                assert!(
                    (lhs.cost - rhs.cost).abs() < 1e-6,
                    "delta temporal trial {trial} dir={dir:?} tb={tb:?}: delta={lhs:?} vs mat={rhs:?}"
                );
            }
            _ => panic!("delta temporal trial {trial} dir={dir:?} tb={tb:?}: delta={td:?} vs mat={tm:?}"),
        }
        let (temp_k_delta, _) = temporal::k_shortest_paths(
            dv,
            &NoopPathFilter,
            src,
            dst,
            4,
            cost_cap,
            max_hops,
            100,
            tb,
            None,
            CancelToken::none(),
        );
        let (temp_k_mat, _) = temporal::k_shortest_paths(
            mv,
            &NoopPathFilter,
            src,
            dst,
            4,
            cost_cap,
            max_hops,
            100,
            tb,
            None,
            CancelToken::none(),
        );
        assert_eq!(temp_k_delta.len(), temp_k_mat.len(), "delta temporal yen len trial {trial} dir={dir:?} tb={tb:?}");
        for (i, (lhs, rhs)) in temp_k_delta.iter().zip(&temp_k_mat).enumerate() {
            assert!(
                (lhs.path.cost - rhs.path.cost).abs() < 1e-6,
                "delta temporal yen cost trial {trial} rank {i}: {} vs {}",
                lhs.path.cost,
                rhs.path.cost
            );
        }

        // 5. Expand & Cycles
        let exp_d = expand::neighbourhood(dv, src, 2, 20);
        let exp_m = expand::neighbourhood(mv, src, 2, 20);
        let mut dn = exp_d.nodes.clone();
        let mut mn = exp_m.nodes.clone();
        dn.sort_unstable();
        mn.sort_unstable();
        assert_eq!(dn, mn, "delta expand nodes trial {trial} dir={dir:?}");
        assert_eq!(exp_d.edges, exp_m.edges, "delta expand edges trial {trial} dir={dir:?}");

        let cyc_d = analytics::cycles(dv, src, 2, 4, cost_cap, 20, 0, CancelToken::none());
        let cyc_m = analytics::cycles(mv, src, 2, 4, cost_cap, 20, 0, CancelToken::none());
        assert_eq!(cyc_d.cycles.len(), cyc_m.cycles.len(), "delta cycles trial {trial} dir={dir:?}");
    }
}

#[test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn randomized_endpoint_penalty_hop_rules_potential_and_sorted_csr_oracle() {
    let mut rng = Rng(0xE1D9_0E17_CAFE_BABEu64);
    let dirs = [Direction::Undirected, Direction::Outgoing, Direction::Incoming, Direction::Schema];

    for trial in 0..48 {
        let alpha = if trial % 6 == 0 { 0.0 } else { 0.45 };
        let mut schema = Schema::new(alpha);
        let l_person = schema.add_label("Person", false).unwrap();
        // Exercise both all-unpenalized-labels (only EndpointPenalty active!) and mixed penalized labels.
        let l_company = schema.add_label("Company", trial % 3 != 0).unwrap();

        let e_def = schema.add_edge_type("DEF", 0.6, false).unwrap();
        let e_tgt = schema.add_edge_type("TGT", 0.9, true).unwrap();
        let e_both = schema.add_edge_type("BOTH", 1.2, false).unwrap();
        let e_asym = schema.add_edge_type_with_reverse("ASYM_TGT", 0.8, true, Some(2.4)).unwrap();
        let e_heavy = schema.add_edge_type("HEAVY_BOTH", 3.5, true).unwrap();

        schema.set_edge_type_endpoint_penalty(e_tgt, EndpointPenalty::Target).unwrap();
        schema.set_edge_type_endpoint_penalty(e_both, EndpointPenalty::Both).unwrap();
        schema.set_edge_type_endpoint_penalty(e_asym, EndpointPenalty::Target).unwrap();
        schema.set_edge_type_endpoint_penalty(e_heavy, EndpointPenalty::Both).unwrap();

        // Core small graph (8..11 nodes) plus optional leaf burst on a high-degree node (>= 64 arcs)
        // on every 3rd trial so sorted-CSR selective code-range slicing is heavily exercised in both
        // `Potential::build_with_cancel` and `Searcher::relax_row_fast` while DFS stays tiny.
        let core_n = 8 + rng.range(4);
        let has_burst = trial % 3 == 0;
        let burst_leaves = if has_burst { 72 } else { 0 };
        let node_count = core_n + burst_leaves;

        let mut labels: Vec<u8> =
            (0..node_count).map(|_| if rng.range(3) == 0 { l_company } else { l_person }).collect();
        let edge_count = 18 + rng.range(18);
        let mut edges = Vec::with_capacity(edge_count + burst_leaves);
        let all_ets = [e_def, e_tgt, e_both, e_asym, e_heavy];
        for _ in 0..edge_count {
            let u = rng.range_u32(core_n);
            let mut v = rng.range_u32(core_n);
            if u == v {
                v = wrap_node(v as usize + 1, core_n);
            }
            let et = all_ets[rng.range(all_ets.len())];
            // Keep most trials unweighted to hit the fast specialized hot path; mix explicit weights on some.
            let weight = if trial % 5 == 4 && rng.range(3) == 0 { Some(0.3 + rng.range_f32(12) * 0.25) } else { None };
            edges.push((u, v, et, weight));
        }
        if has_burst {
            // Attach 72 dead-end HEAVY_BOTH and TGT leaves to core node 0 (unpenalized) so node 0
            // has degree >= 72 and triggers `arcs.len() >= 64` sorted-CSR code-range iteration!
            labels[0] = l_person;
            for leaf in core_n..node_count {
                let et = if leaf % 2 == 0 { e_heavy } else { e_tgt };
                edges.push((0, NodeId::try_from(leaf).unwrap(), et, None));
            }
        }

        let graph = build_csr(&schema, node_count, labels, &edges, None);
        assert!(graph.is_sorted_csr());

        let mut mass_limits = BTreeMap::new();
        if trial % 2 == 0 {
            mass_limits.insert(e_tgt, 5);
            mass_limits.insert(e_asym, 4);
        } else {
            mass_limits.insert(e_both, 6);
            mass_limits.insert(e_heavy, 8);
        }

        let allowed_types = match trial % 4 {
            1 => (1u64 << e_def) | (1u64 << e_tgt) | (1u64 << e_both),
            2 => (1u64 << e_tgt) | (1u64 << e_asym) | (1u64 << e_heavy),
            _ => schema.all_edge_types_mask(),
        };
        let dir = dirs[trial % dirs.len()];
        let profile = Profile {
            name: "ep_oracle".into(),
            allowed_types,
            direction: dir,
            hub_threshold: if has_burst {
                200
            } else if rng.range(2) == 0 {
                6
            } else {
                50
            },
            max_hops: 4,
            default_cost_cap: 10.0,
            exempt_endpoints: trial % 2 == 0,
            mass_limits,
        };
        let rules = HopRules::from_profile(&profile);
        let view = graph.view_for(&profile).with_rules(&rules);

        let src = if has_burst && trial % 6 == 0 { 0 } else { rng.range_u32(core_n) };
        let mut dst = rng.range_u32(core_n);
        if dst == src {
            dst = wrap_node(dst as usize + 1, core_n);
        }
        let max_hops = 3 + rng.range_u8(2); // 3..=4
        let cost_cap = 4.5 + rng.range_f64(7);

        let truth = brute_force_simple_paths(view, src, dst, max_hops, cost_cap);

        // 1. Pair search with Potential (both sparse and dense modes) matches brute-force DFS.
        let pot = Potential::build(view, &[dst], cost_cap * 0.6, 4096, 50_000);
        for force_dense in [false, true] {
            let mut sc = Searcher::new(node_count);
            if force_dense {
                sc.set_sparse_max_cap(0);
            }
            sc.run_to_with_cancel(
                view,
                src,
                dst,
                cost_cap,
                max_hops,
                Mask::default(),
                pot.as_ref(),
                CancelToken::none(),
            );
            let got = sc.path(view, dst);
            match (truth.first(), got) {
                (None, None) => {}
                (Some((exp_cost, _, _)), Some(path)) => {
                    assert!(
                        (path.cost - exp_cost).abs() < 1e-6,
                        "trial {trial} dense={force_dense} dir={dir:?} src={src} dst={dst}: pair {} != oracle {exp_cost}",
                        path.cost
                    );
                    assert!(path.len() <= max_hops as usize);
                }
                (exp, got) => {
                    panic!(
                        "trial {trial} dense={force_dense} dir={dir:?} src={src} dst={dst}: pair exp={exp:?}, got={got:?}"
                    );
                }
            }
        }

        // 2. Yen k=4 matches brute-force top-k costs.
        let mut sc = Searcher::new(node_count);
        let (ranked, _) = yen::run(&mut sc, view, &NoopPathFilter, src, dst, 4, cost_cap, max_hops, 120);
        let exp_k = truth.len().min(4);
        assert_eq!(
            ranked.len(),
            exp_k,
            "trial {trial} dir={dir:?} src={src} dst={dst}: yen count {} != oracle {exp_k}",
            ranked.len()
        );
        for (idx, item) in ranked.iter().enumerate() {
            assert!(
                (item.path.cost - truth[idx].0).abs() < 1e-6,
                "trial {trial} dir={dir:?} rank {idx}: yen {} != oracle {}",
                item.path.cost,
                truth[idx].0
            );
        }

        // 3. Cross search (`run_towards_with_cancel` with `Terminals::Set` + multi-target `Potential`).
        let mut target_set: HashSet<NodeId> = HashSet::new();
        target_set.insert(dst);
        for offset in 1..=3 {
            let cand = wrap_node(dst as usize + offset, core_n);
            if cand != src {
                target_set.insert(cand);
            }
        }
        let target_vec: Vec<NodeId> = target_set.iter().copied().collect();
        let multi_pot = Potential::build(view, &target_vec, cost_cap * 0.6, 4096, 50_000);
        for force_dense in [false, true] {
            let mut sc_cross = Searcher::new(node_count);
            if force_dense {
                sc_cross.set_sparse_max_cap(0);
            }
            sc_cross.run_towards_with_cancel(
                view,
                src,
                cost_cap,
                max_hops,
                Terminals::Set(&target_set),
                multi_pot.as_ref(),
                CancelToken::none(),
            );
            for &target in &target_vec {
                let t_truth = brute_force_simple_paths(view, src, target, max_hops, cost_cap);
                let got_p = sc_cross.path(view, target);
                match (t_truth.first(), got_p) {
                    (None, None) => {}
                    (Some((exp_cost, _, _)), Some(path)) => {
                        assert!(
                            (path.cost - exp_cost).abs() < 1e-6,
                            "trial {trial} dense={force_dense} dir={dir:?} cross {src}->{target}: {} != oracle {exp_cost}",
                            path.cost
                        );
                    }
                    (exp, got) => {
                        panic!(
                            "trial {trial} dense={force_dense} dir={dir:?} cross {src}->{target}: exp={exp:?}, got={got:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn randomized_profile_accelerator_oracle() {
    let mut rng = Rng(0xACC3_1E8A_7026);
    let dirs =
        [Direction::Undirected, Direction::Outgoing, Direction::Incoming, Direction::Schema, Direction::SchemaReverse];
    let ep_modes = [EndpointPenalty::LabelDefault, EndpointPenalty::Target, EndpointPenalty::Both];

    for trial in 0..50 {
        let mut schema = Schema::new(if rng.range(3) == 0 { 0.0 } else { 0.35 });
        let l0 = schema.add_label("Person", false).unwrap();
        let l1 = schema.add_label("Org", true).unwrap();
        let l2 = schema.add_label("Asset", false).unwrap();

        let e0 = schema.add_edge_type("UNDIR", 0.35, false).unwrap();
        let e1 = if trial % 4 == 0 {
            schema.add_edge_type_with_reverse("ASYM", 0.75, true, Some(1.85)).unwrap()
        } else {
            schema.add_edge_type("SYM_DIR", 0.85, true).unwrap()
        };
        let e2 = schema.add_edge_type("LINK", 1.1, true).unwrap();
        let e3 = schema.add_edge_type("MASS", 0.65, true).unwrap();

        schema.set_edge_type_endpoint_penalty(e1, ep_modes[trial % 3]).unwrap();
        schema.set_edge_type_endpoint_penalty(e3, ep_modes[(trial + 1) % 3]).unwrap();

        let node_count = 8 + rng.range(8); // 8..15 nodes
        let label_choices = [l0, l1, l2];
        let labels: Vec<u8> = (0..node_count).map(|_| label_choices[rng.range(3)]).collect();
        let edge_count = 18 + rng.range(24);
        let mut edges = Vec::with_capacity(edge_count);
        for _ in 0..edge_count {
            let u = rng.range_u32(node_count);
            let mut v = rng.range_u32(node_count);
            if u == v {
                v = wrap_node(v as usize + 1, node_count);
            }
            let et = [e0, e1, e2, e3][rng.range(4)];
            let weight = if rng.range(5) == 0 { Some(0.2 + rng.range_f32(16) * 0.15) } else { None };
            edges.push((u, v, et, weight));
        }
        let graph = build_csr(&schema, node_count, labels, &edges, None);

        let mut mass_limits = BTreeMap::new();
        if rng.range(3) != 0 {
            mass_limits.insert(e3, 3 + rng.range_u32(3));
        }
        if rng.range(4) == 0 {
            mass_limits.insert(e2, 4);
        }

        let dir = dirs[trial % dirs.len()];
        let allowed_types = match trial % 5 {
            1 => (1u64 << e0) | (1u64 << e3),
            2 => (1u64 << e0) | (1u64 << e1) | (1u64 << e2),
            _ => schema.all_edge_types_mask(),
        };
        let profile = Profile {
            name: format!("accel_trial_{trial}"),
            allowed_types,
            direction: dir,
            hub_threshold: if rng.range(2) == 0 { 6 } else { 40 },
            max_hops: 5,
            default_cost_cap: 12.0,
            exempt_endpoints: rng.range(2) == 0,
            mass_limits,
        };
        let rules = HopRules::from_profile(&profile);
        let view = graph.view_for(&profile).with_rules(&rules);
        let accel = if trial % 2 == 0 {
            ProfileAccelerator::build(&graph, &profile)
        } else {
            ProfileAccelerator::build_with_threads(&graph, &profile, 3)
        };
        let mut scratch = AccelScratch::new();
        let mut sc = Searcher::new(node_count);

        // 1. Pair oracle across multiple (src, dst, max_hops, cost_cap) queries per graph.
        for query_idx in 0..4 {
            let src = rng.range_u32(node_count);
            let dst = rng.range_u32(node_count);
            let max_hops = 1 + rng.range_u8(5); // 1..=5
            let cost_cap = 2.0 + rng.range_f64(10);

            let truth = if src == dst {
                vec![(0.0, vec![src], Vec::new())]
            } else {
                brute_force_simple_paths(view, src, dst, max_hops, cost_cap)
            };

            let (got, stats) =
                accel.pair_with_cancel(&graph, &mut scratch, src, dst, cost_cap, max_hops, CancelToken::none());
            assert!(!stats.cancelled);
            match (truth.first(), got) {
                (None, None) => {}
                (Some((exp_cost, _, _)), Some(path)) => {
                    assert!(
                        (path.cost - exp_cost).abs() < 1e-6,
                        "trial {trial} q={query_idx} dir={dir:?} exempt={} src={src} dst={dst} hops={max_hops} cap={cost_cap}: accel {} != oracle {exp_cost} (path={:?})",
                        profile.exempt_endpoints,
                        path.cost,
                        path.nodes
                    );
                    assert!(path.len() <= max_hops as usize);
                    assert_eq!(path.nodes.first().copied(), Some(src));
                    assert_eq!(path.nodes.last().copied(), Some(dst));
                }
                (exp, got) => {
                    panic!(
                        "trial {trial} q={query_idx} dir={dir:?} exempt={} src={src} dst={dst} hops={max_hops} cap={cost_cap}: exp={exp:?}, got={got:?}",
                        profile.exempt_endpoints
                    );
                }
            }
        }

        // 2. Cross oracle comparing `ProfileAccelerator::cross_with_cancel` against `Searcher` + brute-force DFS.
        let left_len = 2 + rng.range(4);
        let right_len = 2 + rng.range(4);
        let mut left = Vec::with_capacity(left_len);
        let mut right = Vec::with_capacity(right_len);
        for _ in 0..left_len {
            left.push(rng.range_u32(node_count));
        }
        for _ in 0..right_len {
            right.push(rng.range_u32(node_count));
        }
        let cross_hops = 1 + rng.range_u8(4); // 1..=4
        let cross_cap = 3.0 + rng.range_f64(8);

        let (hits, cancelled) =
            accel.cross_with_cancel(&graph, &left, &right, cross_cap, cross_hops, 2, CancelToken::none());
        assert!(!cancelled);

        let unique_left: BTreeSet<NodeId> = left.iter().copied().collect();
        let unique_right: BTreeSet<NodeId> = right.iter().copied().collect();
        let right_hash: HashSet<NodeId> = unique_right.iter().copied().collect();

        let mut exp_map: BTreeMap<(NodeId, NodeId), f64> = BTreeMap::new();
        for &u in &unique_left {
            sc.run_towards_with_cancel(
                view,
                u,
                cross_cap,
                cross_hops,
                Terminals::Set(&right_hash),
                None,
                CancelToken::none(),
            );
            for &v in &unique_right {
                if u == v {
                    continue;
                }
                let bf = brute_force_simple_paths(view, u, v, cross_hops, cross_cap);
                let sc_p = sc.path(view, v);
                assert_eq!(!bf.is_empty(), sc_p.is_some());
                if let Some((exp_c, _, _)) = bf.first() {
                    exp_map.insert((u, v), *exp_c);
                }
            }
        }

        assert_eq!(
            hits.len(),
            exp_map.len(),
            "trial {trial} dir={dir:?} exempt={}: cross count {} != oracle {}",
            profile.exempt_endpoints,
            hits.len(),
            exp_map.len()
        );
        for (u, v, path) in &hits {
            let exp_c = exp_map[&(*u, *v)];
            assert!(
                (path.cost - exp_c).abs() < 1e-6,
                "trial {trial} dir={dir:?} cross {u}->{v}: accel {} != oracle {exp_c}",
                path.cost
            );
            assert!(path.len() <= cross_hops as usize);
        }
    }
}
