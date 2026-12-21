//! Local graph analytics for fraud, AML, security, and entity-resolution workloads on CSR snapshots.
//!
//! All algorithms run directly over zero-copy mmap [`View`]s without touching `O(N)` memory for
//! local queries and respect [`CancelToken`], `Direction`, `HopRules`, and custom [`HopFilter`]s:
//!
//! - [`reach`]: single-source hop- and cost-bounded shortest-path tree (`Terminals::Any`).
//! - [`meet`]: multi-source bridge / meeting-point discovery across 2+ seed entities.
//! - [`cycles`] / [`cycles_temporal`]: bounded simple cycle (round-trip / wash-trading) detection
//!   through a seed node, with optional chronological [`TemporalBounds`] along every hop.
//! - [`ppr`]: Anderson–Chung–Lang Local Push Personalized `PageRank` in sub-millisecond sparse space.

use std::collections::VecDeque;

use crate::graph::{CancelToken, HopFilter, NodeId, View, arc_code};
use crate::hash::{FastMap, FastSet};
use crate::search::{Hop, Path, SearchStats, Searcher, Terminals};
use crate::temporal::TemporalBounds;

/// One reachable node returned by [`reach`].
#[derive(Debug, Clone, Copy)]
pub struct ReachEntry {
    pub node: NodeId,
    pub cost: f64,
    pub hops: u8,
}

/// Output of [`reach`].
#[derive(Debug, Clone, Default)]
pub struct ReachResult {
    pub entries: Vec<ReachEntry>,
    pub total_reached: usize,
    pub truncated: bool,
    pub stats: SearchStats,
}

/// Find all nodes reachable from `source` within `max_hops` and `cost_cap`, ordered by cost.
pub fn reach<F: HopFilter>(
    sc: &mut Searcher,
    gv: View<'_, F>,
    source: NodeId,
    max_hops: u8,
    cost_cap: f64,
    limit: usize,
    cancel: CancelToken<'_>,
) -> ReachResult {
    if (source as usize) >= gv.node_count() || max_hops == 0 || !cost_cap.is_finite() || cost_cap <= 0.0 {
        return ReachResult::default();
    }
    let stats = sc.run_towards_with_cancel(gv, source, cost_cap, max_hops, Terminals::any(), None, cancel);
    if stats.cancelled || stats.spilled_blocked {
        return ReachResult { stats, ..ReachResult::default() };
    }
    let mut entries: Vec<ReachEntry> = sc
        .settled_entries()
        .into_iter()
        .filter(|&(n, _, h)| {
            n != source && h > 0 && (!gv.has_label_filter() || gv.is_label_allowed(gv.graph().label(n)))
        })
        .map(|(node, cost, hops)| ReachEntry { node, cost, hops })
        .collect();
    entries
        .sort_by(|a, b| a.cost.total_cmp(&b.cost).then_with(|| a.hops.cmp(&b.hops)).then_with(|| a.node.cmp(&b.node)));
    let total_reached = entries.len();
    let truncated = limit > 0 && entries.len() > limit;
    if limit > 0 {
        entries.truncate(limit);
    }
    ReachResult { entries, total_reached, truncated, stats }
}

/// One meeting-point / bridge node connecting multiple seed entities.
#[derive(Debug, Clone)]
pub struct MeetNode {
    pub node: NodeId,
    pub seeds_reached: usize,
    pub total_cost: f64,
    pub max_cost: f64,
    pub max_hops: u8,
    /// `(seed_node, cost, hops)` for each seed that reached this bridge.
    pub legs: Vec<(NodeId, f64, u8)>,
}

/// Output of [`meet`].
#[derive(Debug, Clone, Default)]
pub struct MeetResult {
    pub bridges: Vec<MeetNode>,
    pub total_candidates: usize,
    pub stats: SearchStats,
}

/// Find bridge / meeting-point nodes reachable from at least `min_seeds` distinct `seeds`
/// within `max_hops` and `cost_cap` per seed.
#[expect(
    clippy::too_many_arguments,
    reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
)]
pub fn meet<F: HopFilter>(
    sc: &mut Searcher,
    gv: View<'_, F>,
    seeds: &[NodeId],
    max_hops: u8,
    cost_cap: f64,
    min_seeds: usize,
    limit: usize,
    cancel: CancelToken<'_>,
) -> MeetResult {
    let mut unique_seeds: Vec<NodeId> = Vec::with_capacity(seeds.len());
    let mut seed_set: FastSet<NodeId> = FastSet::default();
    for &s in seeds {
        if (s as usize) < gv.node_count() && seed_set.insert(s) {
            unique_seeds.push(s);
        }
    }
    if unique_seeds.len() < 2 || max_hops == 0 || !cost_cap.is_finite() || cost_cap <= 0.0 {
        return MeetResult::default();
    }
    let req_seeds = min_seeds.clamp(2, unique_seeds.len());
    let mut acc: FastMap<NodeId, Vec<(NodeId, f64, u8)>> = FastMap::default();
    let mut total_stats = SearchStats::default();

    for &seed in &unique_seeds {
        if cancel.is_cancelled() {
            total_stats.cancelled = true;
            return MeetResult { stats: total_stats, ..MeetResult::default() };
        }
        let st = sc.run_towards_with_cancel(gv, seed, cost_cap, max_hops, Terminals::any(), None, cancel);
        total_stats.settled += st.settled;
        total_stats.relaxed += st.relaxed;
        total_stats.rounds = total_stats.rounds.max(st.rounds);
        if st.cancelled || st.spilled_blocked {
            total_stats.cancelled |= st.cancelled;
            total_stats.spilled_blocked |= st.spilled_blocked;
            return MeetResult { stats: total_stats, ..MeetResult::default() };
        }
        for (node, cost, hops) in sc.settled_entries() {
            if hops == 0
                || seed_set.contains(&node)
                || (gv.has_label_filter() && !gv.is_label_allowed(gv.graph().label(node)))
            {
                continue;
            }
            acc.entry(node).or_default().push((seed, cost, hops));
        }
    }

    let mut bridges: Vec<MeetNode> = acc
        .into_iter()
        .filter(|(_, legs)| legs.len() >= req_seeds)
        .map(|(node, legs)| {
            let total_cost: f64 = legs.iter().map(|l| l.1).sum();
            let max_cost: f64 = legs.iter().map(|l| l.1).fold(0.0, f64::max);
            let max_hops: u8 = legs.iter().map(|l| l.2).max().unwrap_or(0);
            MeetNode { node, seeds_reached: legs.len(), total_cost, max_cost, max_hops, legs }
        })
        .collect();

    bridges.sort_by(|a, b| {
        b.seeds_reached
            .cmp(&a.seeds_reached)
            .then_with(|| a.total_cost.total_cmp(&b.total_cost))
            .then_with(|| a.max_cost.total_cmp(&b.max_cost))
            .then_with(|| a.node.cmp(&b.node))
    });
    let total_candidates = bridges.len();
    if limit > 0 {
        bridges.truncate(limit);
    }
    MeetResult { bridges, total_candidates, stats: total_stats }
}

/// Output of [`cycles`].
#[derive(Debug, Clone, Default)]
pub struct CyclesResult {
    pub cycles: Vec<Path>,
    pub truncated: bool,
    pub cancelled: bool,
    pub relaxed: u64,
}

const DEFAULT_CYCLE_BUDGET: u64 = 2_000_000;
const CYCLE_EPS: f64 = 1e-9;

struct CycleCtx<'a, F: HopFilter> {
    gv: View<'a, F>,
    seed: NodeId,
    min_hops: u8,
    max_hops: u8,
    cost_cap: f64,
    min_w: f64,
    rev_depth: u8,
    rev_truncated: bool,
    rev_dist: &'a FastMap<NodeId, u8>,
    reversible: bool,
    temporal: Option<TemporalBounds>,
    max_budget: u64,
    max_recorded: usize,
    cancel: CancelToken<'a>,
}

fn record_cycle(
    reversible: bool,
    max_recorded: usize,
    cur_nodes: &[NodeId],
    cur_hops: &[Hop],
    cost: f64,
    seen_keys: &mut FastMap<Vec<(NodeId, u8)>, usize>,
    out: &mut CyclesResult,
) {
    let mut key: Vec<(NodeId, u8)> = cur_hops.iter().map(|h| (h.to, arc_code(h.edge_type, h.forward))).collect();
    if reversible {
        let mut rev_key: Vec<(NodeId, u8)> =
            cur_hops.iter().rev().map(|h| (h.from, arc_code(h.edge_type, !h.forward))).collect();
        if rev_key < key {
            std::mem::swap(&mut key, &mut rev_key);
        }
    }
    match seen_keys.entry(key) {
        std::collections::hash_map::Entry::Vacant(e) => {
            e.insert(out.cycles.len());
            out.cycles.push(Path { nodes: cur_nodes.to_vec(), hops: cur_hops.to_vec(), cost });
            if out.cycles.len() >= max_recorded {
                out.truncated = true;
            }
        }
        std::collections::hash_map::Entry::Occupied(e) => {
            let idx = *e.get();
            if cost < out.cycles[idx].cost {
                out.cycles[idx] = Path { nodes: cur_nodes.to_vec(), hops: cur_hops.to_vec(), cost };
            }
        }
    }
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
#[expect(
    clippy::too_many_arguments,
    reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
)]
fn cycle_dfs<F: HopFilter>(
    ctx: &CycleCtx<'_, F>,
    u: NodeId,
    depth: u8,
    cost: f64,
    prev_ts: Option<i64>,
    visited: &mut FastSet<NodeId>,
    cur_nodes: &mut Vec<NodeId>,
    cur_hops: &mut Vec<Hop>,
    seen_keys: &mut FastMap<Vec<(NodeId, u8)>, usize>,
    out: &mut CyclesResult,
) {
    if out.cancelled || out.truncated {
        return;
    }
    let rem_hops = ctx.max_hops - depth;
    if rem_hops == 0 {
        return;
    }
    if !ctx.rev_truncated && rem_hops <= ctx.rev_depth && ctx.rev_dist.get(&u).is_none_or(|&d| d > rem_hops) {
        return;
    }
    if u != ctx.seed && ctx.gv.is_hub(u) {
        return;
    }
    let u_is_source = u == ctx.seed && depth == 0;
    let has_cancel = ctx.cancel.is_enabled();

    ctx.gv.graph().for_each_arc(u, |v, code, arc| {
        out.relaxed += 1;
        if has_cancel && out.relaxed.trailing_zeros() >= 10 && ctx.cancel.is_cancelled() {
            out.cancelled = true;
            out.truncated = true;
            return false;
        }
        if out.relaxed >= ctx.max_budget {
            out.truncated = true;
            return false;
        }
        if v == u {
            return true;
        }
        let next_depth = depth + 1;
        let closing = v == ctx.seed;
        let et = code & crate::graph::TYPE_MASK;
        let fwd = (code & crate::graph::FORWARD) != 0;
        if closing {
            if next_depth < ctx.min_hops {
                return true;
            }
            if next_depth == 2 {
                // Reject immediate backtrack along the CSR mirror arc of the same physical edge
                // (`fwd=true` then `fwd=false`, or vice versa). True directed round-trips
                // (`A->B` and `B->A`) have `prev.forward == fwd` and are preserved.
                let prev = &cur_hops[0];
                if prev.edge_type == et && prev.forward != fwd {
                    return true;
                }
            }
        } else {
            if next_depth >= ctx.max_hops || visited.contains(&v) {
                return true;
            }
            let rem_after = ctx.max_hops - next_depth;
            if !ctx.rev_truncated && rem_after <= ctx.rev_depth && ctx.rev_dist.get(&v).is_none_or(|&d| d > rem_after) {
                return true;
            }
        }

        let cur_ts = if let Some(tb) = ctx.temporal {
            let ts = ctx.gv.graph().arc_timestamp(arc);
            if !tb.allows_transition(prev_ts, ts) {
                return true;
            }
            ts
        } else {
            None
        };

        let w = ctx.gv.arc_weight_decoded(u, v, code, arc);
        let nc = cost + w;
        if nc > ctx.cost_cap + CYCLE_EPS {
            return true;
        }
        if !closing && nc + ctx.min_w > ctx.cost_cap + CYCLE_EPS {
            return true;
        }
        if !ctx.gv.hop_allowed_decoded(u, v, code, arc, u_is_source, closing) {
            return true;
        }

        let hop = Hop { from: u, to: v, edge_type: et, forward: fwd };
        cur_nodes.push(v);
        cur_hops.push(hop);

        if closing {
            record_cycle(ctx.reversible, ctx.max_recorded, cur_nodes, cur_hops, nc, seen_keys, out);
        } else {
            visited.insert(v);
            cycle_dfs(ctx, v, next_depth, nc, cur_ts, visited, cur_nodes, cur_hops, seen_keys, out);
            visited.remove(&v);
        }

        cur_hops.pop();
        cur_nodes.pop();
        !(out.cancelled || out.truncated)
    });
    if out.cancelled || out.truncated {
        return;
    }
    if let Some(delta) = ctx.gv.delta() {
        for darc in delta.delta_arcs(u) {
            out.relaxed += 1;
            if has_cancel && out.relaxed.trailing_zeros() >= 10 && ctx.cancel.is_cancelled() {
                out.cancelled = true;
                out.truncated = true;
                return;
            }
            if out.relaxed >= ctx.max_budget {
                out.truncated = true;
                return;
            }
            let v = darc.target;
            if v == u || (v as usize) >= ctx.gv.node_count() {
                continue;
            }
            let next_depth = depth + 1;
            let closing = v == ctx.seed;
            if closing {
                if next_depth < ctx.min_hops {
                    continue;
                }
                if next_depth == 2 {
                    let prev = &cur_hops[0];
                    if prev.edge_type == darc.edge_type() && prev.forward != darc.is_forward() {
                        continue;
                    }
                }
            } else {
                if next_depth >= ctx.max_hops || visited.contains(&v) {
                    continue;
                }
                let rem_after = ctx.max_hops - next_depth;
                if !ctx.rev_truncated
                    && rem_after <= ctx.rev_depth
                    && ctx.rev_dist.get(&v).is_none_or(|&d| d > rem_after)
                {
                    continue;
                }
            }
            let cur_ts = if let Some(tb) = ctx.temporal {
                let ts = darc.timestamp;
                if !tb.allows_transition(prev_ts, ts) {
                    continue;
                }
                ts
            } else {
                None
            };
            let w = ctx.gv.delta_arc_weight(u, darc);
            let nc = cost + w;
            if nc > ctx.cost_cap + CYCLE_EPS {
                continue;
            }
            if !closing && nc + ctx.min_w > ctx.cost_cap + CYCLE_EPS {
                continue;
            }
            if !ctx.gv.delta_hop_allowed(u, darc, u_is_source, closing) {
                continue;
            }
            let hop = Hop { from: u, to: v, edge_type: darc.edge_type(), forward: darc.is_forward() };
            cur_nodes.push(v);
            cur_hops.push(hop);
            if closing {
                record_cycle(ctx.reversible, ctx.max_recorded, cur_nodes, cur_hops, nc, seen_keys, out);
            } else {
                visited.insert(v);
                cycle_dfs(ctx, v, next_depth, nc, cur_ts, visited, cur_nodes, cur_hops, seen_keys, out);
                visited.remove(&v);
            }
            cur_hops.pop();
            cur_nodes.pop();
            if out.cancelled || out.truncated {
                return;
            }
        }
    }
}

/// Detect simple cycles (round-trips) starting and ending at `seed` with length in
/// `min_hops..=max_hops` (`min_hops >= 2`) and total weight `<= cost_cap`.
///
/// Uses reverse-BFS distance pruning from `seed` (up to `floor(max_hops / 2)` hops) so branches
/// that cannot return to `seed` within the remaining hop budget are pruned immediately.
#[expect(
    clippy::too_many_arguments,
    reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
)]
pub fn cycles<F: HopFilter>(
    gv: View<'_, F>,
    seed: NodeId,
    min_hops: u8,
    max_hops: u8,
    cost_cap: f64,
    limit: usize,
    budget: u64,
    cancel: CancelToken<'_>,
) -> CyclesResult {
    cycles_temporal(gv, seed, min_hops, max_hops, cost_cap, limit, budget, None, cancel)
}

/// Detect simple cycles (round-trips / wash-trading rings) starting and ending at `seed` with
/// length in `min_hops..=max_hops` (`min_hops >= 2`), total weight `<= cost_cap`, and optional
/// chronological [`TemporalBounds`] enforced across every consecutive pair of hops `(e_prev, e_cur)`
/// (including the closing hop back to `seed`).
///
/// When `temporal` is active (`Some(tb)` with `tb.is_active()`), edges without timestamps are
/// skipped, `[min_ts, max_ts]` is enforced on every hop (and used during reverse-BFS pruning),
/// and `monotonic`, `min_gap`, and `max_gap` are enforced on every transition `e_prev -> e_cur`.
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
#[expect(
    clippy::too_many_arguments,
    reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
)]
pub fn cycles_temporal<F: HopFilter>(
    gv: View<'_, F>,
    seed: NodeId,
    min_hops: u8,
    max_hops: u8,
    cost_cap: f64,
    limit: usize,
    budget: u64,
    temporal: Option<&TemporalBounds>,
    cancel: CancelToken<'_>,
) -> CyclesResult {
    let mut out = CyclesResult::default();
    if (seed as usize) >= gv.node_count()
        || min_hops < 2
        || min_hops > max_hops
        || !cost_cap.is_finite()
        || cost_cap <= 0.0
        || limit == 0
    {
        return out;
    }

    let active_temporal = temporal.copied().filter(TemporalBounds::is_active);
    if active_temporal.is_some_and(|tb| tb.validate().is_err()) {
        return out;
    }
    if cancel.is_cancelled() {
        out.cancelled = true;
        out.truncated = true;
        return out;
    }
    let is_chronological =
        active_temporal.is_some_and(|tb| tb.monotonic || tb.min_gap.is_some() || tb.max_gap.is_some());

    let max_budget = if budget == 0 { DEFAULT_CYCLE_BUDGET } else { budget };
    let rev_depth = max_hops / 2;

    let mut rev_dist: FastMap<NodeId, u8> = FastMap::default();
    rev_dist.insert(seed, 0);
    let mut queue = VecDeque::new();
    queue.push_back((seed, 0u8));
    let mut rev_truncated = false;
    let rev_budget = max_budget / 2;
    let mut relaxed = 0u64;
    let has_cancel = cancel.is_enabled();

    'bfs: while let Some((v, d)) = queue.pop_front() {
        if d >= rev_depth {
            continue;
        }
        gv.graph().for_each_arc(v, |u, code, arc| {
            relaxed += 1;
            if has_cancel && relaxed.trailing_zeros() >= 10 && cancel.is_cancelled() {
                out.cancelled = true;
                out.truncated = true;
                return false;
            }
            if relaxed >= rev_budget {
                rev_truncated = true;
                return false;
            }
            if u == v || rev_dist.contains_key(&u) {
                return true;
            }
            if u != seed && gv.is_hub(u) {
                return true;
            }
            if let Some(tb) = active_temporal
                && !tb.allows_edge(gv.graph().arc_timestamp(arc))
            {
                return true;
            }
            if !gv.hop_allowed_reverse_decoded(v, u, code, arc, u == seed, v == seed) {
                return true;
            }
            rev_dist.insert(u, d + 1);
            queue.push_back((u, d + 1));
            true
        });
        if out.cancelled {
            out.relaxed = relaxed;
            return out;
        }
        if rev_truncated {
            break 'bfs;
        }
        if let Some(delta) = gv.delta() {
            for darc in delta.delta_arcs(v) {
                relaxed += 1;
                if has_cancel && relaxed.trailing_zeros() >= 10 && cancel.is_cancelled() {
                    out.cancelled = true;
                    out.truncated = true;
                    out.relaxed = relaxed;
                    return out;
                }
                if relaxed >= rev_budget {
                    rev_truncated = true;
                    break 'bfs;
                }
                let u = darc.target;
                if u == v || (u as usize) >= gv.node_count() || rev_dist.contains_key(&u) {
                    continue;
                }
                if u != seed && gv.is_hub(u) {
                    continue;
                }
                if let Some(tb) = active_temporal
                    && !tb.allows_edge(darc.timestamp)
                {
                    continue;
                }
                if !gv.delta_hop_allowed_reverse(v, darc, u == seed, v == seed) {
                    continue;
                }
                rev_dist.insert(u, d + 1);
                queue.push_back((u, d + 1));
            }
        }
    }

    let ctx = CycleCtx {
        gv,
        seed,
        min_hops,
        max_hops,
        cost_cap,
        min_w: gv.min_edge_weight(),
        rev_depth,
        rev_truncated,
        rev_dist: &rev_dist,
        reversible: gv.is_reversible() && !is_chronological,
        temporal: active_temporal,
        max_budget,
        max_recorded: (limit.saturating_mul(16)).clamp(256, 20_000),
        cancel,
    };
    let mut visited: FastSet<NodeId> = FastSet::default();
    visited.insert(seed);
    let mut cur_nodes: Vec<NodeId> = vec![seed];
    let mut cur_hops: Vec<Hop> = Vec::with_capacity(max_hops as usize);
    let mut seen_keys: FastMap<Vec<(NodeId, u8)>, usize> = FastMap::default();

    out.relaxed = relaxed;
    cycle_dfs(&ctx, seed, 0, 0.0, None, &mut visited, &mut cur_nodes, &mut cur_hops, &mut seen_keys, &mut out);

    out.cycles.sort_by(|a, b| {
        a.cost.total_cmp(&b.cost).then_with(|| a.hops.len().cmp(&b.hops.len())).then_with(|| a.nodes.cmp(&b.nodes))
    });
    if out.cycles.len() > limit {
        out.cycles.truncate(limit);
        out.truncated = true;
    }
    out
}

/// Output of [`ppr`] (Local Push Personalized `PageRank`).
#[derive(Debug, Clone, Default)]
pub struct PprResult {
    /// Top-ranked `(node, score)` pairs sorted descending by score.
    pub scores: Vec<(NodeId, f64)>,
    pub pushes: u64,
    pub residual_sum: f64,
    pub cancelled: bool,
}

/// Compute Local Push Personalized `PageRank` (Anderson–Chung–Lang) around `seeds`.
///
/// Touches only the local neighborhood (`O(1 / (alpha * eps))` pushes independent of total graph
/// size), delivering sub-millisecond entity-proximity scoring even on 100M+ node snapshots.
///
/// - `alpha`: teleportation / restart probability in `(0.0, 1.0)` (typical: `0.15`).
/// - `eps`: residual tolerance per degree (`r(u) / deg(u) >= eps`, typical: `1e-4`).
/// - `max_pushes`: safety cap on total push operations (`0` defaults to `200_000`).
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
pub fn ppr<F: HopFilter>(
    gv: View<'_, F>,
    seeds: &[NodeId],
    alpha: f64,
    eps: f64,
    max_pushes: usize,
    limit: usize,
    cancel: CancelToken<'_>,
) -> PprResult {
    let mut out = PprResult::default();
    if seeds.is_empty() || !(alpha > 0.0 && alpha < 1.0) || !(eps > 0.0 && eps.is_finite()) {
        return out;
    }
    let valid_seeds: Vec<NodeId> = seeds.iter().copied().filter(|&s| (s as usize) < gv.node_count()).collect();
    if valid_seeds.is_empty() {
        return out;
    }

    let push_cap = if max_pushes == 0 { 200_000 } else { max_pushes };
    let mut estimate: FastMap<NodeId, f64> = FastMap::default();
    let mut residual: FastMap<NodeId, f64> = FastMap::default();
    let mut queue: VecDeque<NodeId> = VecDeque::new();
    let mut in_queue: FastSet<NodeId> = FastSet::default();

    #[expect(clippy::cast_precision_loss, reason = "PageRank push divides probability mass by seed count in f64")]
    let init_mass = 1.0 / (valid_seeds.len() as f64);
    for &s in &valid_seeds {
        *residual.entry(s).or_insert(0.0) += init_mass;
        if in_queue.insert(s) {
            queue.push_back(s);
        }
    }

    let seed_set: FastSet<NodeId> = valid_seeds.iter().copied().collect();
    let mut deg_cache: FastMap<NodeId, usize> = FastMap::default();
    let mut neighbors: Vec<NodeId> = Vec::new();
    let has_cancel = cancel.is_enabled();
    let mut pops: u64 = 0;
    let mut pruned_mass: f64 = 0.0;

    while let Some(u) = queue.pop_front() {
        in_queue.remove(&u);
        if has_cancel && pops.trailing_zeros() >= 8 && cancel.is_cancelled() {
            out.cancelled = true;
            return out;
        }
        pops += 1;
        if out.pushes >= push_cap as u64 {
            break;
        }
        let r_u = residual.get(&u).copied().unwrap_or(0.0);
        if r_u <= 0.0 {
            continue;
        }
        #[expect(clippy::cast_precision_loss, reason = "PageRank push threshold compares residual/degree in f64")]
        let below_eps = deg_cache.get(&u).is_some_and(|&cached_deg| r_u / (cached_deg.max(1) as f64) < eps);
        if below_eps {
            continue;
        }

        let allow_expand = seed_set.contains(&u) || !gv.is_hub(u);
        neighbors.clear();
        if allow_expand {
            let u_is_source = seed_set.contains(&u);
            gv.graph().for_each_arc_matching_codes(
                u,
                |code| gv.code_allowed(code),
                |v, code, arc| {
                    if v != u && gv.hop_allowed_decoded(u, v, code, arc, u_is_source, false) {
                        neighbors.push(v);
                    }
                    true
                },
            );
            if let Some(delta) = gv.delta() {
                for darc in delta.delta_arcs(u) {
                    let v = darc.target;
                    if v != u && (v as usize) < gv.node_count() && gv.delta_hop_allowed(u, darc, u_is_source, false) {
                        neighbors.push(v);
                    }
                }
            }
        }
        let deg = neighbors.len();
        deg_cache.insert(u, deg);
        if deg == 0 {
            if r_u < eps {
                continue;
            }
            *estimate.entry(u).or_insert(0.0) += alpha * r_u;
            residual.insert(u, 0.0);
            if allow_expand {
                #[expect(
                    clippy::cast_precision_loss,
                    reason = "PageRank teleportation divides probability mass by seed count in f64"
                )]
                let teleport = (1.0 - alpha) * r_u / (valid_seeds.len() as f64);
                for &s in &valid_seeds {
                    let rs = residual.entry(s).or_insert(0.0);
                    *rs += teleport;
                    #[expect(clippy::cast_precision_loss, reason = "PageRank push normalizes by node degree in f64")]
                    let s_deg = deg_cache.get(&s).copied().unwrap_or(1).max(1) as f64;
                    if *rs / s_deg >= eps && in_queue.insert(s) {
                        queue.push_back(s);
                    }
                }
            } else {
                // Pruned hub: sink `(1 - alpha) * r_u` locally instead of teleporting back to
                // seeds so seed scores are not artificially inflated by hub feedback.
                pruned_mass += (1.0 - alpha) * r_u;
            }
            out.pushes += 1;
            continue;
        }
        #[expect(clippy::cast_precision_loss, reason = "PageRank push normalizes residual mass by node degree in f64")]
        let deg_f64 = deg as f64;
        if r_u / deg_f64 < eps {
            continue;
        }

        *estimate.entry(u).or_insert(0.0) += alpha * r_u;
        residual.insert(u, 0.0);
        let push_mass = (1.0 - alpha) * r_u / deg_f64;
        for &v in &neighbors {
            let rv = residual.entry(v).or_insert(0.0);
            *rv += push_mass;
            #[expect(clippy::cast_precision_loss, reason = "PageRank push normalizes by neighbor degree in f64")]
            let v_deg = deg_cache.get(&v).copied().unwrap_or(1).max(1) as f64;
            if *rv / v_deg >= eps && in_queue.insert(v) {
                queue.push_back(v);
            }
        }
        out.pushes += 1;
    }

    debug_assert!(pruned_mass >= 0.0 && pruned_mass.is_finite());
    out.residual_sum = residual.values().copied().sum();
    let mut scores: Vec<(NodeId, f64)> = estimate.into_iter().filter(|&(_, s)| s > 0.0).collect();
    scores.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    if limit > 0 {
        scores.truncate(limit);
    }
    out.scores = scores;
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::build_csr;
    use crate::schema::{Direction, Schema};

    #[test]
    #[expect(clippy::many_single_char_names, reason = "concise graph analytics test bindings (s, g, r, m, c, p)")]
    fn reach_meet_cycles_and_ppr_work_end_to_end() {
        let mut s = Schema::new(0.0);
        let acc = s.add_label("Account", false).unwrap();
        let wire = s.add_edge_type("WIRE", 1.0, true).unwrap();

        let edges = [
            (0, 1, wire, None),
            (1, 2, wire, None),
            (2, 0, wire, None),
            (0, 3, wire, Some(1.5)),
            (4, 3, wire, Some(1.2)),
            (3, 5, wire, None),
        ];
        let g = build_csr(&s, 6, vec![acc; 6], &edges, None);
        let view_dir = g.view(s.all_edge_types_mask(), 100, Direction::Outgoing);
        let mut sc = Searcher::new(g.node_count());

        let r = reach(&mut sc, view_dir, 0, 2, 10.0, 20, CancelToken::none());
        let reached_ids: Vec<NodeId> = r.entries.iter().map(|e| e.node).collect();
        assert!(reached_ids.contains(&1));
        assert!(reached_ids.contains(&2));
        assert!(reached_ids.contains(&3));
        assert!(reached_ids.contains(&5));
        assert!(!reached_ids.contains(&4));

        let m = meet(&mut sc, view_dir, &[0, 4], 2, 10.0, 2, 10, CancelToken::none());
        assert_eq!(m.bridges[0].node, 3);
        assert_eq!(m.bridges[0].seeds_reached, 2);

        let c = cycles(view_dir, 0, 2, 5, 10.0, 10, 100_000, CancelToken::none());
        assert_eq!(c.cycles.len(), 1);
        assert_eq!(c.cycles[0].nodes, vec![0, 1, 2, 0]);

        let p = ppr(view_dir, &[0], 0.15, 1e-4, 10_000, 10, CancelToken::none());
        assert_ne!(p.scores, Vec::new());
        assert_eq!(p.scores[0].0, 0);
        let sum_scores: f64 = p.scores.iter().map(|x| x.1).sum();
        assert!((sum_scores + p.residual_sum - 1.0).abs() < 1e-6);

        // On an undirected view (even with asymmetric degree penalties), a single edge must NOT
        // produce a spurious 2-hop backtrack cycle (only the real 3-hop triangle 0-1-2-0).
        let mut s2 = Schema::new(0.5);
        let acc2 = s2.add_label("Account", true).unwrap();
        let wire2 = s2.add_edge_type("WIRE", 1.0, false).unwrap();
        let g2 = build_csr(
            &s2,
            4,
            vec![acc2; 4],
            &[(0, 1, wire2, None), (1, 2, wire2, None), (2, 0, wire2, None), (0, 3, wire2, None)],
            None,
        );
        let view_undir = g2.view(s2.all_edge_types_mask(), 100, Direction::Undirected);
        let c_undir = cycles(view_undir, 0, 2, 4, 20.0, 10, 100_000, CancelToken::none());
        assert!(c_undir.cycles.iter().all(|p| p.len() >= 3), "spurious 2-hop backtrack found: {:?}", c_undir.cycles);
        assert_ne!(c_undir.cycles, Vec::new());
    }

    #[test]
    fn ppr_sinks_pruned_hub_mass_without_inflating_seed_score() {
        // Seed 0 connects to hub 1 (deg = 10), which connects to leaves 2..10.
        // With hub_threshold = 2, node 1 is pruned (`!allow_expand`).
        // Node 0's PPR score must be ~alpha (0.15) since it has no return edges, NOT ~1.0!
        let mut s = Schema::new(0.0);
        let acc = s.add_label("Account", false).unwrap();
        let wire = s.add_edge_type("WIRE", 1.0, true).unwrap();
        let mut edges = vec![(0, 1, wire, None)];
        for v in 2..11u32 {
            edges.push((1, v, wire, None));
        }
        let g = build_csr(&s, 11, vec![acc; 11], &edges, None);
        let view = g.view(s.all_edge_types_mask(), 2, Direction::Outgoing);

        let res = ppr(view, &[0], 0.15, 1e-6, 10_000, 10, CancelToken::none());
        let seed_score = res.scores.iter().find(|&&(n, _)| n == 0).map_or(0.0, |&(_, sc)| sc);
        assert!(
            (seed_score - 0.15).abs() < 1e-4,
            "pruned hub must not teleport mass back to seed (got seed_score={seed_score})"
        );
    }

    #[test]
    fn cycles_temporal_enforces_monotonic_gaps_and_missing_timestamps() {
        use crate::delta::{DeltaEdge, DeltaOverlay};
        use crate::graph::build_csr_with_hot_cols;
        use crate::hot_cols::MISSING_TIMESTAMP;

        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let acc = s.add_label("Account", false).unwrap();
        let wire = s.add_edge_type("WIRE", 1.0, true).unwrap();

        // Three distinct cycles through seed 0:
        // 1. Chronological: 0 -> 1 (t=10) -> 2 (t=20) -> 0 (t=30)
        // 2. Out-of-order:  0 -> 3 (t=10) -> 4 (t=30) -> 0 (t=20)
        // 3. Missing ts:    0 -> 5 (t=10) -> 6 (MISSING) -> 0 (t=30)
        let edges = [
            (0, 1, wire, Some(1.0)),
            (1, 2, wire, Some(1.0)),
            (2, 0, wire, Some(1.0)),
            (0, 3, wire, Some(1.0)),
            (3, 4, wire, Some(1.0)),
            (4, 0, wire, Some(1.0)),
            (0, 5, wire, Some(1.0)),
            (5, 6, wire, Some(1.0)),
            (6, 0, wire, Some(1.0)),
        ];
        let ts = [10, 20, 30, 10, 30, 20, 10, MISSING_TIMESTAMP, 30];
        let g = build_csr_with_hot_cols(&s, 7, vec![acc; 7], &edges, None, Some(&ts), None, None, None);
        let view = g.view(s.all_edge_types_mask(), 100, Direction::Outgoing);

        // Without temporal bounds, all 3 cycles are returned.
        let all = cycles(view, 0, 2, 5, 10.0, 10, 100_000, CancelToken::none());
        assert_eq!(all.cycles.len(), 3);

        // Monotonic accepts ONLY 0 -> 1 -> 2 -> 0 (rejects out-of-order 0->3->4->0 and missing-ts 0->5->6->0).
        let mono = TemporalBounds::monotonic();
        let c_mono = cycles_temporal(view, 0, 2, 5, 10.0, 10, 100_000, Some(&mono), CancelToken::none());
        assert_eq!(c_mono.cycles.len(), 1);
        assert_eq!(c_mono.cycles[0].nodes, vec![0, 1, 2, 0]);

        // max_gap = 10 accepts (gaps are 10 and 10); max_gap = 9 rejects!
        let ok_max_gap = TemporalBounds::monotonic().with_max_gap(10);
        let c_ok_max = cycles_temporal(view, 0, 2, 5, 10.0, 10, 100_000, Some(&ok_max_gap), CancelToken::none());
        assert_eq!(c_ok_max.cycles.len(), 1);
        assert_eq!(c_ok_max.cycles[0].nodes, vec![0, 1, 2, 0]);

        let tight_max_gap = TemporalBounds::monotonic().with_max_gap(9);
        let c_tight_max = cycles_temporal(view, 0, 2, 5, 10.0, 10, 100_000, Some(&tight_max_gap), CancelToken::none());
        assert_eq!(c_tight_max.cycles, Vec::new());

        // min_gap = 10 accepts; min_gap = 11 rejects!
        let ok_min_gap = TemporalBounds::monotonic().with_min_gap(10);
        let c_ok_min = cycles_temporal(view, 0, 2, 5, 10.0, 10, 100_000, Some(&ok_min_gap), CancelToken::none());
        assert_eq!(c_ok_min.cycles.len(), 1);

        let high_min_gap = TemporalBounds::monotonic().with_min_gap(11);
        let c_high_min = cycles_temporal(view, 0, 2, 5, 10.0, 10, 100_000, Some(&high_min_gap), CancelToken::none());
        assert_eq!(c_high_min.cycles, Vec::new());

        // [min_ts, max_ts] window excludes t=10 when min_ts=15.
        let win_reject = TemporalBounds::monotonic().with_min_ts(15).with_max_ts(35);
        assert_eq!(
            cycles_temporal(view, 0, 2, 5, 10.0, 10, 100_000, Some(&win_reject), CancelToken::none()).cycles,
            Vec::new()
        );
        let win_ok = TemporalBounds::monotonic().with_min_ts(10).with_max_ts(30);
        assert_eq!(
            cycles_temporal(view, 0, 2, 5, 10.0, 10, 100_000, Some(&win_ok), CancelToken::none()).cycles.len(),
            1
        );

        // Contradictory bounds return empty cleanly.
        let bad = TemporalBounds::monotonic().with_min_gap(20).with_max_gap(5);
        assert_eq!(
            cycles_temporal(view, 0, 2, 5, 10.0, 10, 100_000, Some(&bad), CancelToken::none()).cycles,
            Vec::new()
        );

        // Graph without any CsrArcTimestamps column yields 0 cycles when temporal is active.
        let g_no_ts =
            build_csr(&s, 3, vec![acc; 3], &[(0, 1, wire, None), (1, 2, wire, None), (2, 0, wire, None)], None);
        let v_no_ts = g_no_ts.view(s.all_edge_types_mask(), 100, Direction::Outgoing);
        assert_eq!(
            cycles_temporal(v_no_ts, 0, 2, 4, 10.0, 10, 100_000, Some(&mono), CancelToken::none()).cycles,
            Vec::new()
        );

        // Delta overlay: adding a chronological 2-hop return 1 -> 0 (t=15) creates [0, 1, 0],
        // while an out-of-order delta edge 3 -> 0 (t=5) is rejected under monotonic!
        let mut delta = DeltaOverlay::new();
        delta.add_edge(DeltaEdge::new(1, 0, wire).with_weight(1.0).with_timestamp(15)).unwrap();
        delta.add_edge(DeltaEdge::new(3, 0, wire).with_weight(1.0).with_timestamp(5)).unwrap();
        let dview = view.with_delta(&delta);
        let c_delta = cycles_temporal(dview, 0, 2, 5, 10.0, 10, 100_000, Some(&mono), CancelToken::none());
        let found: Vec<Vec<NodeId>> = c_delta.cycles.iter().map(|p| p.nodes.clone()).collect();
        assert_eq!(found, vec![vec![0, 1, 0], vec![0, 1, 2, 0]]);
    }

    #[test]
    fn cycles_temporal_handles_parallel_edges_and_undirected_orientation() {
        use crate::graph::build_csr_with_hot_cols;

        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let acc = s.add_label("Account", false).unwrap();
        let wire = s.add_edge_type("WIRE", 1.0, true).unwrap();

        // Parallel edges 0 -> 1: cheaper non-monotonic (t=50, w=0.5) and pricier monotonic (t=10, w=1.0).
        // 1 -> 2 (t=20, w=1.0), 2 -> 0 (t=30, w=1.0).
        let edges =
            [(0, 1, wire, Some(0.5)), (0, 1, wire, Some(1.0)), (1, 2, wire, Some(1.0)), (2, 0, wire, Some(1.0))];
        let ts = [50, 10, 20, 30];
        let g = build_csr_with_hot_cols(&s, 3, vec![acc; 3], &edges, None, Some(&ts), None, None, None);

        // Directed view: picks the valid chronological branch (cost 3.0, not 2.5).
        let dir_view = g.view(s.all_edge_types_mask(), 100, Direction::Outgoing);
        let mono = TemporalBounds::monotonic();
        let res = cycles_temporal(dir_view, 0, 2, 4, 10.0, 10, 100_000, Some(&mono), CancelToken::none());
        assert_eq!(res.cycles.len(), 1);
        assert_eq!(res.cycles[0].nodes, vec![0, 1, 2, 0]);
        assert!((res.cycles[0].cost - 3.0).abs() < 1e-9);

        // Undirected view: chronological traversal only finds 0 -> 1 -> 2 -> 0 (10 -> 20 -> 30),
        // not the reversed 0 -> 2 -> 1 -> 0 (30 -> 20 -> 10).
        let undir_view = g.view(s.all_edge_types_mask(), 100, Direction::Undirected);
        let res_u = cycles_temporal(undir_view, 0, 3, 4, 10.0, 10, 100_000, Some(&mono), CancelToken::none());
        assert_eq!(res_u.cycles.len(), 1);
        assert_eq!(res_u.cycles[0].nodes, vec![0, 1, 2, 0]);
    }

    #[test]
    fn cycles_temporal_honors_pre_cancelled_token_on_small_graph() {
        use std::sync::atomic::AtomicBool;

        use crate::graph::build_csr_with_hot_cols;

        let mut s = Schema::new(0.0);
        let acc = s.add_label("Account", false).unwrap();
        let wire = s.add_edge_type("WIRE", 1.0, true).unwrap();
        let edges = [(0, 1, wire, None), (1, 2, wire, None), (2, 0, wire, None)];
        let ts = [10i64, 20, 30];
        let g = build_csr_with_hot_cols(&s, 3, vec![acc; 3], &edges, None, Some(&ts), None, None, None);
        let view = g.view(s.all_edge_types_mask(), 100, Direction::Outgoing);

        let flag = AtomicBool::new(true);
        let tok = CancelToken::from_flag(&flag);

        let r_plain = cycles(view, 0, 2, 4, 10.0, 10, 100_000, tok);
        assert!(r_plain.cancelled);
        assert!(r_plain.truncated);
        assert_eq!(r_plain.relaxed, 0);
        assert_eq!(r_plain.cycles, Vec::new());

        let mono = TemporalBounds::monotonic();
        let r_temp = cycles_temporal(view, 0, 2, 4, 10.0, 10, 100_000, Some(&mono), tok);
        assert!(r_temp.cancelled);
        assert!(r_temp.truncated);
        assert_eq!(r_temp.relaxed, 0);
        assert_eq!(r_temp.cycles, Vec::new());
    }
}
