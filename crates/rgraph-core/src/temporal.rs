//! Chronological (temporal) and hop-typed template path queries.
//!
//! - [`TemporalBounds`]: enforces timestamp range (`[min_ts, max_ts]`), chronological
//!   monotonicity (`t(e_i) <= t(e_{i+1})`), and inter-hop transfer windows (`[min_gap, max_gap]`)
//!   directly against hot CSR-aligned `CsrArcTimestamps` (`Graph::arc_timestamp`).
//! - [`HopTemplate`] / [`HopStage`]: constrains hop `r` of a path to specific `(allowed_types,
//!   target_labels)` stages (e.g., `Person --OWNS--> Account --WIRE--> Account`).
//! - [`shortest_path`] and [`k_shortest_paths`]:
//!   - For monotonic / `min_gap >= 0` queries without a `max_gap` or hop template, executes
//!     exact **Pareto-minimal `(cost, last_ts)` Bellman-Ford** per `(node, round)` (plus
//!     chronological Yen's algorithm for `k`-shortest paths).
//!   - For `max_gap` windows, negative gaps, or [`HopTemplate`] queries (where non-simple cycle
//!     shortcuts are invalid), executes exact **forward/backward admissible lower-bound DP +
//!     best-first A\*** over the active stage DAG to guarantee 100% exact simple-path optimality.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use crate::graph::{ALL_LABELS, CancelToken, HopFilter, NodeId, PathFilter, View};
use crate::hash::{FastMap, FastSet};
use crate::schema::{EdgeTypeId, LabelId, Schema};
use crate::search::{Hop, Path, SearchStats};
use crate::yen::{Ranked, YenStats};

const COST_EPS: f64 = 1e-9;
const DEFAULT_ASTAR_EXPANSION_CAP: u64 = 4_000_000;
const DEFAULT_MAX_SLAB_ENTRIES: usize = 8_000_000;

/// Chronological timestamp constraints for temporal path traversal.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TemporalBounds {
    /// Require non-decreasing timestamps along the path (`t(e_{i+1}) >= t(e_i)`).
    pub monotonic: bool,
    /// Optional inclusive lower bound on every traversed edge's timestamp.
    pub min_ts: Option<i64>,
    /// Optional inclusive upper bound on every traversed edge's timestamp.
    pub max_ts: Option<i64>,
    /// Optional inclusive minimum time delta `t(e_{i+1}) - t(e_i)` between consecutive hops.
    pub min_gap: Option<i64>,
    /// Optional inclusive maximum time delta `t(e_{i+1}) - t(e_i)` between consecutive hops.
    pub max_gap: Option<i64>,
}

impl TemporalBounds {
    /// Construct empty (inactive) temporal bounds.
    #[must_use]
    pub const fn none() -> Self {
        Self { monotonic: false, min_ts: None, max_ts: None, min_gap: None, max_gap: None }
    }

    /// Construct monotonic chronological bounds (`t(e_i) <= t(e_{i+1})`).
    #[must_use]
    pub const fn monotonic() -> Self {
        Self { monotonic: true, min_ts: None, max_ts: None, min_gap: None, max_gap: None }
    }

    #[must_use]
    pub const fn with_min_ts(mut self, min_ts: i64) -> Self {
        self.min_ts = Some(min_ts);
        self
    }

    #[must_use]
    pub const fn with_max_ts(mut self, max_ts: i64) -> Self {
        self.max_ts = Some(max_ts);
        self
    }

    #[must_use]
    pub const fn with_min_gap(mut self, min_gap: i64) -> Self {
        self.min_gap = Some(min_gap);
        self
    }

    #[must_use]
    pub const fn with_max_gap(mut self, max_gap: i64) -> Self {
        self.max_gap = Some(max_gap);
        self
    }

    /// Returns `true` if any chronological or timestamp bound is enabled.
    #[must_use]
    #[inline]
    pub const fn is_active(&self) -> bool {
        self.monotonic
            || self.min_ts.is_some()
            || self.max_ts.is_some()
            || self.min_gap.is_some()
            || self.max_gap.is_some()
    }

    /// Validate that `min_ts <= max_ts` and effective `min_gap <= max_gap`.
    ///
    /// # Errors
    ///
    /// Returns an error message if `min_ts > max_ts` or effective `min_gap > max_gap`.
    pub fn validate(&self) -> Result<(), String> {
        if let (Some(lo), Some(hi)) = (self.min_ts, self.max_ts)
            && lo > hi
        {
            return Err(format!("temporal minTs ({lo}) must be <= maxTs ({hi})"));
        }
        if let (Some(lo), Some(hi)) = (self.effective_min_gap(), self.max_gap)
            && lo > i128::from(hi)
        {
            return Err(format!("temporal effective minGap ({lo}) must be <= maxGap ({hi})"));
        }
        Ok(())
    }

    /// Combined lower bound on `t(e_{i+1}) - t(e_i)` incorporating `monotonic` and `min_gap`.
    #[must_use]
    #[inline]
    pub fn effective_min_gap(&self) -> Option<i128> {
        match (self.monotonic, self.min_gap) {
            (true, Some(g)) => Some(i128::from(g).max(0)),
            (true, None) => Some(0),
            (false, Some(g)) => Some(i128::from(g)),
            (false, None) => None,
        }
    }

    /// Returns `true` if a single edge timestamp `ts` satisfies `[min_ts, max_ts]`.
    #[must_use]
    #[inline]
    pub fn allows_edge(&self, ts: Option<i64>) -> bool {
        if !self.is_active() {
            return true;
        }
        let Some(t) = ts else {
            return false;
        };
        if let Some(lo) = self.min_ts
            && t < lo
        {
            return false;
        }
        if let Some(hi) = self.max_ts
            && t > hi
        {
            return false;
        }
        true
    }

    /// Returns `true` if stepping from an edge with `prev_ts` to an edge with `cur_ts` is valid.
    #[must_use]
    #[inline]
    pub fn allows_transition(&self, prev_ts: Option<i64>, cur_ts: Option<i64>) -> bool {
        if !self.allows_edge(cur_ts) {
            return false;
        }
        if !self.is_active() {
            return true;
        }
        if let (Some(prev), Some(cur)) = (prev_ts, cur_ts) {
            let gap = i128::from(cur) - i128::from(prev);
            if let Some(lo) = self.effective_min_gap()
                && gap < lo
            {
                return false;
            }
            if let Some(hi) = self.max_gap
                && gap > i128::from(hi)
            {
                return false;
            }
        }
        true
    }

    /// Returns `true` if the bounds are contradictory (`min_ts > max_ts` or `effective_min_gap > max_gap`).
    #[must_use]
    #[inline]
    fn is_range_impossible(&self) -> bool {
        if let (Some(lo), Some(hi)) = (self.min_ts, self.max_ts)
            && lo > hi
        {
            return true;
        }
        if let (Some(lo), Some(hi)) = (self.effective_min_gap(), self.max_gap)
            && lo > i128::from(hi)
        {
            return true;
        }
        false
    }
}

/// One typed stage of a [`HopTemplate`], constraining the edge type and target node label at hop `r`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HopStage {
    /// Bitmask of allowed [`EdgeTypeId`]s at this hop (`u64::MAX` allows any edge type).
    pub allowed_types: u64,
    /// 256-bit mask of allowed target [`LabelId`]s at this hop ([`ALL_LABELS`] allows any label).
    pub target_labels: [u64; 4],
}

impl HopStage {
    /// Construct a hop stage with explicit edge-type and target-label bitmasks.
    #[must_use]
    pub const fn new(allowed_types: u64, target_labels: [u64; 4]) -> Self {
        Self { allowed_types, target_labels }
    }

    /// Wildcard stage allowing any edge type and any target node label.
    #[must_use]
    pub const fn any() -> Self {
        Self { allowed_types: u64::MAX, target_labels: ALL_LABELS }
    }

    /// Returns `true` if `label` is permitted as the target node of this hop stage.
    #[must_use]
    #[inline]
    pub const fn is_target_label_allowed(&self, label: LabelId) -> bool {
        let word = (label >> 6) as usize;
        let bit = 1u64 << (label & 63);
        (self.target_labels[word] & bit) != 0
    }

    /// Returns `true` if traversing an edge of `edge_type` into a node of `target_label` matches.
    #[must_use]
    #[inline]
    pub const fn allows(&self, edge_type: EdgeTypeId, target_label: LabelId) -> bool {
        (self.allowed_types & (1u64 << edge_type)) != 0 && self.is_target_label_allowed(target_label)
    }
}

/// Ordered sequence of per-hop `(edge_type_mask, target_label_mask)` stages.
///
/// A non-empty `HopTemplate` requires matching paths to have exact hop length `stages.len()`,
/// with hop `r` satisfying `stages[r]`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct HopTemplate {
    pub stages: Vec<HopStage>,
}

impl HopTemplate {
    #[must_use]
    pub fn new(stages: Vec<HopStage>) -> Self {
        Self { stages }
    }

    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.stages.is_empty()
    }

    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.stages.len()
    }

    /// Parse a compact CLI template specification such as `"OWNS:Account,WIRE:Account"` or
    /// `"OWNS|MANAGES:Company,*:Person"`.
    ///
    /// - Stages are separated by `,`.
    /// - Each stage is `<edge_types>[:<target_labels>]`.
    /// - Edge types or target labels may be `|`-separated names, or `*` (or omitted) for any.
    ///
    /// # Errors
    ///
    /// Returns an error message if the specification is empty, has empty stages, or references unknown schema names.
    pub fn parse(schema: &Schema, spec: &str) -> Result<Self, String> {
        let trimmed = spec.trim();
        if trimmed.is_empty() {
            return Err("hop template must contain at least one stage".to_string());
        }
        let mut stages = Vec::new();
        for (idx, raw_stage) in trimmed.split(',').enumerate() {
            let stage = raw_stage.trim();
            if stage.is_empty() {
                return Err(format!("empty stage at index {idx} in hop template '{spec}'"));
            }
            let (et_part, lbl_part) = match stage.split_once(':') {
                Some((e, l)) => (e.trim(), Some(l.trim())),
                None => (stage, None),
            };
            let allowed_types = if et_part.is_empty() || et_part == "*" {
                schema.all_edge_types_mask()
            } else {
                let mut mask = 0u64;
                for name in et_part.split('|') {
                    let n = name.trim();
                    if n.is_empty() {
                        return Err(format!("empty edge type in stage {idx} of hop template '{spec}'"));
                    }
                    let id = schema
                        .edge_type_by_name(n)
                        .ok_or_else(|| format!("unknown edge type '{n}' in hop template"))?;
                    mask |= 1u64 << id;
                }
                mask
            };
            let target_labels = match lbl_part {
                None | Some("" | "*") => ALL_LABELS,
                Some(lpart) => {
                    let mut mask = [0u64; 4];
                    for name in lpart.split('|') {
                        let n = name.trim();
                        if n.is_empty() {
                            return Err(format!("empty label in stage {idx} of hop template '{spec}'"));
                        }
                        let id =
                            schema.label_by_name(n).ok_or_else(|| format!("unknown label '{n}' in hop template"))?;
                        mask[(id >> 6) as usize] |= 1u64 << (id & 63);
                    }
                    mask
                }
            };
            stages.push(HopStage { allowed_types, target_labels });
        }
        Ok(Self { stages })
    }
}

/// A reconstructed path together with the timestamp of each traversed hop.
#[derive(Debug, Clone, PartialEq)]
struct TimedPath {
    path: Path,
    hop_timestamps: Vec<Option<i64>>,
}

#[derive(Clone, Copy)]
struct SlabEntry {
    node: NodeId,
    parent: u32,
    cost: f64,
    last_ts: Option<i64>,
    edge_type: EdgeTypeId,
    forward: bool,
}

#[inline]
fn ancestor_contains(slab: &[SlabEntry], mut idx: u32, target: NodeId) -> bool {
    while idx != u32::MAX {
        let e = slab[idx as usize];
        if e.node == target {
            return true;
        }
        idx = e.parent;
    }
    false
}

fn reconstruct_timed(slab: &[SlabEntry], mut idx: u32, total_cost: f64) -> TimedPath {
    let mut nodes_rev = Vec::new();
    let mut hops_rev = Vec::new();
    let mut ts_rev = Vec::new();
    while idx != u32::MAX {
        let e = slab[idx as usize];
        nodes_rev.push(e.node);
        if e.parent != u32::MAX {
            let prev_node = slab[e.parent as usize].node;
            hops_rev.push(Hop { from: prev_node, to: e.node, edge_type: e.edge_type, forward: e.forward });
            ts_rev.push(e.last_ts);
        }
        idx = e.parent;
    }
    nodes_rev.reverse();
    hops_rev.reverse();
    ts_rev.reverse();
    TimedPath { path: Path { nodes: nodes_rev, hops: hops_rev, cost: total_cost }, hop_timestamps: ts_rev }
}

fn cmp_paths(a: &Path, b: &Path) -> Ordering {
    a.cost
        .total_cmp(&b.cost)
        .then_with(|| a.nodes.len().cmp(&b.nodes.len()))
        .then_with(|| a.nodes.cmp(&b.nodes))
        .then_with(|| {
            a.hops.iter().map(|h| (h.edge_type, h.forward)).cmp(b.hops.iter().map(|h| (h.edge_type, h.forward)))
        })
}

/// Find the exact cheapest hop-constrained simple path from `source` to `target` satisfying
/// optional [`TemporalBounds`] and optional [`HopTemplate`].
#[expect(
    clippy::too_many_arguments,
    reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
)]
pub fn shortest_path<F: HopFilter>(
    gv: View<'_, F>,
    source: NodeId,
    target: NodeId,
    cost_cap: f64,
    max_hops: u8,
    temporal: TemporalBounds,
    hop_template: Option<&HopTemplate>,
    cancel: CancelToken<'_>,
) -> (Option<Path>, SearchStats) {
    let n = gv.node_count();
    if (source as usize) >= n || (target as usize) >= n || !cost_cap.is_finite() || cost_cap < 0.0 {
        return (None, SearchStats::default());
    }
    let active_tmpl = hop_template.filter(|t| !t.is_empty());
    if source == target {
        return if active_tmpl.is_some() {
            (None, SearchStats::default())
        } else {
            (
                Some(Path { nodes: vec![source], hops: Vec::new(), cost: 0.0 }),
                SearchStats { settled: 1, ..Default::default() },
            )
        };
    }
    if max_hops == 0 || temporal.is_range_impossible() {
        return (None, SearchStats::default());
    }
    if let Some(tmpl) = active_tmpl
        && tmpl.len() > max_hops as usize
    {
        return (None, SearchStats::default());
    }
    if cancel.is_cancelled() {
        return (None, SearchStats { cancelled: true, ..Default::default() });
    }

    if can_use_pareto_dp(temporal, active_tmpl) {
        let (timed, stats) = pareto_shortest_path_masked(
            gv,
            source,
            target,
            cost_cap,
            max_hops,
            temporal,
            None,
            &[],
            &[],
            false,
            cancel,
        );
        return (timed.map(|t| t.path), stats);
    }

    let (ranked, ystats) = guided_astar_k_paths(
        gv,
        &crate::graph::NoopPathFilter,
        source,
        target,
        1,
        cost_cap,
        max_hops,
        0,
        temporal,
        active_tmpl,
        cancel,
    );
    let stats = SearchStats {
        settled: ystats.settled,
        relaxed: ystats.relaxed,
        rounds: active_tmpl.map_or(max_hops, |t| u8::try_from(t.len()).unwrap_or(u8::MAX)),
        cancelled: ystats.cancelled,
        spilled_blocked: false,
        budget_exhausted: ystats.budget_exhausted,
    };
    (ranked.into_iter().next().map(|r| r.path), stats)
}

/// Find up to `k` cheapest simple paths from `source` to `target` satisfying optional
/// [`TemporalBounds`], optional [`HopTemplate`], and [`PathFilter`].
#[expect(
    clippy::too_many_arguments,
    reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
)]
pub fn k_shortest_paths<F: HopFilter, P: PathFilter + ?Sized>(
    gv: View<'_, F>,
    path_filter: &P,
    source: NodeId,
    target: NodeId,
    k: usize,
    cost_cap: f64,
    max_hops: u8,
    max_candidates: usize,
    temporal: TemporalBounds,
    hop_template: Option<&HopTemplate>,
    cancel: CancelToken<'_>,
) -> (Vec<Ranked>, YenStats) {
    let n = gv.node_count();
    if (source as usize) >= n
        || (target as usize) >= n
        || k == 0
        || max_hops == 0
        || source == target
        || !cost_cap.is_finite()
        || cost_cap < 0.0
        || temporal.is_range_impossible()
    {
        return (Vec::new(), YenStats::default());
    }
    let active_tmpl = hop_template.filter(|t| !t.is_empty());
    if let Some(tmpl) = active_tmpl
        && tmpl.len() > max_hops as usize
    {
        return (Vec::new(), YenStats::default());
    }
    if cancel.is_cancelled() {
        return (Vec::new(), YenStats { cancelled: true, ..Default::default() });
    }

    if can_use_pareto_dp(temporal, active_tmpl) {
        return temporal_yen_pareto(
            gv,
            path_filter,
            source,
            target,
            k,
            cost_cap,
            max_hops,
            max_candidates,
            temporal,
            cancel,
        );
    }

    guided_astar_k_paths(
        gv,
        path_filter,
        source,
        target,
        k,
        cost_cap,
        max_hops,
        max_candidates,
        temporal,
        active_tmpl,
        cancel,
    )
}

/// Pareto dominance on `(cost, last_ts)` per `(node, round)` is strictly exact whenever there is
/// no hop template, no `max_gap` upper window, and any inter-hop gap lower bound is non-negative.
#[inline]
fn can_use_pareto_dp(temporal: TemporalBounds, hop_template: Option<&HopTemplate>) -> bool {
    hop_template.is_none() && temporal.max_gap.is_none() && temporal.effective_min_gap().is_none_or(|g| g >= 0)
}

/// Collect legal outgoing transitions `(v, edge_type, forward, weight, ts)` from `u`,
/// honoring `View` rules, `HopFilter`, optional `HopStage`, and `TemporalBounds`.
#[inline]
#[expect(
    clippy::too_many_arguments,
    reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
)]
fn for_each_edge<F: HopFilter>(
    gv: View<'_, F>,
    u: NodeId,
    u_is_source: bool,
    target: NodeId,
    exact_last_hop: bool,
    stage: Option<HopStage>,
    temporal: TemporalBounds,
    prev_ts: Option<i64>,
    mut emit: impl FnMut(NodeId, EdgeTypeId, bool, f64, Option<i64>),
) {
    let g = gv.graph();
    g.for_each_arc(u, |v, code, arc| {
        if v == u {
            return true;
        }
        let v_is_terminal = v == target;
        if exact_last_hop && !v_is_terminal {
            return true;
        }
        let et = code & crate::graph::TYPE_MASK;
        if let Some(st) = stage
            && !st.allows(et, g.label(v))
        {
            return true;
        }
        let ts = g.arc_timestamp(arc);
        if !temporal.allows_transition(prev_ts, ts) {
            return true;
        }
        if !gv.hop_allowed_decoded(u, v, code, arc, u_is_source, v_is_terminal) {
            return true;
        }
        let fwd = (code & crate::graph::FORWARD) != 0;
        let w = gv.arc_weight_decoded(u, v, code, arc);
        emit(v, et, fwd, w, ts);
        true
    });
    if let Some(delta) = gv.delta() {
        for darc in delta.delta_arcs(u) {
            let v = darc.target;
            if v == u || (v as usize) >= gv.node_count() {
                continue;
            }
            let v_is_terminal = v == target;
            if exact_last_hop && !v_is_terminal {
                continue;
            }
            let et = darc.edge_type();
            if let Some(st) = stage
                && !st.allows(et, g.label(v))
            {
                continue;
            }
            let ts = darc.timestamp;
            if !temporal.allows_transition(prev_ts, ts) {
                continue;
            }
            if !gv.delta_hop_allowed(u, darc, u_is_source, v_is_terminal) {
                continue;
            }
            let fwd = darc.is_forward();
            let w = gv.delta_arc_weight(u, darc);
            emit(v, et, fwd, w, ts);
        }
    }
}

/// Insert `(cost, ts_key, label_id)` into a Pareto-minimal frontier for one node.
/// Returns `true` if non-dominated and inserted.
#[inline]
fn pareto_insert(frontier: &mut Vec<(f64, i64, u32)>, cost: f64, ts_key: i64, label_id: u32) -> bool {
    // Check if any existing entry dominates `(cost, ts_key)`: `ec <= cost && ets <= ts_key`.
    for &(ec, ets, _) in frontier.iter() {
        if ec <= cost && ets <= ts_key {
            return false;
        }
    }
    // Remove entries strictly dominated by `(cost, ts_key)`.
    frontier.retain(|&(ec, ets, _)| !(cost <= ec && ts_key <= ets));
    frontier.push((cost, ts_key, label_id));
    true
}

/// Exact Pareto-minimal `(cost, last_ts)` Bellman-Ford over `(node, round)` for monotonic /
/// non-negative `min_gap` temporal shortest paths.
#[expect(
    clippy::too_many_arguments,
    reason = "internal call passes explicit algorithmic parameters without wrapper allocation"
)]
fn pareto_shortest_path_masked<F: HopFilter>(
    gv: View<'_, F>,
    source: NodeId,
    target: NodeId,
    cost_cap: f64,
    max_hops: u8,
    temporal: TemporalBounds,
    initial_ts: Option<i64>,
    banned_nodes: &[NodeId],
    banned_first_hops: &[(NodeId, EdgeTypeId, bool, Option<i64>)],
    source_is_spur: bool,
    cancel: CancelToken<'_>,
) -> (Option<TimedPath>, SearchStats) {
    pareto_shortest_path_masked_with_cap(
        gv,
        source,
        target,
        cost_cap,
        max_hops,
        temporal,
        initial_ts,
        banned_nodes,
        banned_first_hops,
        source_is_spur,
        cancel,
        DEFAULT_MAX_SLAB_ENTRIES,
    )
}

#[expect(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "hot-path algorithm keeps state and parameters flat to avoid indirection"
)]
fn pareto_shortest_path_masked_with_cap<F: HopFilter>(
    gv: View<'_, F>,
    source: NodeId,
    target: NodeId,
    cost_cap: f64,
    max_hops: u8,
    temporal: TemporalBounds,
    initial_ts: Option<i64>,
    banned_nodes: &[NodeId],
    banned_first_hops: &[(NodeId, EdgeTypeId, bool, Option<i64>)],
    source_is_spur: bool,
    cancel: CancelToken<'_>,
    max_slab_entries: usize,
) -> (Option<TimedPath>, SearchStats) {
    let mut stats = SearchStats::default();
    if banned_nodes.contains(&source) || banned_nodes.contains(&target) {
        return (None, stats);
    }
    let has_cancel = cancel.is_enabled();
    let mut slab: Vec<SlabEntry> = Vec::with_capacity(64);
    slab.push(SlabEntry {
        node: source,
        parent: u32::MAX,
        cost: 0.0,
        last_ts: initial_ts,
        edge_type: 0,
        forward: true,
    });
    stats.settled = 1;

    // Pareto-minimal `(cost, ts_key, label_id)` accumulated per node across rounds `<= r`.
    // When `temporal` is inactive, `ts_key = i64::MIN` collapses every frontier to length 1.
    let mut best_by_node: FastMap<NodeId, Vec<(f64, i64, u32)>> = FastMap::default();
    let init_ts_key = initial_ts.unwrap_or(i64::MIN);
    best_by_node.insert(source, vec![(0.0, init_ts_key, 0)]);

    let mut cur_frontier: Vec<u32> = vec![0];
    let mut best_target: Option<(f64, u32)> = None;
    let mut ops = 0u64;

    for round in 1..=max_hops {
        if cur_frontier.is_empty() {
            break;
        }
        if has_cancel && cancel.is_cancelled() {
            stats.cancelled = true;
            return (None, stats);
        }
        stats.rounds = round;
        let last_round = round == max_hops;
        // Synchronous round buffer: entries discovered at `round` never evict `cur_frontier`
        // labels from `round - 1` (which still have more remaining hops!).
        let mut next_best: FastMap<NodeId, Vec<(f64, i64, u32)>> = FastMap::default();

        for &lbl_idx in &cur_frontier {
            let lbl = slab[lbl_idx as usize];
            let u = lbl.node;
            let at_source = round == 1;
            if !at_source && gv.is_hub(u) {
                continue;
            }
            if let Some((bt_cost, _)) = best_target
                && lbl.cost >= bt_cost + COST_EPS
            {
                continue;
            }

            let u_is_source = at_source && !source_is_spur;
            let mut cancelled_inner = false;
            let mut budget_exhausted_inner = false;
            for_each_edge(gv, u, u_is_source, target, last_round, None, temporal, lbl.last_ts, |v, et, fwd, w, ts| {
                if cancelled_inner || budget_exhausted_inner {
                    return;
                }
                if has_cancel {
                    ops += 1;
                    if ops.trailing_zeros() >= 10 && cancel.is_cancelled() {
                        cancelled_inner = true;
                        return;
                    }
                }
                if banned_nodes.contains(&v) {
                    return;
                }
                if at_source
                    && !banned_first_hops.is_empty()
                    && banned_first_hops
                        .iter()
                        .any(|&(bv, bet, bfwd, bts)| bv == v && bet == et && bfwd == fwd && bts == ts)
                {
                    return;
                }
                let nc = lbl.cost + w;
                if nc > cost_cap + COST_EPS {
                    return;
                }
                if let Some((bt_cost, _)) = best_target
                    && nc > bt_cost + COST_EPS
                {
                    return;
                }
                if ancestor_contains(&slab, lbl_idx, v) {
                    return;
                }
                stats.relaxed += 1;

                if v == target {
                    let Some(new_id) =
                        u32::try_from(slab.len()).ok().filter(|&id| (id as usize) < max_slab_entries && id < u32::MAX)
                    else {
                        budget_exhausted_inner = true;
                        return;
                    };
                    slab.push(SlabEntry {
                        node: v,
                        parent: lbl_idx,
                        cost: nc,
                        last_ts: ts,
                        edge_type: et,
                        forward: fwd,
                    });
                    let replace = match best_target {
                        None => true,
                        Some((bt_cost, bt_id)) => {
                            if nc < bt_cost - COST_EPS {
                                true
                            } else if (nc - bt_cost).abs() <= COST_EPS {
                                let cand = reconstruct_timed(&slab, new_id, nc);
                                let cur = reconstruct_timed(&slab, bt_id, bt_cost);
                                cmp_paths(&cand.path, &cur.path).is_lt()
                            } else {
                                false
                            }
                        }
                    };
                    if replace {
                        best_target = Some((nc, new_id));
                    }
                    return;
                }

                if last_round {
                    return;
                }
                let ts_key = if temporal.effective_min_gap().is_some() { ts.unwrap_or(i64::MIN) } else { i64::MIN };
                // Dominated by an earlier round (`< round`, fewer hops, `<= cost`, `<= ts`)?
                if let Some(prev_pf) = best_by_node.get(&v)
                    && prev_pf.iter().any(|&(ec, ets, _)| ec <= nc && ets <= ts_key)
                {
                    return;
                }
                let Some(new_id) =
                    u32::try_from(slab.len()).ok().filter(|&id| (id as usize) < max_slab_entries && id < u32::MAX)
                else {
                    budget_exhausted_inner = true;
                    return;
                };
                let round_pf = next_best.entry(v).or_default();
                if pareto_insert(round_pf, nc, ts_key, new_id) {
                    slab.push(SlabEntry {
                        node: v,
                        parent: lbl_idx,
                        cost: nc,
                        last_ts: ts,
                        edge_type: et,
                        forward: fwd,
                    });
                }
            });
            if cancelled_inner {
                stats.cancelled = true;
                return (None, stats);
            }
            if budget_exhausted_inner {
                stats.budget_exhausted = true;
                return (None, stats);
            }
        }

        cur_frontier.clear();
        for (v, entries) in next_best {
            let best_pf = best_by_node.entry(v).or_default();
            if best_pf.is_empty() {
                stats.settled += 1;
            }
            for (c, t, id) in entries {
                if pareto_insert(best_pf, c, t, id) {
                    cur_frontier.push(id);
                }
            }
        }
    }

    let result = best_target.map(|(c, id)| reconstruct_timed(&slab, id, c));
    (result, stats)
}

type PathSig = (Vec<NodeId>, Vec<(EdgeTypeId, bool)>);
type TimedPathSig = (Vec<NodeId>, Vec<(EdgeTypeId, bool)>, Vec<Option<i64>>);

fn path_sig(p: &Path) -> PathSig {
    (p.nodes.clone(), p.hops.iter().map(|h| (h.edge_type, h.forward)).collect())
}

fn timed_sig(tp: &TimedPath) -> TimedPathSig {
    (tp.path.nodes.clone(), tp.path.hops.iter().map(|h| (h.edge_type, h.forward)).collect(), tp.hop_timestamps.clone())
}

fn shares_timed_root(a: &TimedPath, b: &TimedPath, spur_idx: usize) -> bool {
    if a.path.hops.len() <= spur_idx || b.path.hops.len() <= spur_idx {
        return false;
    }
    if a.path.nodes[..=spur_idx] != b.path.nodes[..=spur_idx] {
        return false;
    }
    for i in 0..spur_idx {
        if a.path.hops[i].edge_type != b.path.hops[i].edge_type
            || a.path.hops[i].forward != b.path.hops[i].forward
            || a.hop_timestamps[i] != b.hop_timestamps[i]
        {
            return false;
        }
    }
    true
}

fn hop_cost_exact<F: HopFilter>(
    gv: View<'_, F>,
    h: &Hop,
    ts: Option<i64>,
    u_is_source: bool,
    v_is_terminal: bool,
) -> f64 {
    let g = gv.graph();
    let want = crate::graph::arc_code(h.edge_type, h.forward);
    let mut best = f64::INFINITY;
    g.for_each_arc_matching_target(h.from, want, h.to, |arc| {
        if g.arc_timestamp(arc) == ts && gv.hop_allowed_decoded(h.from, h.to, want, arc, u_is_source, v_is_terminal) {
            best = best.min(gv.arc_weight_decoded(h.from, h.to, want, arc));
        }
        true
    });
    if let Some(delta) = gv.delta() {
        for darc in delta.delta_arcs(h.from) {
            if darc.target == h.to
                && darc.edge_type() == h.edge_type
                && darc.is_forward() == h.forward
                && darc.timestamp == ts
                && gv.delta_hop_allowed(h.from, darc, u_is_source, v_is_terminal)
            {
                best = best.min(gv.delta_arc_weight(h.from, darc));
            }
        }
    }
    if best.is_finite() { best } else { g.base_weight(h.edge_type, h.forward) }
}

fn splice_timed(root: &TimedPath, spur_idx: usize, tail: &TimedPath, root_cost: f64) -> TimedPath {
    let mut nodes = Vec::with_capacity(spur_idx + tail.path.nodes.len());
    nodes.extend_from_slice(&root.path.nodes[..spur_idx]);
    nodes.extend_from_slice(&tail.path.nodes);
    let mut hops = Vec::with_capacity(spur_idx + tail.path.hops.len());
    hops.extend_from_slice(&root.path.hops[..spur_idx]);
    hops.extend_from_slice(&tail.path.hops);
    let mut hop_timestamps = Vec::with_capacity(spur_idx + tail.hop_timestamps.len());
    hop_timestamps.extend_from_slice(&root.hop_timestamps[..spur_idx]);
    hop_timestamps.extend_from_slice(&tail.hop_timestamps);
    TimedPath { path: Path { nodes, hops, cost: root_cost + tail.path.cost }, hop_timestamps }
}

struct TemporalDeviation {
    timed: TimedPath,
    dev_index: usize,
    allowed: bool,
}

fn pop_cheapest_dev(pool: &mut Vec<TemporalDeviation>) -> TemporalDeviation {
    let mut best_i = 0usize;
    for i in 1..pool.len() {
        let ord = cmp_paths(&pool[i].timed.path, &pool[best_i].timed.path)
            .then_with(|| pool[i].timed.hop_timestamps.cmp(&pool[best_i].timed.hop_timestamps));
        if ord.is_lt() {
            best_i = i;
        }
    }
    pool.swap_remove(best_i)
}

/// Chronological Yen's `k`-shortest simple paths backed by Pareto-minimal `(cost, last_ts)` spur searches.
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
#[expect(
    clippy::too_many_arguments,
    reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
)]
fn temporal_yen_pareto<F: HopFilter, P: PathFilter + ?Sized>(
    gv: View<'_, F>,
    path_filter: &P,
    source: NodeId,
    target: NodeId,
    k: usize,
    cost_cap: f64,
    max_hops: u8,
    max_candidates: usize,
    temporal: TemporalBounds,
    cancel: CancelToken<'_>,
) -> (Vec<Ranked>, YenStats) {
    let mut stats = YenStats::default();
    let mut accepted: Vec<Ranked> = Vec::new();

    let (first_opt, st0) =
        pareto_shortest_path_masked(gv, source, target, cost_cap, max_hops, temporal, None, &[], &[], false, cancel);
    stats.spur_searches += 1;
    stats.settled += st0.settled;
    stats.relaxed += st0.relaxed;
    if st0.cancelled {
        stats.cancelled = true;
        return (accepted, stats);
    }
    if st0.budget_exhausted {
        stats.budget_exhausted = true;
        return (accepted, stats);
    }
    let Some(first) = first_opt else {
        return (accepted, stats);
    };

    let mut seen_timed: FastSet<TimedPathSig> = FastSet::default();
    let mut accepted_sigs: FastSet<PathSig> = FastSet::default();
    seen_timed.insert(timed_sig(&first));
    stats.candidates += 1;
    let first_allowed = path_filter.is_allowed(gv.graph(), &first.path);

    let mut settled: Vec<TemporalDeviation> = Vec::new();
    let mut pool: Vec<TemporalDeviation> =
        vec![TemporalDeviation { timed: first, dev_index: 0, allowed: first_allowed }];
    let mut banned_first_hops: Vec<(NodeId, EdgeTypeId, bool, Option<i64>)> = Vec::new();

    while accepted.len() < k && !pool.is_empty() && (stats.candidates as usize) <= max_candidates {
        if cancel.is_cancelled() {
            stats.cancelled = true;
            break;
        }
        let best = pop_cheapest_dev(&mut pool);
        let sig = path_sig(&best.timed.path);
        if best.allowed && accepted_sigs.insert(sig) {
            accepted.push(Ranked { path: best.timed.path.clone(), index: accepted.len() });
            if accepted.len() == k {
                break;
            }
        } else if !best.allowed {
            stats.rejected += 1;
        }

        let prev = &best.timed;
        let total_hops = prev.path.hops.len();
        let mut root_cost: f64 = (0..best.dev_index)
            .map(|idx| {
                hop_cost_exact(gv, &prev.path.hops[idx], prev.hop_timestamps[idx], idx == 0, idx + 1 == total_hops)
            })
            .sum();

        for i in best.dev_index..total_hops {
            if cancel.is_cancelled() {
                stats.cancelled = true;
                break;
            }
            if i > best.dev_index {
                let hop_idx = i - 1;
                root_cost += hop_cost_exact(
                    gv,
                    &prev.path.hops[hop_idx],
                    prev.hop_timestamps[hop_idx],
                    hop_idx == 0,
                    hop_idx + 1 == total_hops,
                );
            }
            if root_cost > cost_cap + COST_EPS {
                break;
            }
            let spur = prev.path.nodes[i];
            let banned_nodes = &prev.path.nodes[..i];
            let init_ts = if i == 0 { None } else { prev.hop_timestamps[i - 1] };
            banned_first_hops.clear();
            banned_first_hops.push((
                prev.path.nodes[i + 1],
                prev.path.hops[i].edge_type,
                prev.path.hops[i].forward,
                prev.hop_timestamps[i],
            ));
            for other in &settled {
                if shares_timed_root(&other.timed, prev, i) {
                    banned_first_hops.push((
                        other.timed.path.nodes[i + 1],
                        other.timed.path.hops[i].edge_type,
                        other.timed.path.hops[i].forward,
                        other.timed.hop_timestamps[i],
                    ));
                }
            }
            let rem_cap = (cost_cap - root_cost).max(0.0);
            let rem_hops = max_hops.saturating_sub(u8::try_from(i).unwrap_or(u8::MAX));
            if rem_hops == 0 {
                continue;
            }
            let (tail_opt, st) = pareto_shortest_path_masked(
                gv,
                spur,
                target,
                rem_cap,
                rem_hops,
                temporal,
                init_ts,
                banned_nodes,
                &banned_first_hops,
                i > 0,
                cancel,
            );
            stats.spur_searches += 1;
            stats.settled += st.settled;
            stats.relaxed += st.relaxed;
            if st.cancelled {
                stats.cancelled = true;
                break;
            }
            if st.budget_exhausted {
                stats.budget_exhausted = true;
                break;
            }
            let Some(tail) = tail_opt else {
                continue;
            };
            let candidate = splice_timed(prev, i, &tail, root_cost);
            if seen_timed.insert(timed_sig(&candidate)) {
                let allowed = path_filter.is_allowed(gv.graph(), &candidate.path);
                stats.candidates += 1;
                pool.push(TemporalDeviation { timed: candidate, dev_index: i, allowed });
            }
        }
        if stats.cancelled || stats.budget_exhausted {
            break;
        }
        settled.push(best);
    }

    stats.budget_exhausted |=
        !stats.cancelled && accepted.len() < k && !pool.is_empty() && (stats.candidates as usize) > max_candidates;
    (accepted, stats)
}

struct AstarState {
    est: f64,
    cost: f64,
    stage: u8,
    node: NodeId,
    last_ts: Option<i64>,
    label_id: u32,
}

impl PartialEq for AstarState {
    fn eq(&self, other: &Self) -> bool {
        self.est.to_bits() == other.est.to_bits()
            && self.cost.to_bits() == other.cost.to_bits()
            && self.stage == other.stage
            && self.node == other.node
            && self.label_id == other.label_id
    }
}

impl Eq for AstarState {}

impl PartialOrd for AstarState {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for AstarState {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .est
            .total_cmp(&self.est)
            .then_with(|| other.cost.total_cmp(&self.cost))
            .then_with(|| other.stage.cmp(&self.stage))
            .then_with(|| other.node.cmp(&self.node))
            .then_with(|| other.label_id.cmp(&self.label_id))
    }
}

type StageEdge = (NodeId, EdgeTypeId, bool, f64, Option<i64>);

/// Exact forward/backward stage-DAG lower bound + best-first A* simple-path extraction for
/// `max_gap` temporal windows, negative gaps, and [`HopTemplate`] queries.
#[expect(
    clippy::too_many_arguments,
    reason = "internal call passes explicit algorithmic parameters without wrapper allocation"
)]
fn guided_astar_k_paths<F: HopFilter, P: PathFilter + ?Sized>(
    gv: View<'_, F>,
    path_filter: &P,
    source: NodeId,
    target: NodeId,
    k: usize,
    cost_cap: f64,
    max_hops: u8,
    max_candidates: usize,
    temporal: TemporalBounds,
    hop_template: Option<&HopTemplate>,
    cancel: CancelToken<'_>,
) -> (Vec<Ranked>, YenStats) {
    guided_astar_k_paths_with_cap(
        gv,
        path_filter,
        source,
        target,
        k,
        cost_cap,
        max_hops,
        max_candidates,
        temporal,
        hop_template,
        cancel,
        DEFAULT_MAX_SLAB_ENTRIES,
    )
}

#[expect(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "hot-path algorithm keeps state and parameters flat to avoid indirection"
)]
fn guided_astar_k_paths_with_cap<F: HopFilter, P: PathFilter + ?Sized>(
    gv: View<'_, F>,
    path_filter: &P,
    source: NodeId,
    target: NodeId,
    k: usize,
    cost_cap: f64,
    max_hops: u8,
    max_candidates: usize,
    temporal: TemporalBounds,
    hop_template: Option<&HopTemplate>,
    cancel: CancelToken<'_>,
    max_slab_entries: usize,
) -> (Vec<Ranked>, YenStats) {
    let mut stats = YenStats { spur_searches: 1, ..YenStats::default() };
    let mut accepted: Vec<Ranked> = Vec::new();
    let exact_len = hop_template.map(|t| u8::try_from(t.len()).unwrap_or(u8::MAX));
    let total_stages = exact_len.unwrap_or(max_hops) as usize;
    if total_stages == 0 {
        return (accepted, stats);
    }

    // Phase 1: Forward walk lower-bound DP `fwd_min[stage][node]` and active edge list per stage.
    // Every legal simple path's edges MUST belong to `stage_edges[stage][u]`.
    let mut fwd_min: Vec<FastMap<NodeId, f64>> = (0..=total_stages).map(|_| FastMap::default()).collect();
    let mut stage_edges: Vec<FastMap<NodeId, Vec<StageEdge>>> = (0..total_stages).map(|_| FastMap::default()).collect();
    fwd_min[0].insert(source, 0.0);
    let has_cancel = cancel.is_enabled();
    let mut ops = 0u64;

    for s in 0..total_stages {
        if has_cancel && cancel.is_cancelled() {
            stats.cancelled = true;
            return (accepted, stats);
        }
        let stage_rule = hop_template.map(|t| t.stages[s]);
        let is_last_stage = s + 1 == total_stages;
        let active_u: Vec<(NodeId, f64)> = fwd_min[s].iter().map(|(&u, &c)| (u, c)).collect();
        for (u, du) in active_u {
            if s > 0 && (u == target || gv.is_hub(u)) {
                continue;
            }
            let u_is_source = s == 0;
            let mut edges_out: Vec<StageEdge> = Vec::new();
            let mut cancelled_inner = false;
            for_each_edge(
                gv,
                u,
                u_is_source,
                target,
                is_last_stage,
                stage_rule,
                temporal,
                None,
                |v, et, fwd, w, ts| {
                    if cancelled_inner {
                        return;
                    }
                    if has_cancel {
                        ops += 1;
                        if ops.trailing_zeros() >= 10 && cancel.is_cancelled() {
                            cancelled_inner = true;
                            return;
                        }
                    }
                    // For exact-length templates, target cannot be visited before the final stage.
                    if exact_len.is_some() && !is_last_stage && v == target {
                        return;
                    }
                    if v == source {
                        return;
                    }
                    let nc = du + w;
                    if nc > cost_cap + COST_EPS {
                        return;
                    }
                    stats.relaxed += 1;
                    let norm_ts = if temporal.is_active() { ts } else { None };
                    edges_out.push((v, et, fwd, w, norm_ts));
                },
            );
            if cancelled_inner {
                stats.cancelled = true;
                return (accepted, stats);
            }
            if !edges_out.is_empty() {
                // Deduplicate parallel edges with identical `(v, et, fwd, ts)` keeping min weight.
                edges_out.sort_by(|a, b| {
                    a.0.cmp(&b.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)).then(a.4.cmp(&b.4)).then(a.3.total_cmp(&b.3))
                });
                edges_out.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1 && a.2 == b.2 && a.4 == b.4);
                for &(v, _, _, w, _) in &edges_out {
                    let nc = du + w;
                    fwd_min[s + 1].entry(v).and_modify(|cur| *cur = cur.min(nc)).or_insert_with(|| {
                        stats.settled += 1;
                        nc
                    });
                }
                stage_edges[s].insert(u, edges_out);
            }
        }
    }

    // Phase 2: Backward admissible lower-bound DP `rem_h[stage][node]`.
    let mut rem_h: Vec<FastMap<NodeId, f64>> = (0..=total_stages).map(|_| FastMap::default()).collect();
    if fwd_min[total_stages].contains_key(&target) {
        rem_h[total_stages].insert(target, 0.0);
    }
    for s in (0..total_stages).rev() {
        if exact_len.is_none() && s > 0 && fwd_min[s].contains_key(&target) {
            rem_h[s].insert(target, 0.0);
        }
        for (&u, edges) in &stage_edges[s] {
            let mut best = rem_h[s].get(&u).copied().unwrap_or(f64::INFINITY);
            for &(v, _, _, w, _) in edges {
                if let Some(&h_v) = rem_h[s + 1].get(&v) {
                    best = best.min(w + h_v);
                }
            }
            if best.is_finite() {
                rem_h[s].insert(u, best);
            }
        }
    }

    let Some(&init_h) = rem_h[0].get(&source) else {
        return (accepted, stats);
    };
    if init_h > cost_cap + COST_EPS {
        return (accepted, stats);
    }

    // Phase 3: Best-first A* extraction of simple paths in strict non-decreasing cost order.
    let mut slab: Vec<SlabEntry> = Vec::with_capacity(128);
    slab.push(SlabEntry { node: source, parent: u32::MAX, cost: 0.0, last_ts: None, edge_type: 0, forward: true });

    let mut heap: BinaryHeap<AstarState> = BinaryHeap::new();
    heap.push(AstarState { est: init_h, cost: 0.0, stage: 0, node: source, last_ts: None, label_id: 0 });

    let mut accepted_sigs: FastSet<PathSig> = FastSet::default();
    let mut expansions = 0u64;

    'astar: while let Some(st) = heap.pop() {
        if has_cancel && expansions.trailing_zeros() >= 10 && cancel.is_cancelled() {
            stats.cancelled = true;
            return (accepted, stats);
        }
        if st.est > cost_cap + COST_EPS {
            break;
        }
        if expansions >= DEFAULT_ASTAR_EXPANSION_CAP {
            stats.budget_exhausted = true;
            break;
        }
        expansions += 1;

        let at_goal = st.node == target
            && match exact_len {
                Some(l) => st.stage == l,
                None => st.stage >= 1,
            };
        if at_goal {
            let timed = reconstruct_timed(&slab, st.label_id, st.cost);
            let sig = path_sig(&timed.path);
            if accepted_sigs.insert(sig) {
                if max_candidates > 0 && (stats.candidates as usize) >= max_candidates {
                    stats.budget_exhausted = true;
                    break;
                }
                stats.candidates += 1;
                if path_filter.is_allowed(gv.graph(), &timed.path) {
                    accepted.push(Ranked { path: timed.path, index: accepted.len() });
                    if accepted.len() == k {
                        break;
                    }
                } else {
                    stats.rejected += 1;
                }
            }
            continue;
        }

        let s = st.stage as usize;
        if s >= total_stages {
            continue;
        }
        let Some(edges) = stage_edges[s].get(&st.node) else {
            continue;
        };
        for &(v, et, fwd, w, ts) in edges {
            if !temporal.allows_transition(st.last_ts, ts) {
                continue;
            }
            let Some(&h_v) = rem_h[s + 1].get(&v) else {
                continue;
            };
            let nc = st.cost + w;
            let next_est = nc + h_v;
            if next_est > cost_cap + COST_EPS {
                continue;
            }
            if ancestor_contains(&slab, st.label_id, v) {
                continue;
            }
            stats.relaxed += 1;
            let Some(new_id) =
                u32::try_from(slab.len()).ok().filter(|&id| (id as usize) < max_slab_entries && id < u32::MAX)
            else {
                stats.budget_exhausted = true;
                break 'astar;
            };
            slab.push(SlabEntry { node: v, parent: st.label_id, cost: nc, last_ts: ts, edge_type: et, forward: fwd });
            heap.push(AstarState {
                est: next_est,
                cost: nc,
                stage: st.stage + 1,
                node: v,
                last_ts: ts,
                label_id: new_id,
            });
        }
    }

    (accepted, stats)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::{NoopPathFilter, build_csr_with_hot_cols};
    use crate::schema::{Direction, Schema};

    #[test]
    fn pareto_keeps_earlier_costlier_label_to_reach_later_hop() {
        // 0 -> 1 has two paths:
        //   direct 0 -> 1 (cost 1.0, ts=500) — cheap but arrives TOO LATE for 1 -> 2 (ts=200)!
        //   via 3: 0 -> 3 (cost 2.0, ts=100) -> 1 (cost 2.0, ts=150) — costlier (4.0) but arrives early enough for 1 -> 2 (ts=200)!
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let acc = s.add_label("Account", false).unwrap();
        let wire = s.add_edge_type("WIRE", 1.0, true).unwrap();

        let edges =
            vec![(0, 1, wire, Some(1.0)), (0, 3, wire, Some(2.0)), (3, 1, wire, Some(2.0)), (1, 2, wire, Some(1.0))];
        let ts = vec![500i64, 100, 150, 200];
        let g = build_csr_with_hot_cols(&s, 4, vec![acc; 4], &edges, None, Some(&ts), None, None, None);
        let view = g.view(s.all_edge_types_mask(), 100, Direction::Outgoing);

        let (p, _) = shortest_path(view, 0, 2, 20.0, 4, TemporalBounds::monotonic(), None, CancelToken::none());
        let path = p.expect("must find chronological path via 3");
        assert_eq!(path.nodes, vec![0, 3, 1, 2]);
        assert!((path.cost - 5.0).abs() < 1e-9);
    }

    #[test]
    fn hop_template_parse_and_stage_enforcement() {
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let person = s.add_label("Person", false).unwrap();
        let acc = s.add_label("Account", false).unwrap();
        let org = s.add_label("Org", false).unwrap();
        let owns = s.add_edge_type("OWNS", 1.0, true).unwrap();
        let wire = s.add_edge_type("WIRE", 1.0, true).unwrap();

        // 0(Person) -OWNS-> 1(Account) -WIRE-> 3(Account) (cost 4.0)
        // 0(Person) -OWNS-> 2(Org)     -WIRE-> 3(Account) (cost 2.0, wrong intermediate label!)
        let edges =
            vec![(0, 1, owns, Some(2.0)), (1, 3, wire, Some(2.0)), (0, 2, owns, Some(1.0)), (2, 3, wire, Some(1.0))];
        let g = build_csr_with_hot_cols(&s, 4, vec![person, acc, org, acc], &edges, None, None, None, None, None);
        let view = g.view(s.all_edge_types_mask(), 100, Direction::Outgoing);

        let tmpl = HopTemplate::parse(&s, "OWNS:Account,WIRE:Account").expect("parse template");
        assert_eq!(tmpl.len(), 2);

        let (p, _) = shortest_path(view, 0, 3, 20.0, 4, TemporalBounds::none(), Some(&tmpl), CancelToken::none());
        let path = p.expect("template path");
        assert_eq!(path.nodes, vec![0, 1, 3]);
        assert!((path.cost - 4.0).abs() < 1e-9);

        let (ys, _) = k_shortest_paths(
            view,
            &NoopPathFilter,
            0,
            3,
            5,
            20.0,
            4,
            50,
            TemporalBounds::none(),
            Some(&tmpl),
            CancelToken::none(),
        );
        assert_eq!(ys.len(), 1);
        assert_eq!(ys[0].path.nodes, vec![0, 1, 3]);
    }

    #[test]
    fn temporal_validate_rejects_monotonic_with_negative_max_gap_and_astar_honors_max_candidates() {
        struct RejectAll;
        impl crate::graph::PathFilter for RejectAll {
            fn reject_reason(&self, _g: &crate::graph::Graph, _p: &Path) -> Option<String> {
                Some("rejected".to_string())
            }
        }

        // Contradictory monotonic + negative max_gap must fail validation.
        let bad = TemporalBounds::monotonic().with_max_gap(-10);
        assert!(bad.validate().is_err());

        // Build 4 distinct 2-hop paths 0 -> {1,2,3,4} -> 5 with timestamps satisfying max_gap=50.
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let acc = s.add_label("Account", false).unwrap();
        let wire = s.add_edge_type("WIRE", 1.0, true).unwrap();
        let edges = vec![
            (0, 1, wire, Some(1.0)),
            (1, 5, wire, Some(1.0)),
            (0, 2, wire, Some(2.0)),
            (2, 5, wire, Some(2.0)),
            (0, 3, wire, Some(3.0)),
            (3, 5, wire, Some(3.0)),
            (0, 4, wire, Some(4.0)),
            (4, 5, wire, Some(4.0)),
        ];
        let ts = vec![100, 120, 100, 120, 100, 120, 100, 120];
        let g = build_csr_with_hot_cols(&s, 6, vec![acc; 6], &edges, None, Some(&ts), None, None, None);
        let view = g.view(s.all_edge_types_mask(), 100, Direction::Outgoing);

        // max_candidates = 2 with rejecting PathFilter must stop after 2 candidates and set budget_exhausted.
        let (paths, stats) = k_shortest_paths(
            view,
            &RejectAll,
            0,
            5,
            3,
            20.0,
            3,
            2,
            TemporalBounds::monotonic().with_max_gap(50),
            None,
            CancelToken::none(),
        );
        assert!(paths.is_empty());
        assert_eq!(stats.candidates, 2);
        assert_eq!(stats.rejected, 2);
        assert!(stats.budget_exhausted);

        // Also enforce max_candidates on HopTemplate queries.
        let tmpl = HopTemplate::parse(&s, "WIRE:Account,WIRE:Account").unwrap();
        let (paths2, stats2) = k_shortest_paths(
            view,
            &NoopPathFilter,
            0,
            5,
            4,
            20.0,
            3,
            2,
            TemporalBounds::none(),
            Some(&tmpl),
            CancelToken::none(),
        );
        assert_eq!(paths2.len(), 2);
        assert_eq!(stats2.candidates, 2);
        assert!(stats2.budget_exhausted);
    }

    #[test]
    fn temporal_slab_cap_sets_budget_exhausted_without_truncation() {
        let mut s = Schema::new(0.0);
        let acc = s.add_label("Account", false).unwrap();
        let wire = s.add_edge_type("WIRE", 1.0, true).unwrap();
        // 0 -> {1,2,3,4} -> 5 with distinct timestamps so multiple slab entries are created.
        let edges = vec![
            (0, 1, wire, Some(1.0)),
            (1, 5, wire, Some(1.0)),
            (0, 2, wire, Some(2.0)),
            (2, 5, wire, Some(2.0)),
            (0, 3, wire, Some(3.0)),
            (3, 5, wire, Some(3.0)),
            (0, 4, wire, Some(4.0)),
            (4, 5, wire, Some(4.0)),
        ];
        let ts = vec![100, 120, 100, 120, 100, 120, 100, 120];
        let g = build_csr_with_hot_cols(&s, 6, vec![acc; 6], &edges, None, Some(&ts), None, None, None);
        let view = g.view(s.all_edge_types_mask(), 100, Direction::Outgoing);

        // 1. Pareto DP hits slab cap of 3 cleanly and sets budget_exhausted.
        let (p_opt, p_stats) = pareto_shortest_path_masked_with_cap(
            view,
            0,
            5,
            20.0,
            3,
            TemporalBounds::monotonic(),
            None,
            &[],
            &[],
            false,
            CancelToken::none(),
            3,
        );
        assert!(p_opt.is_none());
        assert!(p_stats.budget_exhausted);
        assert!(!p_stats.cancelled);

        // 2. Guided A* hits slab cap of 3 cleanly and sets budget_exhausted.
        let (a_paths, a_stats) = guided_astar_k_paths_with_cap(
            view,
            &NoopPathFilter,
            0,
            5,
            2,
            20.0,
            3,
            50,
            TemporalBounds::monotonic().with_max_gap(50),
            None,
            CancelToken::none(),
            3,
        );
        assert!(a_paths.is_empty());
        assert!(a_stats.budget_exhausted);
        assert!(!a_stats.cancelled);
    }
}
