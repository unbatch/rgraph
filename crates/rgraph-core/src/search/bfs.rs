use std::hash::BuildHasher;

use super::arena::{PAGE_MASK, PAGE_SHIFT, SparseSlot};
use super::potential::TypeThresholds;
use super::{EMPTY_SLOT, Mask, Potential, SPARSE_INIT_CAP, SearchStats, Searcher, Terminals, cost_eps, sparse_hash};
use crate::csr_codec::{self, RowRuns};
use crate::graph::{CancelToken, CsrStorage, FORWARD, Graph, HopFilter, HopRules, NodeId, TYPE_MASK, View, arc_code};
use crate::schema::MAX_EDGE_TYPES;

/// Read-only context hoisted once per search for [`Searcher::relax_row_fast`].
#[expect(
    clippy::struct_excessive_bools,
    reason = "hoisted search loop feature flags avoid repeated branch checks per arc"
)]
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

impl Searcher {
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
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
    )]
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
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
    )]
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

    #[expect(
        clippy::too_many_lines,
        reason = "multi-step routine kept inline for sequential readability and performance"
    )]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
    )]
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
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "CSR arc offsets are validated <= usize::MAX at snapshot load"
                )]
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
    #[expect(
        clippy::too_many_lines,
        clippy::too_many_arguments,
        reason = "hot-path algorithm keeps state and parameters flat to avoid indirection"
    )]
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
                    let t_u8 = u8::try_from(m.trailing_zeros()).unwrap_or(0);
                    let t = usize::from(t_u8);
                    m &= m - 1;
                    let code = arc_code(t_u8, is_fwd != 0);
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
                    let (type_limited, lim) = if is_fwd != 0
                        && (limited_mask & bit) != 0
                        && let Some(r) = rules
                    {
                        (true, r.limit[t])
                    } else {
                        (false, u32::MAX)
                    };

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
                if is_fwd != 0
                    && (limited_mask & bit) != 0
                    && let Some(r) = rules
                {
                    let v_deg = if v_deg_cached == u32::MAX { g.degree(v) } else { v_deg_cached };
                    if v_deg > r.limit[t] {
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
    #[expect(
        clippy::too_many_lines,
        clippy::too_many_arguments,
        reason = "hot-path algorithm keeps state and parameters flat to avoid indirection"
    )]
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
            let (type_limited, lim) = if is_fwd != 0
                && (limited_mask & bit) != 0
                && let Some(r) = rules
            {
                (true, r.limit[t])
            } else {
                (false, u32::MAX)
            };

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

    #[expect(
        clippy::too_many_lines,
        reason = "multi-step routine kept inline for sequential readability and performance"
    )]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
    )]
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
                        #[expect(
                            clippy::cast_possible_truncation,
                            reason = "CSR arc offsets are validated <= usize::MAX at snapshot load"
                        )]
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
}
