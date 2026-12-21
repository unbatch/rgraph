//! Ergonomic typed query builders over [`View`] and [`Searcher`].
//!
//! Instead of passing 8–10 positional parameters to low-level search functions, construct a
//! [`PairQuery`], [`YenQuery`], [`EnumerateQuery`], [`ExpandQuery`], [`ReachQuery`],
//! [`MeetQuery`], [`CyclesQuery`], or [`PprQuery`] with sensible defaults and chain only the
//! options you need.

use crate::analytics::{self, CyclesResult, MeetResult, PprResult, ReachResult};
use crate::enumerate::{self, Bounds, Enumerated};
use crate::expand::{self, Neighbourhood};
use crate::graph::{CancelToken, HopFilter, NodeId, NoopPathFilter, PathFilter, View};
use crate::search::{Mask, Path, Potential, SearchStats, Searcher};
use crate::temporal::{self, HopTemplate, TemporalBounds};
use crate::yen::{self, Ranked, YenStats};

/// Builder for a hop-constrained weighted shortest-path query (`source -> target`).
///
/// Automatically flips endpoints by degree when `view.is_reversible()` and builds an
/// admissible reverse A* [`Potential`] when `max_hops > 1` (configurable via [`Self::use_potential`]).
/// When [`TemporalBounds`] or a [`HopTemplate`] is attached, dispatches to [`temporal::shortest_path`].
#[derive(Debug, Clone, Copy)]
#[must_use = "queries are lazy and do nothing unless .run() is called"]
pub struct PairQuery<'a> {
    source: NodeId,
    target: NodeId,
    max_hops: u8,
    cost_cap: f64,
    use_potential: bool,
    temporal: TemporalBounds,
    hop_template: Option<&'a HopTemplate>,
    cancel: CancelToken<'a>,
}

impl<'a> PairQuery<'a> {
    pub const fn new(source: NodeId, target: NodeId) -> Self {
        Self {
            source,
            target,
            max_hops: 7,
            cost_cap: 18.0,
            use_potential: true,
            temporal: TemporalBounds::none(),
            hop_template: None,
            cancel: CancelToken::none(),
        }
    }

    pub const fn max_hops(mut self, hops: u8) -> Self {
        self.max_hops = hops;
        self
    }

    pub const fn cost_cap(mut self, cap: f64) -> Self {
        self.cost_cap = cap;
        self
    }

    pub const fn use_potential(mut self, enabled: bool) -> Self {
        self.use_potential = enabled;
        self
    }

    pub const fn temporal(mut self, bounds: TemporalBounds) -> Self {
        self.temporal = bounds;
        self
    }

    pub const fn hop_template(mut self, template: &'a HopTemplate) -> Self {
        self.hop_template = Some(template);
        self
    }

    pub const fn cancel(mut self, token: CancelToken<'a>) -> Self {
        self.cancel = token;
        self
    }

    /// Execute the pair query using reusable arena `searcher`.
    pub fn run<F: HopFilter>(self, searcher: &mut Searcher, view: View<'_, F>) -> (Option<Path>, SearchStats) {
        if (self.source as usize) >= view.node_count() || (self.target as usize) >= view.node_count() {
            return (None, SearchStats::default());
        }
        if self.temporal.is_active() || self.hop_template.is_some_and(|t| !t.is_empty()) {
            return temporal::shortest_path(
                view,
                self.source,
                self.target,
                self.cost_cap,
                self.max_hops,
                self.temporal,
                self.hop_template,
                self.cancel,
            );
        }
        if self.source == self.target {
            if !self.cost_cap.is_finite() || self.cost_cap < 0.0 {
                return (None, SearchStats::default());
            }
            if self.cancel.is_cancelled() {
                return (None, SearchStats { cancelled: true, ..SearchStats::default() });
            }
            return (
                Some(Path { nodes: vec![self.source], hops: Vec::new(), cost: 0.0 }),
                SearchStats { settled: 1, ..SearchStats::default() },
            );
        }
        let flipped = view.is_reversible() && view.degree(self.target) < view.degree(self.source);
        let (q_src, q_dst) = if flipped { (self.target, self.source) } else { (self.source, self.target) };

        let pot = if self.use_potential && self.max_hops > 1 {
            Potential::build_with_cancel(view, &[q_dst], self.cost_cap * 0.5, 65_536, 500_000, self.cancel)
        } else {
            None
        };
        let stats = searcher.run_to_with_cancel(
            view,
            q_src,
            q_dst,
            self.cost_cap,
            self.max_hops,
            Mask::default(),
            pot.as_ref(),
            self.cancel,
        );
        if stats.cancelled || stats.spilled_blocked {
            return (None, stats);
        }
        let path = searcher.path(view, q_dst).map(|p| if flipped { p.reversed() } else { p });
        (path, stats)
    }
}

/// Builder for Yen's *k*-shortest simple paths query.
#[derive(Debug, Clone, Copy)]
#[must_use = "queries are lazy and do nothing unless .run() is called"]
pub struct YenQuery<'a, P: PathFilter + ?Sized = NoopPathFilter> {
    source: NodeId,
    target: NodeId,
    k: usize,
    max_hops: u8,
    cost_cap: f64,
    max_candidates: usize,
    temporal: TemporalBounds,
    hop_template: Option<&'a HopTemplate>,
    filter: &'a P,
    cancel: CancelToken<'a>,
}

impl YenQuery<'_, NoopPathFilter> {
    pub const fn new(source: NodeId, target: NodeId, k: usize) -> Self {
        Self {
            source,
            target,
            k,
            max_hops: 7,
            cost_cap: 18.0,
            max_candidates: 100,
            temporal: TemporalBounds::none(),
            hop_template: None,
            filter: &NoopPathFilter,
            cancel: CancelToken::none(),
        }
    }
}

impl<'a, P: PathFilter + ?Sized> YenQuery<'a, P> {
    pub const fn max_hops(mut self, hops: u8) -> Self {
        self.max_hops = hops;
        self
    }

    pub const fn cost_cap(mut self, cap: f64) -> Self {
        self.cost_cap = cap;
        self
    }

    pub const fn max_candidates(mut self, limit: usize) -> Self {
        self.max_candidates = limit;
        self
    }

    pub const fn temporal(mut self, bounds: TemporalBounds) -> Self {
        self.temporal = bounds;
        self
    }

    pub const fn hop_template(mut self, template: &'a HopTemplate) -> Self {
        self.hop_template = Some(template);
        self
    }

    pub const fn cancel(mut self, token: CancelToken<'a>) -> Self {
        self.cancel = token;
        self
    }

    pub const fn path_filter<Q: PathFilter + ?Sized>(self, filter: &'a Q) -> YenQuery<'a, Q> {
        YenQuery {
            source: self.source,
            target: self.target,
            k: self.k,
            max_hops: self.max_hops,
            cost_cap: self.cost_cap,
            max_candidates: self.max_candidates,
            temporal: self.temporal,
            hop_template: self.hop_template,
            filter,
            cancel: self.cancel,
        }
    }

    /// Execute Yen's *k*-shortest simple paths using reusable arena `searcher`.
    pub fn run<F: HopFilter>(self, searcher: &mut Searcher, view: View<'_, F>) -> (Vec<Ranked>, YenStats) {
        if self.temporal.is_active() || self.hop_template.is_some_and(|t| !t.is_empty()) {
            return temporal::k_shortest_paths(
                view,
                self.filter,
                self.source,
                self.target,
                self.k,
                self.cost_cap,
                self.max_hops,
                self.max_candidates,
                self.temporal,
                self.hop_template,
                self.cancel,
            );
        }
        yen::run_with_cancel(
            searcher,
            view,
            self.filter,
            self.source,
            self.target,
            self.k,
            self.cost_cap,
            self.max_hops,
            self.max_candidates,
            self.cancel,
        )
    }
}

/// Builder for hop-bounded path enumeration (`shortest_only` or `[min_hops..=max_hops]` pattern).
#[derive(Debug, Clone, Copy)]
#[must_use = "queries are lazy and do nothing unless .run() is called"]
pub struct EnumerateQuery<'a, P: PathFilter + ?Sized = NoopPathFilter> {
    source: NodeId,
    target: NodeId,
    bounds: Bounds,
    filter: &'a P,
    cancel: CancelToken<'a>,
}

impl EnumerateQuery<'_, NoopPathFilter> {
    pub const fn new(source: NodeId, target: NodeId) -> Self {
        Self {
            source,
            target,
            bounds: Bounds { min_hops: 1, max_hops: 5, limit: 50, shortest_only: true, budget: 0 },
            filter: &NoopPathFilter,
            cancel: CancelToken::none(),
        }
    }
}

impl<'a, P: PathFilter + ?Sized> EnumerateQuery<'a, P> {
    pub const fn min_hops(mut self, hops: u8) -> Self {
        self.bounds.min_hops = hops;
        self
    }

    pub const fn max_hops(mut self, hops: u8) -> Self {
        self.bounds.max_hops = hops;
        self
    }

    pub const fn limit(mut self, limit: usize) -> Self {
        self.bounds.limit = limit;
        self
    }

    pub const fn shortest_only(mut self, shortest: bool) -> Self {
        self.bounds.shortest_only = shortest;
        self
    }

    pub const fn budget(mut self, budget: u64) -> Self {
        self.bounds.budget = budget;
        self
    }

    pub const fn cancel(mut self, token: CancelToken<'a>) -> Self {
        self.cancel = token;
        self
    }

    pub const fn path_filter<Q: PathFilter + ?Sized>(self, filter: &'a Q) -> EnumerateQuery<'a, Q> {
        EnumerateQuery { source: self.source, target: self.target, bounds: self.bounds, filter, cancel: self.cancel }
    }

    /// Execute the path enumeration query.
    #[must_use]
    pub fn run<F: HopFilter>(self, view: View<'_, F>) -> Enumerated {
        enumerate::enumerate_with_cancel(view, self.filter, self.source, self.target, self.bounds, self.cancel)
    }
}

/// Builder for deterministic *k*-hop induced neighbourhood expansion.
#[derive(Debug, Clone, Copy)]
#[must_use = "queries are lazy and do nothing unless .run() is called"]
pub struct ExpandQuery<'a> {
    source: NodeId,
    depth: u8,
    limit: usize,
    cancel: CancelToken<'a>,
}

impl<'a> ExpandQuery<'a> {
    pub const fn new(source: NodeId) -> Self {
        Self { source, depth: 2, limit: 200, cancel: CancelToken::none() }
    }

    pub const fn depth(mut self, depth: u8) -> Self {
        self.depth = depth;
        self
    }

    pub const fn limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    pub const fn cancel(mut self, token: CancelToken<'a>) -> Self {
        self.cancel = token;
        self
    }

    /// Execute the induced neighbourhood expansion.
    #[must_use]
    pub fn run<F: HopFilter>(self, view: View<'_, F>) -> Neighbourhood {
        expand::neighbourhood_with_cancel(view, self.source, self.depth, self.limit, self.cancel)
    }
}

/// Builder for bounded single-source shortest-path reachability (`analytics::reach`).
#[derive(Debug, Clone, Copy)]
#[must_use = "queries are lazy and do nothing unless .run() is called"]
pub struct ReachQuery<'a> {
    source: NodeId,
    max_hops: u8,
    cost_cap: f64,
    limit: usize,
    cancel: CancelToken<'a>,
}

impl<'a> ReachQuery<'a> {
    pub const fn new(source: NodeId) -> Self {
        Self { source, max_hops: 7, cost_cap: 18.0, limit: 200, cancel: CancelToken::none() }
    }

    pub const fn max_hops(mut self, hops: u8) -> Self {
        self.max_hops = hops;
        self
    }

    pub const fn cost_cap(mut self, cap: f64) -> Self {
        self.cost_cap = cap;
        self
    }

    pub const fn limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    pub const fn cancel(mut self, token: CancelToken<'a>) -> Self {
        self.cancel = token;
        self
    }

    /// Execute the reachability query using reusable arena `searcher`.
    pub fn run<F: HopFilter>(self, searcher: &mut Searcher, view: View<'_, F>) -> ReachResult {
        analytics::reach(searcher, view, self.source, self.max_hops, self.cost_cap, self.limit, self.cancel)
    }
}

/// Builder for multi-source bridge / meeting-point discovery (`analytics::meet`).
#[derive(Debug, Clone, Copy)]
#[must_use = "queries are lazy and do nothing unless .run() is called"]
pub struct MeetQuery<'a> {
    seeds: &'a [NodeId],
    max_hops: u8,
    cost_cap: f64,
    min_seeds: usize,
    limit: usize,
    cancel: CancelToken<'a>,
}

impl<'a> MeetQuery<'a> {
    pub const fn new(seeds: &'a [NodeId]) -> Self {
        Self { seeds, max_hops: 7, cost_cap: 18.0, min_seeds: 2, limit: 100, cancel: CancelToken::none() }
    }

    pub const fn max_hops(mut self, hops: u8) -> Self {
        self.max_hops = hops;
        self
    }

    pub const fn cost_cap(mut self, cap: f64) -> Self {
        self.cost_cap = cap;
        self
    }

    pub const fn min_seeds(mut self, min_seeds: usize) -> Self {
        self.min_seeds = min_seeds;
        self
    }

    pub const fn limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    pub const fn cancel(mut self, token: CancelToken<'a>) -> Self {
        self.cancel = token;
        self
    }

    /// Execute the multi-source bridge query using reusable arena `searcher`.
    pub fn run<F: HopFilter>(self, searcher: &mut Searcher, view: View<'_, F>) -> MeetResult {
        analytics::meet(
            searcher,
            view,
            self.seeds,
            self.max_hops,
            self.cost_cap,
            self.min_seeds,
            self.limit,
            self.cancel,
        )
    }
}

/// Builder for bounded simple cycle detection (`analytics::cycles` / `analytics::cycles_temporal`).
#[derive(Debug, Clone, Copy)]
#[must_use = "queries are lazy and do nothing unless .run() is called"]
pub struct CyclesQuery<'a> {
    seed: NodeId,
    min_hops: u8,
    max_hops: u8,
    cost_cap: f64,
    limit: usize,
    budget: u64,
    temporal: TemporalBounds,
    cancel: CancelToken<'a>,
}

impl<'a> CyclesQuery<'a> {
    pub const fn new(seed: NodeId) -> Self {
        Self {
            seed,
            min_hops: 2,
            max_hops: 6,
            cost_cap: 18.0,
            limit: 50,
            budget: 0,
            temporal: TemporalBounds::none(),
            cancel: CancelToken::none(),
        }
    }

    pub const fn min_hops(mut self, hops: u8) -> Self {
        self.min_hops = hops;
        self
    }

    pub const fn max_hops(mut self, hops: u8) -> Self {
        self.max_hops = hops;
        self
    }

    pub const fn cost_cap(mut self, cap: f64) -> Self {
        self.cost_cap = cap;
        self
    }

    pub const fn limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    pub const fn budget(mut self, budget: u64) -> Self {
        self.budget = budget;
        self
    }

    pub const fn temporal(mut self, bounds: TemporalBounds) -> Self {
        self.temporal = bounds;
        self
    }

    pub const fn cancel(mut self, token: CancelToken<'a>) -> Self {
        self.cancel = token;
        self
    }

    /// Execute the bounded simple cycle search.
    #[must_use]
    pub fn run<F: HopFilter>(self, view: View<'_, F>) -> CyclesResult {
        let temporal = self.temporal.is_active().then_some(&self.temporal);
        analytics::cycles_temporal(
            view,
            self.seed,
            self.min_hops,
            self.max_hops,
            self.cost_cap,
            self.limit,
            self.budget,
            temporal,
            self.cancel,
        )
    }
}

/// Builder for Local Push Personalized `PageRank` (`analytics::ppr`).
#[derive(Debug, Clone, Copy)]
#[must_use = "queries are lazy and do nothing unless .run() is called"]
pub struct PprQuery<'a> {
    seeds: &'a [NodeId],
    alpha: f64,
    eps: f64,
    max_pushes: usize,
    limit: usize,
    cancel: CancelToken<'a>,
}

impl<'a> PprQuery<'a> {
    pub const fn new(seeds: &'a [NodeId]) -> Self {
        Self { seeds, alpha: 0.15, eps: 1e-4, max_pushes: 200_000, limit: 50, cancel: CancelToken::none() }
    }

    pub const fn alpha(mut self, alpha: f64) -> Self {
        self.alpha = alpha;
        self
    }

    pub const fn eps(mut self, eps: f64) -> Self {
        self.eps = eps;
        self
    }

    pub const fn max_pushes(mut self, max_pushes: usize) -> Self {
        self.max_pushes = max_pushes;
        self
    }

    pub const fn limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    pub const fn cancel(mut self, token: CancelToken<'a>) -> Self {
        self.cancel = token;
        self
    }

    /// Execute Local Push Personalized `PageRank`.
    #[must_use]
    pub fn run<F: HopFilter>(self, view: View<'_, F>) -> PprResult {
        analytics::ppr(view, self.seeds, self.alpha, self.eps, self.max_pushes, self.limit, self.cancel)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::build_csr;
    use crate::schema::{Direction, Schema};

    #[test]
    #[expect(clippy::many_single_char_names, reason = "concise graph query test bindings (s, e, g, p, r, m, c)")]
    fn query_builders_run_cleanly() {
        let mut s = Schema::new(0.0);
        let person = s.add_label("Person", false).unwrap();
        let company = s.add_label("Company", false).unwrap();
        let addr = s.add_label("Address", false).unwrap();
        let e = s.add_edge_type("LINK", 1.0, false).unwrap();
        // 0(Person) -- 1(Company) -- 3(Person)
        // 0(Person) -- 2(Address) -- 3(Person)
        let g = build_csr(
            &s,
            4,
            vec![person, company, addr, person],
            &[(0, 1, e, None), (1, 3, e, None), (0, 2, e, None), (2, 3, e, None)],
            None,
        );
        let view = g.view(s.all_edge_types_mask(), 100, Direction::Undirected);
        let mut sc = Searcher::new(g.node_count());

        let (p, _) = PairQuery::new(0, 3).max_hops(4).cost_cap(10.0).run(&mut sc, view);
        assert_eq!(p.unwrap().hops.len(), 2);

        let (ys, _) = YenQuery::new(0, 3, 2).max_hops(4).cost_cap(10.0).run(&mut sc, view);
        assert_eq!(ys.len(), 2);

        let en = EnumerateQuery::new(0, 3).max_hops(4).shortest_only(true).limit(10).run(view);
        assert_eq!(en.paths.len(), 2);

        let ex = ExpandQuery::new(0).depth(2).limit(10).run(view);
        assert_eq!(ex.nodes.len(), 4);

        let r = ReachQuery::new(0).max_hops(2).cost_cap(10.0).limit(10).run(&mut sc, view);
        assert_eq!(r.entries.len(), 3);

        let m = MeetQuery::new(&[0, 3]).max_hops(2).cost_cap(10.0).min_seeds(2).limit(10).run(&mut sc, view);
        assert_eq!(m.bridges.len(), 2);

        let c = CyclesQuery::new(0).min_hops(3).max_hops(4).cost_cap(10.0).limit(10).run(view);
        assert_ne!(c.cycles, Vec::new());

        let ppr_res = PprQuery::new(&[0]).alpha(0.15).eps(1e-4).limit(10).run(view);
        assert_ne!(ppr_res.scores, Vec::new());

        // Label filter: allow only Company intermediaries (excludes Address node 2).
        let mut only_co = [0u64; 4];
        only_co[(company >> 6) as usize] |= 1u64 << (company & 63);
        let filtered_view = view.with_allowed_labels(only_co);

        let (pf, _) = PairQuery::new(0, 3).max_hops(4).cost_cap(10.0).run(&mut sc, filtered_view);
        assert_eq!(pf.unwrap().nodes, vec![0, 1, 3]);

        let (yf, _) = YenQuery::new(0, 3, 5).max_hops(4).cost_cap(10.0).run(&mut sc, filtered_view);
        assert_eq!(yf.len(), 1);
        assert_eq!(yf[0].path.nodes, vec![0, 1, 3]);

        let ef = EnumerateQuery::new(0, 3).max_hops(4).shortest_only(true).limit(10).run(filtered_view);
        assert_eq!(ef.paths.len(), 1);
        assert_eq!(ef.paths[0].nodes, vec![0, 1, 3]);

        let rf = ReachQuery::new(0).max_hops(2).cost_cap(10.0).limit(10).run(&mut sc, filtered_view);
        assert_eq!(rf.entries.iter().map(|x| x.node).collect::<Vec<_>>(), vec![1]);

        let mf = MeetQuery::new(&[0, 3]).max_hops(2).cost_cap(10.0).min_seeds(2).limit(10).run(&mut sc, filtered_view);
        assert_eq!(mf.bridges.len(), 1);
        assert_eq!(mf.bridges[0].node, 1);

        let exf = ExpandQuery::new(0).depth(2).limit(10).run(filtered_view);
        assert_eq!(exf.nodes, vec![0, 1]);
    }

    #[test]
    fn pair_query_rejects_oob_endpoints_and_aborts_on_spilled_blocked() {
        let mut schema = Schema::new(0.0);
        let lbl = schema.add_label("N", false).unwrap();
        let et = schema.add_edge_type("E", 1.0, false).unwrap();
        let n = 40u32;
        let mut edges: Vec<_> = (0..n - 1).map(|u| (u, u + 1, et, None)).collect();
        // Expensive shortcut 0 -> 39 (cost 35.0) + cheaper 2-hop? Actually 0->39 (weight 100) vs chain (cost 39).
        edges.push((0, 39, et, Some(35.0)));
        let g = build_csr(&schema, n as usize, vec![lbl; n as usize], &edges, None);
        let view = g.view(schema.all_edge_types_mask(), 1000, Direction::Undirected);
        let mut sc = Searcher::new(n as usize);

        // OOB source, OOB target, and equal OOB endpoints must return (None, default) without panicking.
        let (p1, st1) = PairQuery::new(999, 0).run(&mut sc, view);
        assert!(p1.is_none());
        assert_eq!(st1, SearchStats::default());
        let (p2, st2) = PairQuery::new(0, 999).run(&mut sc, view);
        assert!(p2.is_none());
        assert_eq!(st2, SearchStats::default());
        let (p3, st3) = PairQuery::new(999, 999).run(&mut sc, view);
        assert!(p3.is_none());
        assert_eq!(st3, SearchStats::default());

        // Sparse-only mode hitting spilled_blocked must return None rather than a suboptimal path.
        sc.set_allow_dense_spill(false);
        sc.set_sparse_max_cap(16);
        let (p_blocked, st_blocked) =
            PairQuery::new(0, 39).max_hops(40).cost_cap(50.0).use_potential(false).run(&mut sc, view);
        assert!(st_blocked.spilled_blocked);
        assert!(p_blocked.is_none());
    }

    #[test]
    fn cycles_query_builder_supports_temporal_bounds() {
        use crate::graph::build_csr_with_hot_cols;

        let mut s = Schema::new(0.0);
        let acc = s.add_label("Account", false).unwrap();
        let wire = s.add_edge_type("WIRE", 1.0, true).unwrap();
        let edges = [
            (0, 1, wire, None),
            (1, 2, wire, None),
            (2, 0, wire, None),
            (0, 3, wire, None),
            (3, 4, wire, None),
            (4, 0, wire, None),
        ];
        let ts = [10, 20, 30, 10, 30, 20];
        let g = build_csr_with_hot_cols(&s, 5, vec![acc; 5], &edges, None, Some(&ts), None, None, None);
        let view = g.view(s.all_edge_types_mask(), 100, Direction::Outgoing);

        let res = CyclesQuery::new(0)
            .min_hops(2)
            .max_hops(4)
            .cost_cap(10.0)
            .temporal(TemporalBounds::monotonic().with_max_gap(15))
            .run(view);
        assert_eq!(res.cycles.len(), 1);
        assert_eq!(res.cycles[0].nodes, vec![0, 1, 2, 0]);
    }
}
