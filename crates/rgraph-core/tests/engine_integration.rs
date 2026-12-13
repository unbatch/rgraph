//! End-to-end integration tests for the `rgraph` core engine.

use std::collections::BTreeMap;
use std::fs;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use rgraph_core::attrs::{AttrValue, EdgeAttrs, EdgeAttrsBuilder, NodeAttrsBuilder};
use rgraph_core::components;
use rgraph_core::enumerate::{self, Bounds};
use rgraph_core::expand;
use rgraph_core::graph::{CancelToken, Graph, HopFilter, HopRules, NodeId, NoopPathFilter, PathFilter, build_csr};
use rgraph_core::ingest::{CsvImportConfig, SynthConfig, generate_synthetic, import_csv, import_jsonl};
use rgraph_core::pack::{inspect_snapshot, open_snapshot_verified, write_snapshot};
use rgraph_core::schema::{Direction, EdgeTypeId, Profile, Schema};
use rgraph_core::search::{Mask, Path, Potential, Searcher};
use rgraph_core::snapshot::{Provenance, Snapshot};
use rgraph_core::yen;

#[test]
fn supports_all_64_edge_types_end_to_end() {
    let mut schema = Schema::new(0.0);
    schema.tie_break_eps = 1e-6;
    let lbl = schema.add_label("Entity", false).unwrap();
    for i in 0..64 {
        schema.add_edge_type(format!("E{i}"), 1.0, false).unwrap();
    }
    // Chain using edge types 0, 31, 62, 63 (testing high bits of u64 mask).
    let edges = vec![(0, 1, 0, None), (1, 2, 31, None), (2, 3, 62, None), (3, 4, 63, None)];
    let g = build_csr(&schema, 5, vec![lbl; 5], &edges, None);

    let full_mask = schema.all_edge_types_mask();
    assert_eq!(full_mask, u64::MAX);
    let view = g.view(full_mask, 1000, Direction::Undirected);
    let mut sc = Searcher::new(g.node_count());
    sc.run_to(view, 0, 4, 20.0, 5, Mask::default());
    let path = sc.path(view, 4).expect("path across high edge-type bits");
    assert_eq!(path.nodes, vec![0, 1, 2, 3, 4]);
    assert_eq!(path.hops.iter().map(|h| h.edge_type).collect::<Vec<_>>(), vec![0, 31, 62, 63]);

    // Clearing bit 63 must break connectivity to node 4.
    let no_63 = g.view(full_mask & !(1u64 << 63), 1000, Direction::Undirected);
    sc.run_to(no_63, 0, 4, 20.0, 5, Mask::default());
    assert!(sc.cost(4).is_none());
}

#[test]
fn sparse_and_dense_arenas_produce_identical_results() {
    let snap = generate_synthetic(&SynthConfig {
        node_count: 1500,
        avg_degree: 6.0,
        hub_count: 5,
        seed: 99,
        include_attrs: false,
        dataset: "parity".into(),
        schema: None,
    });
    let profile = snap.schema.default_profile();
    let rules = snap.profile_rules(&profile);
    let view = snap.view_with_rules(&profile, &rules);

    let mut sparse = Searcher::new(snap.graph.node_count());
    let mut dense = Searcher::new(snap.graph.node_count());
    dense.set_sparse_max_cap(0);

    for i in 0..30u32 {
        let a = (i * 47) % 1500;
        let b = (i * 89 + 13) % 1500;
        let pot = Potential::build(view, &[b], 9.0, 4096, 50_000);
        sparse.run_to_with_cancel(view, a, b, 18.0, 6, Mask::default(), pot.as_ref(), CancelToken::none());
        dense.run_to_with_cancel(view, a, b, 18.0, 6, Mask::default(), pot.as_ref(), CancelToken::none());

        let ps = sparse.path(view, b);
        let pd = dense.path(view, b);
        assert_eq!(ps.is_some(), pd.is_some(), "mismatch on pair ({a}, {b})");
        if let (Some(ps), Some(pd)) = (ps, pd) {
            assert!((ps.cost - pd.cost).abs() < 1e-9, "cost mismatch on ({a}, {b})");
            assert_eq!(ps.nodes, pd.nodes, "nodes mismatch on ({a}, {b})");
        }
    }
}

#[derive(Clone, Copy)]
struct MinAmountHopFilter<'a> {
    attrs: &'a EdgeAttrs,
    min_amount: i64,
}

impl HopFilter for MinAmountHopFilter<'_> {
    fn allow_hop(
        &self,
        _graph: &Graph,
        u: NodeId,
        v: NodeId,
        _arc: usize,
        edge_type: EdgeTypeId,
        _forward: bool,
    ) -> bool {
        match self.attrs.get(u, v, edge_type, "amount") {
            Some(AttrValue::Int(amt)) => amt >= self.min_amount,
            _ => true,
        }
    }
}

struct FirstHopMustBeType(EdgeTypeId);

impl PathFilter for FirstHopMustBeType {
    fn reject_reason(&self, _graph: &Graph, path: &Path) -> Option<String> {
        if path.hops.first().is_some_and(|h| h.edge_type == self.0) {
            None
        } else {
            Some("wrong first hop type".into())
        }
    }

    // Intentionally asymmetric! Yen MUST NOT swap source & target.
    fn is_symmetric(&self) -> bool {
        false
    }
}

#[test]
fn pluggable_hop_filter_and_asymmetric_path_filter() {
    let mut s = Schema::new(0.0);
    s.tie_break_eps = 0.0;
    let l = s.add_label("Account", false).unwrap();
    let e_wire = s.add_edge_type("WIRE", 1.0, false).unwrap();
    let e_cash = s.add_edge_type("CASH", 1.5, false).unwrap();

    // Two routes 0 -> 3:
    //   0 -[WIRE, amount=50]-> 1 -[WIRE, amount=500]-> 3  (blocked by MinAmountHopFilter(100))
    //   0 -[CASH, amount=500]-> 2 -[WIRE, amount=500]-> 3 (allowed by HopFilter, starts with CASH)
    //   0 -[WIRE, amount=500]-> 4 -[CASH, amount=500]-> 3 (allowed by HopFilter, starts with WIRE)
    // Also give node 0 higher degree (extra stubs 5, 6, 7) so Yen would swap endpoints if it ignored is_symmetric=false.
    let g = build_csr(
        &s,
        8,
        vec![l; 8],
        &[
            (0, 1, e_wire, Some(0.2)),
            (1, 3, e_wire, Some(0.2)),
            (0, 2, e_cash, Some(0.5)),
            (2, 3, e_wire, Some(0.5)),
            (0, 4, e_wire, Some(1.0)),
            (4, 3, e_cash, Some(1.0)),
            (0, 5, e_wire, Some(1.0)),
            (0, 6, e_wire, Some(1.0)),
            (0, 7, e_wire, Some(1.0)),
        ],
        None,
    );
    let mut eb = EdgeAttrsBuilder::new();
    eb.push(0, 1, e_wire, "amount", &AttrValue::Int(50));
    eb.push(1, 3, e_wire, "amount", &AttrValue::Int(500));
    eb.push(0, 2, e_cash, "amount", &AttrValue::Int(500));
    eb.push(2, 3, e_wire, "amount", &AttrValue::Int(500));
    eb.push(0, 4, e_wire, "amount", &AttrValue::Int(500));
    eb.push(4, 3, e_cash, "amount", &AttrValue::Int(500));
    let edge_attrs = eb.finish();

    let hop_filter = MinAmountHopFilter { attrs: &edge_attrs, min_amount: 100 };
    let view = g.view(s.all_edge_types_mask(), 1000, Direction::Undirected).with_filter(hop_filter);

    let mut sc = Searcher::new(g.node_count());
    let (paths, stats) = yen::run(&mut sc, view, &FirstHopMustBeType(e_wire), 0, 3, 2, 20.0, 4, 20);
    // 0-1-3 blocked by HopFilter; 0-2-3 rejected by asymmetric PathFilter (first hop is CASH, not WIRE);
    // 0-4-3 accepted!
    assert_eq!(paths.len(), 1);
    assert_eq!(paths[0].path.nodes, vec![0, 4, 3]);
    assert_eq!(stats.rejected, 1);

    // Enumeration with the same HopFilter + PathFilter.
    let en = enumerate::enumerate(
        view,
        &FirstHopMustBeType(e_wire),
        0,
        3,
        Bounds { min_hops: 1, max_hops: 4, limit: 10, shortest_only: true, budget: 0 },
    );
    assert_eq!(en.paths.len(), 1);
    assert_eq!(en.paths[0].nodes, vec![0, 4, 3]);
}

#[test]
fn mass_limits_and_endpoint_exemption() {
    let mut s = Schema::new(0.0);
    let l_p = s.add_label("Person", false).unwrap();
    let l_ph = s.add_label("Phone", false).unwrap();
    let e_ph = s.add_edge_type("HAS_PHONE", 1.0, true).unwrap();

    // Person 0 -> Phone 1 (degree=20) <- Person 2
    let g = build_csr(&s, 3, vec![l_p, l_ph, l_p], &[(0, 1, e_ph, None), (2, 1, e_ph, None)], Some(vec![1, 20, 1]));
    let mut limits = BTreeMap::new();
    limits.insert(e_ph, 5);
    let prof = Profile {
        name: "strict".into(),
        allowed_types: s.all_edge_types_mask(),
        direction: Direction::Undirected,
        hub_threshold: 1000,
        max_hops: 4,
        default_cost_cap: 10.0,
        exempt_endpoints: true,
        mass_limits: limits,
    };
    let rules = HopRules::from_profile(&prof);
    let view = g.view_for(&prof).with_rules(&rules);

    let mut sc = Searcher::new(3);
    // 0 -> 2 through mass phone 1 is blocked (degree 20 > 5).
    sc.run_to(view, 0, 2, 10.0, 4, Mask::default());
    assert!(sc.cost(2).is_none());

    // Querying directly to Phone 1 (target endpoint) is allowed because exempt_endpoints = true!
    sc.run_to(view, 0, 1, 10.0, 4, Mask::default());
    assert!(sc.cost(1).is_some());
}

#[test]
fn deadline_and_flag_cancellation_across_algorithms() {
    let snap = generate_synthetic(&SynthConfig {
        node_count: 400,
        avg_degree: 6.0,
        hub_count: 2,
        seed: 7,
        include_attrs: false,
        dataset: "cancel".into(),
        schema: None,
    });
    let prof = snap.schema.default_profile();
    let view = snap.graph.view_for(&prof);

    let expired = Instant::now().checked_sub(Duration::from_secs(1)).unwrap_or_else(Instant::now);
    let dl_token = CancelToken::none().with_deadline(expired);
    let flag = AtomicBool::new(true);
    let flag_token = CancelToken::from_flag(&flag);

    let mut sc = Searcher::new(snap.graph.node_count());
    let s1 = sc.run_to_with_cancel(view, 0, 200, 18.0, 6, Mask::default(), None, dl_token);
    assert!(s1.cancelled);

    let (_, ystats) = yen::run_with_cancel(&mut sc, view, &NoopPathFilter, 0, 200, 3, 18.0, 6, 20, flag_token);
    assert!(ystats.cancelled);

    let e1 = enumerate::enumerate_with_cancel(
        view,
        &NoopPathFilter,
        0,
        200,
        Bounds { min_hops: 1, max_hops: 5, limit: 10, shortest_only: true, budget: 0 },
        flag_token,
    );
    assert!(e1.cancelled);

    let n1 = expand::neighbourhood_with_cancel(view, 0, 3, 100, flag_token);
    assert!(n1.cancelled);
}

#[test]
fn csv_jsonl_pack_mmap_components_roundtrip() {
    let dir = std::env::temp_dir().join(format!("rgraph_int_roundtrip_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    let nodes_csv = dir.join("nodes.csv");
    let edges_csv = dir.join("edges.csv");
    fs::write(
        &nodes_csv,
        "key,label,name,tier\n\
         u1,Person,Alice,1\n\
         u2,Person,Bob,2\n\
         c1,Org,Beta LLC,3\n\
         iso,Org,Lonely Inc,1\n",
    )
    .unwrap();
    fs::write(
        &edges_csv,
        "src,dst,type,weight,since\n\
         u1,u2,KNOWS,0.5,2020\n\
         u2,c1,WORKS_AT,1.25,2022\n",
    )
    .unwrap();

    let snap = import_csv(&nodes_csv, &edges_csv, None, &CsvImportConfig::default()).expect("csv");
    let packed = dir.join("graph.rgraph");
    write_snapshot(&snap, &packed).expect("pack");

    let info = inspect_snapshot(&packed, true).expect("inspect");
    assert_eq!(info.provenance.node_count, 4);
    assert_eq!(info.provenance.edge_count, 2);

    let mapped = open_snapshot_verified(&packed, true).expect("mmap open");
    mapped.warm();
    let prof = mapped.schema.default_profile();
    let view = mapped.graph.view_for(&prof);

    let u1 = mapped.resolve_ref("Person:u1").unwrap();
    let c1 = mapped.resolve_ref("Org:c1").unwrap();
    let iso = mapped.resolve_ref("iso").unwrap();

    let comp = components::compute(view);
    assert!(comp.connected(u1, c1));
    assert!(!comp.connected(u1, iso));
    assert_eq!(comp.isolated(), 1);

    let mut sc = Searcher::new(mapped.graph.node_count());
    sc.run_to(view, u1, c1, 10.0, 4, Mask::default());
    let path = sc.path(view, c1).expect("path");
    assert_eq!(path.nodes.len(), 3);
    // Explicit weights: 0.5 + 1.25 = 1.75 (plus tiny tie-break eps)
    assert!((path.cost - 1.75).abs() < 1e-4);

    // Also test JSONL import on another pair of files.
    let nodes_jl = dir.join("nodes.jsonl");
    let edges_jl = dir.join("edges.jsonl");
    fs::write(&nodes_jl, "{\"key\":\"x\",\"label\":\"N\"}\n{\"key\":\"y\",\"label\":\"N\"}\n").unwrap();
    fs::write(&edges_jl, "{\"src\":\"x\",\"dst\":\"y\",\"type\":\"E\",\"weight\":0.1}\n").unwrap();
    let snap2 = import_jsonl(&nodes_jl, &edges_jl, None, &CsvImportConfig::default()).expect("jsonl");
    assert_eq!(snap2.graph.node_count(), 2);

    // Ensure Snapshot::from_parts handles empty graph gracefully.
    let empty_schema = Schema::new(0.0);
    let empty_g = build_csr(&empty_schema, 0, Vec::new(), &[], None);
    let empty_snap = Snapshot::from_parts(
        empty_schema,
        Provenance { node_count: 0, edge_count: 0, created_at: 0, dataset: "empty".into() },
        empty_g,
        NodeAttrsBuilder::new().finish(),
        EdgeAttrsBuilder::new().finish(),
        &[],
        &[],
    );
    assert_eq!(empty_snap.graph.node_count(), 0);
    assert_eq!(empty_snap.resolve_ref("anything"), None);

    drop(mapped);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn enumerate_shortest_with_min_hops_and_shortcuts() {
    // 0 - 1 - 2 - 3 - 4 (valid 4-hop simple path) plus shortcuts 0 - 2 and 2 - 4.
    // Every node has fwd.dist[v] + rev.dist[v] <= 3 < min_hops (4), yet 0-1-2-3-4 exists!
    let mut s = Schema::new(0.0);
    s.tie_break_eps = 0.0;
    let l = s.add_label("N", false).unwrap();
    let e = s.add_edge_type("E", 1.0, false).unwrap();
    let g = build_csr(
        &s,
        5,
        vec![l; 5],
        &[(0, 1, e, None), (1, 2, e, None), (2, 3, e, None), (3, 4, e, None), (0, 2, e, None), (2, 4, e, None)],
        None,
    );
    let view = g.view(s.all_edge_types_mask(), 1000, Direction::Undirected);
    let res = enumerate::enumerate(
        view,
        &NoopPathFilter,
        0,
        4,
        Bounds { min_hops: 4, max_hops: 4, limit: 10, shortest_only: true, budget: 0 },
    );
    assert_eq!(res.paths.len(), 1);
    assert_eq!(res.paths[0].nodes, vec![0, 1, 2, 3, 4]);
}

#[test]
fn enumerate_exact_length_tied_paths_not_dropped_by_limit_cutoff() {
    // Two tied optimal 3-hop paths via node 1 (cost 3.0) and a higher-cost sibling edge from node 1
    // plus another tied path via node 2 (cost 3.0) that is lexicographically tied.
    // Ensuring a higher-cost edge leaving a partial state does NOT abort the heap loop!
    let mut s = Schema::new(0.0);
    s.tie_break_eps = 0.0;
    let l = s.add_label("N", false).unwrap();
    let e = s.add_edge_type("E", 1.0, true).unwrap();
    // 0 -> 1 (1.0), 1 -> 2 (5.0 expensive sibling!), 2 -> 6 (5.0),
    // 1 -> 3 (1.0) -> 6 (1.0) [cost 3.0, nodes 0,1,3,6]
    // 0 -> 4 (1.0) -> 5 (1.0) -> 6 (1.0) [cost 3.0, nodes 0,4,5,6]
    // 1 -> 7 (1.0) -> 6 (1.0) [cost 3.0, nodes 0,1,7,6]
    let g = build_csr(
        &s,
        8,
        vec![l; 8],
        &[
            (0, 1, e, Some(1.0)),
            (1, 2, e, Some(5.0)),
            (2, 6, e, Some(5.0)),
            (1, 3, e, Some(1.0)),
            (3, 6, e, Some(1.0)),
            (1, 7, e, Some(1.0)),
            (7, 6, e, Some(1.0)),
            (0, 4, e, Some(1.0)),
            (4, 5, e, Some(1.0)),
            (5, 6, e, Some(1.0)),
        ],
        None,
    );
    let view = g.view(s.all_edge_types_mask(), 1000, Direction::Outgoing);
    let res = enumerate::enumerate(
        view,
        &NoopPathFilter,
        0,
        6,
        Bounds { min_hops: 3, max_hops: 3, limit: 2, shortest_only: true, budget: 0 },
    );
    assert_eq!(res.paths.len(), 2);
    // Lexicographically smallest two of {[0,1,3,6], [0,1,7,6], [0,4,5,6]}:
    assert_eq!(res.paths[0].nodes, vec![0, 1, 3, 6]);
    assert_eq!(res.paths[1].nodes, vec![0, 1, 7, 6]);
}

#[test]
fn yen_spur_does_not_exempt_intermediate_mass_node() {
    // 0 -[A, 1.0]-> 1 -[A, 1.0]-> 5 -[A, 1.0]-> 3 (legal path, cost 3.0)
    // 2 -[B, 0.5]-> 1 (so 1 -> 2 is reverse B with object=1; deg(1)=20 > mass_limit[B]=5!)
    // 2 -[A, 0.5]-> 3 (would give illegal cost 2.0 via 0->1->2->3 if spur=1 were wrongly exempted!)
    // 0 -[A, 2.5]-> 4 -[A, 2.5]-> 3 (legal second path, cost 5.0)
    let mut s = Schema::new(0.0);
    s.tie_break_eps = 0.0;
    let l = s.add_label("Entity", false).unwrap();
    let e_a = s.add_edge_type("A", 1.0, false).unwrap();
    let e_b = s.add_edge_type("B", 1.0, true).unwrap();

    let g = build_csr(
        &s,
        6,
        vec![l; 6],
        &[
            (0, 1, e_a, Some(1.0)),
            (1, 5, e_a, Some(1.0)),
            (5, 3, e_a, Some(1.0)),
            (2, 1, e_b, Some(0.5)),
            (2, 3, e_a, Some(0.5)),
            (0, 4, e_a, Some(2.5)),
            (4, 3, e_a, Some(2.5)),
        ],
        Some(vec![2, 20, 2, 3, 2, 2]),
    );
    let mut limits = BTreeMap::new();
    limits.insert(e_b, 5);
    let prof = Profile {
        name: "strict".into(),
        allowed_types: s.all_edge_types_mask(),
        direction: Direction::Undirected,
        hub_threshold: 1000,
        max_hops: 5,
        default_cost_cap: 20.0,
        exempt_endpoints: true,
        mass_limits: limits,
    };
    let rules = HopRules::from_profile(&prof);
    let view = g.view_for(&prof).with_rules(&rules);
    let mut sc = Searcher::new(g.node_count());

    let (ranked, _) = yen::run(&mut sc, view, &NoopPathFilter, 0, 3, 3, 20.0, 5, 50);
    assert_eq!(ranked.len(), 2, "must not include illegal path via mass-node spur 1->2");
    assert_eq!(ranked[0].path.nodes, vec![0, 1, 5, 3]);
    assert_eq!(ranked[1].path.nodes, vec![0, 4, 3]);
}

struct RequireReverseFirstHop;
impl PathFilter for RequireReverseFirstHop {
    fn reject_reason(&self, _g: &Graph, path: &Path) -> Option<String> {
        if path.hops.first().is_some_and(|h| !h.forward) { None } else { Some("first hop must be reverse".into()) }
    }
}

#[test]
fn opposite_direction_parallel_edges_distinct_in_yen_and_enumerate() {
    // 0 -[PAY]-> 1 (forward, weight 1.0) AND 1 -[PAY]-> 0 (reverse when traversing 0->1, weight 3.0)
    // Plus 1 -[PAY]-> 2 (forward, weight 1.0)
    let mut s = Schema::new(0.0);
    s.tie_break_eps = 0.0;
    let l = s.add_label("Acc", false).unwrap();
    let e_pay = s.add_edge_type_with_reverse("PAY", 1.0, true, Some(3.0)).unwrap();
    let g = build_csr(&s, 3, vec![l; 3], &[(0, 1, e_pay, None), (1, 0, e_pay, None), (1, 2, e_pay, None)], None);
    let view = g.view(s.all_edge_types_mask(), 1000, Direction::Undirected);

    // Yen k=2 must return BOTH 0 -[PAY]-> 1 -[PAY]-> 2 (cost 2.0) AND 0 <-[PAY]- 1 -[PAY]-> 2 (cost 4.0)!
    let mut sc = Searcher::new(g.node_count());
    let (ranked, _) = yen::run(&mut sc, view, &NoopPathFilter, 0, 2, 2, 20.0, 4, 20);
    assert_eq!(ranked.len(), 2);
    assert!(ranked[0].path.hops[0].forward);
    assert!((ranked[0].path.cost - 2.0).abs() < 1e-9);
    assert!(!ranked[1].path.hops[0].forward);
    assert!((ranked[1].path.cost - 4.0).abs() < 1e-9);

    // Enumerate with PathFilter requiring reverse first hop must still find the reverse edge!
    let en = enumerate::enumerate(
        view,
        &RequireReverseFirstHop,
        0,
        2,
        Bounds { min_hops: 1, max_hops: 4, limit: 10, shortest_only: true, budget: 0 },
    );
    assert_eq!(en.paths.len(), 1);
    assert!(!en.paths[0].hops[0].forward);
    assert!((en.paths[0].cost - 4.0).abs() < 1e-9);

    let pat = enumerate::enumerate(
        view,
        &RequireReverseFirstHop,
        0,
        2,
        Bounds { min_hops: 1, max_hops: 4, limit: 10, shortest_only: false, budget: 0 },
    );
    assert_eq!(pat.paths.len(), 1);
    assert!(!pat.paths[0].hops[0].forward);
}

#[derive(Clone, Copy)]
struct RejectArcZeroFilter(usize);
impl HopFilter for RejectArcZeroFilter {
    fn allow_hop(
        &self,
        _graph: &Graph,
        _u: NodeId,
        _v: NodeId,
        arc: usize,
        _edge_type: EdgeTypeId,
        _forward: bool,
    ) -> bool {
        arc != self.0
    }
}

#[test]
fn parallel_edges_with_custom_hop_filter_reconstruct_cleanly() {
    // Two parallel edges 0 -[E]-> 1 with the SAME explicit weight (1.0), plus 1 -[E]-> 2 (1.0).
    // Custom HopFilter rejects the FIRST arc leaving 0, allowing the SECOND parallel arc!
    let mut s = Schema::new(0.0);
    s.tie_break_eps = 0.0;
    let l = s.add_label("N", false).unwrap();
    let e = s.add_edge_type("E", 1.0, true).unwrap();
    let g = build_csr(&s, 3, vec![l; 3], &[(0, 1, e, Some(1.0)), (0, 1, e, Some(1.0)), (1, 2, e, Some(1.0))], None);
    let blocked_arc = g.arcs(0).next().unwrap();
    let view = g.view(s.all_edge_types_mask(), 1000, Direction::Outgoing).with_filter(RejectArcZeroFilter(blocked_arc));

    let mut sc = Searcher::new(g.node_count());
    sc.run_to(view, 0, 2, 10.0, 2, Mask::default());
    let path = sc.path(view, 2).expect("must reconstruct using second allowed parallel arc");
    assert_eq!(path.nodes, vec![0, 1, 2]);
    assert!((path.cost - 2.0).abs() < 1e-9);
}

#[test]
fn terminals_any_and_set_do_not_relay_through_exempt_mass_node() {
    // 0 -[P, 1.0]-> 1 (mass node deg=20 > lim=5) -[A, 1.0]-> 2
    // 0 -[A, 3.0]-> 3 -[A, 3.0]-> 2 (legal cost 6.0)
    // Under Terminals::Any and Terminals::Set({1, 2}):
    //   - 1 IS reachable (cost 1.0) because 1 is a terminal endpoint
    //   - 2 MUST NOT be reached through 1 (cost 2.0), and MUST instead take legal 0->3->2 (cost 6.0)!
    let mut s = Schema::new(0.0);
    s.tie_break_eps = 0.0;
    let l = s.add_label("N", false).unwrap();
    let e_p = s.add_edge_type("P", 1.0, true).unwrap();
    let e_a = s.add_edge_type("A", 1.0, false).unwrap();

    let g = build_csr(
        &s,
        4,
        vec![l; 4],
        &[(0, 1, e_p, Some(1.0)), (1, 2, e_a, Some(1.0)), (0, 3, e_a, Some(3.0)), (3, 2, e_a, Some(3.0))],
        Some(vec![2, 20, 2, 2]),
    );
    let mut limits = BTreeMap::new();
    limits.insert(e_p, 5);
    let prof = Profile {
        name: "strict".into(),
        allowed_types: s.all_edge_types_mask(),
        direction: Direction::Undirected,
        hub_threshold: 1000,
        max_hops: 4,
        default_cost_cap: 20.0,
        exempt_endpoints: true,
        mass_limits: limits,
    };
    let rules = HopRules::from_profile(&prof);
    let view = g.view_for(&prof).with_rules(&rules);
    let mut sc = Searcher::new(g.node_count());

    // Case 1: Terminals::Any
    sc.run(view, 0, 20.0, 4);
    let p1 = sc.path(view, 1).expect("mass node 1 reachable as terminal");
    assert_eq!(p1.nodes, vec![0, 1]);
    let p2 = sc.path(view, 2).expect("node 2 must take legal detour 0->3->2");
    assert_eq!(p2.nodes, vec![0, 3, 2]);
    assert!((p2.cost - 6.0).abs() < 1e-9);

    // Case 2: Terminals::Set({1, 2}) (cross-product semantics)
    let set: std::collections::HashSet<NodeId> = [1, 2].into_iter().collect();
    sc.run_towards(view, 0, 20.0, 4, rgraph_core::search::Terminals::Set(&set));
    assert_eq!(sc.path(view, 1).unwrap().nodes, vec![0, 1]);
    let p2_set = sc.path(view, 2).expect("node 2 via Terminals::Set must take legal 0->3->2");
    assert_eq!(p2_set.nodes, vec![0, 3, 2]);
    assert!((p2_set.cost - 6.0).abs() < 1e-9);
}

#[test]
fn csv_bom_and_malformed_jsonl_unicode_escape_handled_safely() {
    let dir = std::env::temp_dir().join(format!("rgraph_ingest_edge_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    // CSV with UTF-8 BOM on both headers.
    let n_csv = dir.join("nodes.csv");
    let e_csv = dir.join("edges.csv");
    fs::write(&n_csv, "\u{FEFF}key,label\na,N\nb,N\n").unwrap();
    fs::write(&e_csv, "\u{FEFF}src,dst,type\na,b,E\n").unwrap();
    let snap = import_csv(&n_csv, &e_csv, None, &CsvImportConfig::default()).expect("CSV with BOM");
    assert_eq!(snap.graph.node_count(), 2);

    // Malformed JSONL \u escape containing multi-byte UTF-8 must return Err(InvalidData), NOT panic.
    let n_jl = dir.join("bad_nodes.jsonl");
    let e_jl = dir.join("bad_edges.jsonl");
    fs::write(&n_jl, "{\"key\":\"a\",\"name\":\"\\u\u{00E9}\u{00E9}\"}\n").unwrap();
    fs::write(&e_jl, "").unwrap();
    let err = import_jsonl(&n_jl, &e_jl, None, &CsvImportConfig::default()).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn searcher_grows_safely_and_pair_with_accel_validates_profile() {
    let mut s = Schema::new(0.0);
    let lbl = s.add_label("N", false).unwrap();
    let e0 = s.add_edge_type("A", 1.0, false).unwrap();
    let e1 = s.add_edge_type("B", 1.0, false).unwrap();
    s.add_profile(Profile {
        name: "only_a".into(),
        allowed_types: 1u64 << e0,
        direction: Direction::Undirected,
        hub_threshold: 100,
        max_hops: 4,
        default_cost_cap: 10.0,
        exempt_endpoints: true,
        mass_limits: std::collections::BTreeMap::new(),
    })
    .unwrap();
    s.add_profile(Profile {
        name: "only_b".into(),
        allowed_types: 1u64 << e1,
        direction: Direction::Undirected,
        hub_threshold: 100,
        max_hops: 4,
        default_cost_cap: 10.0,
        exempt_endpoints: true,
        mass_limits: std::collections::BTreeMap::new(),
    })
    .unwrap();

    // 0 -[A]- 2 -[A]- 1, and 0 -[B]- 3 -[B]- 4 -[B]- 1
    let g = build_csr(
        &s,
        5,
        vec![lbl; 5],
        &[(0, 2, e0, None), (2, 1, e0, None), (0, 3, e1, None), (3, 4, e1, None), (4, 1, e1, None)],
        None,
    );
    let snap = Snapshot::from_parts(
        s,
        Provenance { node_count: 5, edge_count: 5, created_at: 0, dataset: "accel_guard".into() },
        g,
        NodeAttrsBuilder::new().finish(),
        EdgeAttrsBuilder::new().finish(),
        &["n0".into(), "n1".into(), "n2".into(), "n3".into(), "n4".into()],
        &[],
    );

    // Searcher initially sized smaller than graph (capacity 2 for 5-node graph) must grow safely.
    let mut small_searcher = Searcher::new(2);
    let view_b = snap.view_profile("only_b").unwrap();
    small_searcher.run_to(view_b, 0, 1, 10.0, 4, rgraph_core::Mask::default());
    let p_b = small_searcher.path(view_b, 1).expect("path via only_b");
    assert_eq!(p_b.nodes, vec![0, 3, 4, 1]);

    // Accelerator built for `only_a` must NOT be used when querying `only_b`.
    let acc_a = rgraph_core::ProfileAccelerator::build(&snap.graph, snap.schema.profile_by_name("only_a").unwrap());
    let mut scratch = rgraph_core::AccelScratch::new();
    let engine = rgraph_core::QueryEngine::new(&snap);
    let spec_b = rgraph_core::QuerySpec { profile: Some("only_b".into()), ..Default::default() };
    let (res, _) = engine
        .pair_with_accel(
            &mut small_searcher,
            Some(&acc_a),
            Some(&mut scratch),
            0,
            1,
            &spec_b,
            rgraph_core::CancelToken::none(),
        )
        .expect("pair_with_accel");
    assert_eq!(res.expect("fallback path on only_b").nodes, vec![0, 3, 4, 1]);
}

#[test]
fn components_checks_node_predicates_symmetrically_and_ignores_direction() {
    use rgraph_core::components::compute;
    use rgraph_core::graph::build_csr_with_hot_cols;
    use rgraph_core::hot_cols::EdgePredicate;

    let mut s = Schema::new(0.0);
    let lbl = s.add_label("N", false).unwrap();
    let e = s.add_edge_type("WIRE", 1.0, true).unwrap();
    // 0 -> 1 -> 2, node scores: [0.1, 0.9, 0.9]
    let g = build_csr_with_hot_cols(
        &s,
        3,
        vec![lbl; 3],
        &[(0, 1, e, None), (1, 2, e, None)],
        None,
        None,
        None,
        None,
        Some(vec![0.1f32, 0.9, 0.9]),
    );
    let pred = EdgePredicate::new().with_min_node_score(0.5);
    // Outgoing direction must still compute weakly connected components over eligible nodes {1, 2},
    // and node 0 (score 0.1 < 0.5) must NOT union with node 1!
    let cc = compute(g.view(s.all_edge_types_mask(), u32::MAX, Direction::Outgoing).with_filter(pred));
    assert!(!cc.connected(0, 1));
    assert!(cc.connected(1, 2));
    assert_eq!(cc.count(), 2);
}

#[test]
fn open_snapshot_from_vec_and_strict_json_validation() {
    let mut s = Schema::new(0.0);
    let lbl = s.add_label("N", false).unwrap();
    let e = s.add_edge_type("E", 1.0, false).unwrap();
    let g = build_csr(&s, 2, vec![lbl; 2], &[(0, 1, e, None)], None);
    let snap = Snapshot::from_parts(
        s,
        Provenance { node_count: 2, edge_count: 1, created_at: 0, dataset: "vec_open".into() },
        g,
        NodeAttrsBuilder::new().finish(),
        EdgeAttrsBuilder::new().finish(),
        &["a".into(), "b".into()],
        &[],
    );
    let raw = rgraph_core::pack::write_snapshot_to_vec(&snap).unwrap();
    let loaded = rgraph_core::open_snapshot_from_vec(raw, true).unwrap();
    assert_eq!(loaded.graph.node_count(), 2);
    assert_eq!(loaded.resolve_ref("a"), Some(0));

    // Strict JSON parser checks.
    assert!(rgraph_core::QuerySpec::from_json(Some("{\"maxHops\":+5}")).is_err());
    assert!(rgraph_core::QuerySpec::from_json(Some("{\"costCap\":.5}")).is_err());
    assert!(rgraph_core::QuerySpec::from_json(Some("{\"profile\":\"bad\x01name\"}")).is_err());
    assert!(rgraph_core::QuerySpec::from_json(Some("{\"direction\":\"forward\"}")).is_ok());

    // min_hops > max_hops must be rejected on enumerate and cycles.
    let engine = rgraph_core::QueryEngine::new(&loaded);
    let bad = rgraph_core::QuerySpec { min_hops: Some(4), max_hops: Some(2), ..Default::default() };
    assert!(engine.enumerate(0, 1, false, &bad, rgraph_core::CancelToken::none()).is_err());
    assert!(engine.cycles(0, &bad, rgraph_core::CancelToken::none()).is_err());
}

#[test]
#[expect(
    clippy::too_many_lines,
    clippy::similar_names,
    reason = "multi-stage pipeline keeps parallel source/target variables together"
)]
fn compressed_csr_matches_flat_bit_for_bit_across_all_kernels_and_features() {
    use rgraph_core::attrs::{AttrValue, EdgeAttrsBuilder, NodeAttrsBuilder};
    use rgraph_core::components;
    use rgraph_core::graph::{NoopHopFilter, build_csr_with_named_hot_cols};
    use rgraph_core::hot_cols::{
        EdgePredicate, HotColBound, HotColScope, NamedEdgeHotInput, NamedHotCol, NamedHotPredicate,
    };
    use rgraph_core::pack::{
        OpenOptions, VerifyMode, compress_snapshot_file, decompress_snapshot_file, open_snapshot_with_options,
        refresh_snapshot_edges, write_snapshot,
    };
    use rgraph_core::schema::{Direction, EndpointPenalty, Profile, Schema};
    use rgraph_core::snapshot::{Provenance, Snapshot};
    use rgraph_core::temporal::{HopStage, HopTemplate, TemporalBounds};
    use rgraph_core::{
        AccelScratch, CancelToken, CyclesQuery, DeltaEdge, DeltaOverlay, EnumerateQuery, ExpandQuery, MeetQuery,
        PairQuery, PprQuery, ProfileAccelerator, QueryEngine, QuerySpec, ReachQuery, Searcher, YenQuery,
    };
    use std::collections::BTreeMap;

    // Build a rich 1200-node graph with:
    // - mega-hub (node 0 connected to 1100 nodes via e_wire, triggering skip tables >= 1024)
    // - multigraph parallel edges (delta == 0)
    // - explicit arc weights, timestamps, amounts, node hot codes/scores, node & arc NamedHotCols
    // - alpha > 0.0, penalized label, EndpointPenalty::Target and EndpointPenalty::Both
    // - KeyRadixIndex (>= 1024 nodes) and LabelIndex
    let n = 1200usize;
    let mut schema = Schema::new(0.45);
    schema.tie_break_eps = 1e-6;
    let l_acc = schema.add_label("Account", false).unwrap();
    let l_hub = schema.add_label("HubOrg", true).unwrap();
    let e_wire = schema.add_edge_type("WIRE", 1.0, true).unwrap();
    let e_owns = schema.add_edge_type("OWNS", 1.5, true).unwrap();
    let e_link = schema.add_edge_type("LINK", 1.2, false).unwrap();
    schema.edge_types[e_owns as usize].endpoint_penalty = EndpointPenalty::Target;
    schema.edge_types[e_link as usize].endpoint_penalty = EndpointPenalty::Both;
    schema.edge_types[e_wire as usize].reverse_weight = Some(1.35);
    schema.profiles.push(Profile {
        name: "default".into(),
        allowed_types: schema.all_edge_types_mask(),
        direction: Direction::Undirected,
        max_hops: 5,
        default_cost_cap: 30.0,
        hub_threshold: 500,
        mass_limits: BTreeMap::new(),
        exempt_endpoints: true,
    });

    let mut labels = vec![l_acc; n];
    labels[0] = l_hub;
    for i in (10..n).step_by(25) {
        labels[i] = l_hub;
    }

    let mut edges: Vec<(u32, u32, u8, Option<f32>)> = Vec::new();
    let mut ts: Vec<i64> = Vec::new();
    let mut amt: Vec<f64> = Vec::new();
    let mut cur_col: Vec<u32> = Vec::new();

    let mut push_edge = |u: u32, v: u32, et: u8, w: Option<f32>, t: i64, a: f64, c: u32| {
        edges.push((u, v, et, w));
        ts.push(t);
        amt.push(a);
        cur_col.push(c);
    };

    // Mega-hub node 0 -> nodes 1..=1100 with a few parallel edges right on skip boundaries (256, 512).
    for v in 1..=1100u32 {
        let w = if v % 7 == 0 {
            Some(0.5 + f32::from(u8::try_from(v % 5).expect("mod 5 fits in u8")) * 0.25)
        } else {
            None
        };
        push_edge(0, v, e_wire, w, 1_000 + i64::from(v), 100.0 + f64::from(v), if v % 2 == 0 { 840 } else { 978 });
        if v == 256 || v == 512 || v == 5 {
            // Multigraph parallel edge (delta == 0 in compressed run!)
            push_edge(0, v, e_wire, Some(0.4), 2_000 + i64::from(v), 500.0, 840);
        }
    }
    // Rich local subgraph on nodes 1..40 for paths, cycles, Yen's, temporal chains, patterns, meet, ppr.
    for i in 1..30u32 {
        push_edge(i, i + 1, e_wire, Some(0.8), 100 + i64::from(i) * 10, 250.0, 840);
        push_edge(i, i + 1, e_owns, None, 105 + i64::from(i) * 10, 400.0, 978);
        if i + 2 <= 30 {
            push_edge(i, i + 2, e_link, Some(1.1), 110 + i64::from(i) * 10, 600.0, 840);
        }
        if i % 4 == 0 {
            push_edge(i + 1, i - 1, e_wire, Some(0.9), 200 + i64::from(i) * 10, 300.0, 840);
        }
    }
    // Disconnected cluster on 1150..1170 to exercise components.
    for i in 1150..1165u32 {
        push_edge(i, i + 1, e_link, None, 500, 50.0, 978);
    }

    let n_u32 = u32::try_from(n).expect("test node count fits in u32");
    let node_codes: Vec<u32> = (0..n_u32).map(|i| (i % 5) + 1).collect();
    let node_scores: Vec<f32> =
        (0..n_u32).map(|i| f32::from(u8::try_from(i % 10).expect("mod 10 fits in u8")) * 0.1).collect();
    let named_edges = vec![NamedEdgeHotInput::U32 { name: "currency".into(), values: cur_col }];
    let named_nodes =
        vec![NamedHotCol::node_i64("tier", (0..n).map(|i| i64::try_from(i % 4).expect("mod 4 fits in i64")).collect())];

    let graph = build_csr_with_named_hot_cols(
        &schema,
        n,
        labels,
        &edges,
        None,
        Some(&ts),
        Some(&amt),
        Some(node_codes),
        Some(node_scores),
        &named_edges,
        named_nodes,
    );

    let mut nb = NodeAttrsBuilder::new();
    nb.push(1, "country", &AttrValue::String("US".into()));
    nb.push(10, "country", &AttrValue::String("DE".into()));
    let mut eb = EdgeAttrsBuilder::new();
    eb.push(1, 2, e_wire, "channel", &AttrValue::String("SWIFT".into()));

    let keys: Vec<String> = (0..n).map(|i| format!("acct-{i:04}")).collect();
    let names: Vec<String> = (0..n).map(|i| format!("Account {i}")).collect();
    let prov = Provenance {
        node_count: n_u32,
        edge_count: edges.len() as u64,
        created_at: 1_700_000_000,
        dataset: "parity".into(),
    };
    let flat_orig = Snapshot::from_parts(schema, prov, graph, nb.finish(), eb.finish(), &keys, &names);

    let dir = std::env::temp_dir();
    let pid = std::process::id();
    let flat_path = dir.join(format!("rgraph_parity_flat_{pid}.rgraph"));
    let comp_path = dir.join(format!("rgraph_parity_comp_{pid}.rgraph"));
    let decomp_path = dir.join(format!("rgraph_parity_decomp_{pid}.rgraph"));

    write_snapshot(&flat_orig, &flat_path).expect("write flat");
    compress_snapshot_file(&flat_path, &comp_path).expect("compress");
    decompress_snapshot_file(&comp_path, &decomp_path).expect("decompress");

    let flat = open_snapshot_with_options(&flat_path, OpenOptions { verify: VerifyMode::Full }).expect("open flat");
    let comp_full =
        open_snapshot_with_options(&comp_path, OpenOptions { verify: VerifyMode::Full }).expect("open comp full");
    let comp_ho =
        open_snapshot_with_options(&comp_path, OpenOptions { verify: VerifyMode::HeaderOnly }).expect("open comp ho");
    let decomp =
        open_snapshot_with_options(&decomp_path, OpenOptions { verify: VerifyMode::Full }).expect("open decomp");

    assert!(!flat.graph.is_compressed_csr());
    assert!(comp_full.graph.is_compressed_csr());
    assert!(comp_ho.graph.is_compressed_csr());
    assert!(!decomp.graph.is_compressed_csr());
    assert!(comp_full.has_key_radix());
    assert!(comp_ho.has_key_radix());
    assert_eq!(flat.graph.arc_count(), comp_full.graph.arc_count());
    assert_eq!(flat.graph.arc_count(), decomp.graph.arc_count());
    assert_eq!(flat.graph.min_explicit_weight().to_bits(), comp_ho.graph.min_explicit_weight().to_bits());

    // Build identical DeltaOverlay (one added bridge + one tombstone) to test delta path on both.
    let mut delta = DeltaOverlay::new();
    delta
        .add_edge(DeltaEdge {
            from: 1,
            to: 20,
            edge_type: e_wire,
            weight: Some(0.6),
            timestamp: Some(150),
            amount: Some(777.0),
        })
        .unwrap();
    delta.delete_edge(2, 3, e_wire).unwrap();

    let all_types = flat.schema.all_edge_types_mask();
    let allowed_cur = [840u32];
    let named_preds =
        [NamedHotPredicate { name: "currency", scope: HotColScope::Arc, bound: HotColBound::U32In(&allowed_cur) }];
    let pred = EdgePredicate::new().with_min_amount(100.0).with_named(&named_preds);

    let path_sig = |p: &Option<rgraph_core::Path>| -> Option<(Vec<u32>, u64)> {
        p.as_ref().map(|x| (x.nodes.clone(), x.cost.to_bits()))
    };

    for comp in [&comp_full, &comp_ho] {
        // 1. PairQuery (sparse, forced paged dense, Potential, EdgePredicate, DeltaOverlay) across directions.
        for dir_mode in [Direction::Undirected, Direction::Outgoing, Direction::Incoming, Direction::Schema] {
            let vf = flat.graph.view(all_types, 500, dir_mode);
            let vc = comp.graph.view(all_types, 500, dir_mode);
            let mut sc_f = Searcher::new(n);
            let mut sc_c = Searcher::new(n);

            let (pf, _) = PairQuery::new(1, 15).max_hops(6).cost_cap(40.0).use_potential(false).run(&mut sc_f, vf);
            let (pc, _) = PairQuery::new(1, 15).max_hops(6).cost_cap(40.0).use_potential(false).run(&mut sc_c, vc);
            assert_eq!(path_sig(&pf), path_sig(&pc), "PairQuery sparse mismatch for {dir_mode:?}");

            // Force paged dense mode.
            sc_f.set_sparse_max_cap(0);
            sc_c.set_sparse_max_cap(0);
            let (pf_d, _) = PairQuery::new(1, 15).max_hops(6).cost_cap(40.0).use_potential(false).run(&mut sc_f, vf);
            let (pc_d, _) = PairQuery::new(1, 15).max_hops(6).cost_cap(40.0).use_potential(false).run(&mut sc_c, vc);
            assert_eq!(path_sig(&pf_d), path_sig(&pc_d), "PairQuery dense mismatch for {dir_mode:?}");
            assert_eq!(path_sig(&pf), path_sig(&pf_d), "sparse vs paged dense mismatch for {dir_mode:?}");

            // With Potential + A*.
            let (pf_a, _) = PairQuery::new(1, 15).max_hops(6).cost_cap(40.0).use_potential(true).run(&mut sc_f, vf);
            let (pc_a, _) = PairQuery::new(1, 15).max_hops(6).cost_cap(40.0).use_potential(true).run(&mut sc_c, vc);
            assert_eq!(path_sig(&pf_a), path_sig(&pc_a), "PairQuery A* mismatch for {dir_mode:?}");

            // With EdgePredicate + DeltaOverlay.
            let vfd = flat.graph.view(all_types, 500, dir_mode).with_delta(&delta).with_filter(pred);
            let vcd = comp.graph.view(all_types, 500, dir_mode).with_delta(&delta).with_filter(pred);
            let (pfd, _) = PairQuery::new(1, 22).max_hops(6).cost_cap(40.0).run(&mut sc_f, vfd);
            let (pcd, _) = PairQuery::new(1, 22).max_hops(6).cost_cap(40.0).run(&mut sc_c, vcd);
            assert_eq!(path_sig(&pfd), path_sig(&pcd), "PairQuery delta+pred mismatch for {dir_mode:?}");
        }

        // 2. YenQuery (with delta).
        let vf = flat.graph.view(all_types, 500, Direction::Outgoing).with_delta(&delta);
        let vc = comp.graph.view(all_types, 500, Direction::Outgoing).with_delta(&delta);
        let mut sc_f = Searcher::new(n);
        let mut sc_c = Searcher::new(n);
        let (yf, _) = YenQuery::new(1, 10, 5).max_hops(6).cost_cap(30.0).run(&mut sc_f, vf);
        let (yc, _) = YenQuery::new(1, 10, 5).max_hops(6).cost_cap(30.0).run(&mut sc_c, vc);
        assert!(!yf.is_empty(), "YenQuery should find paths");
        assert_eq!(yf.len(), yc.len(), "YenQuery len mismatch");
        for (a, b) in yf.iter().zip(&yc) {
            assert_eq!(a.path.nodes, b.path.nodes, "YenQuery path mismatch");
            assert_eq!(a.path.cost.to_bits(), b.path.cost.to_bits(), "YenQuery cost mismatch");
        }

        // 3. EnumerateQuery (shortest AND pattern).
        let ef_s = EnumerateQuery::new(1, 7).max_hops(5).shortest_only(true).limit(20).run(vf);
        let ec_s = EnumerateQuery::new(1, 7).max_hops(5).shortest_only(true).limit(20).run(vc);
        assert_eq!(
            ef_s.paths.iter().map(|p| (&p.nodes, p.cost.to_bits())).collect::<Vec<_>>(),
            ec_s.paths.iter().map(|p| (&p.nodes, p.cost.to_bits())).collect::<Vec<_>>(),
            "Enumerate shortest mismatch"
        );
        let ef_p = EnumerateQuery::new(1, 6).min_hops(2).max_hops(4).shortest_only(false).limit(30).run(vf);
        let ec_p = EnumerateQuery::new(1, 6).min_hops(2).max_hops(4).shortest_only(false).limit(30).run(vc);
        assert_eq!(
            ef_p.paths.iter().map(|p| (&p.nodes, p.cost.to_bits())).collect::<Vec<_>>(),
            ec_p.paths.iter().map(|p| (&p.nodes, p.cost.to_bits())).collect::<Vec<_>>(),
            "Enumerate pattern mismatch"
        );

        // 4. ExpandQuery (mega-hub node 0 exercising skip table + normal node 3).
        for seed in [0u32, 3] {
            let ex_f =
                ExpandQuery::new(seed).depth(2).limit(60).run(flat.graph.view(all_types, 2000, Direction::Undirected));
            let ex_c =
                ExpandQuery::new(seed).depth(2).limit(60).run(comp.graph.view(all_types, 2000, Direction::Undirected));
            assert_eq!(ex_f.nodes, ex_c.nodes, "Expand nodes mismatch for seed {seed}");
            assert_eq!(ex_f.edges, ex_c.edges, "Expand edges mismatch for seed {seed}");
            assert_eq!(ex_f.hubs_held, ex_c.hubs_held, "Expand hubs_held mismatch for seed {seed}");
        }

        // 5. ReachQuery, 6. MeetQuery, 7. CyclesQuery, 8. PprQuery.
        let rf = ReachQuery::new(1).max_hops(4).cost_cap(10.0).limit(50).run(&mut sc_f, vf);
        let rc = ReachQuery::new(1).max_hops(4).cost_cap(10.0).limit(50).run(&mut sc_c, vc);
        assert_eq!(
            rf.entries.iter().map(|e| (e.node, e.hops, e.cost.to_bits())).collect::<Vec<_>>(),
            rc.entries.iter().map(|e| (e.node, e.hops, e.cost.to_bits())).collect::<Vec<_>>(),
            "ReachQuery mismatch"
        );

        let mf = MeetQuery::new(&[1, 10])
            .max_hops(5)
            .cost_cap(15.0)
            .limit(20)
            .run(&mut sc_f, flat.graph.view(all_types, 500, Direction::Undirected));
        let mc = MeetQuery::new(&[1, 10])
            .max_hops(5)
            .cost_cap(15.0)
            .limit(20)
            .run(&mut sc_c, comp.graph.view(all_types, 500, Direction::Undirected));
        assert_eq!(
            mf.bridges.iter().map(|b| (b.node, b.total_cost.to_bits())).collect::<Vec<_>>(),
            mc.bridges.iter().map(|b| (b.node, b.total_cost.to_bits())).collect::<Vec<_>>(),
            "MeetQuery mismatch"
        );

        let cyf = CyclesQuery::new(4).min_hops(2).max_hops(5).limit(20).run(vf);
        let cyc = CyclesQuery::new(4).min_hops(2).max_hops(5).limit(20).run(vc);
        assert_eq!(
            cyf.cycles.iter().map(|c| (&c.nodes, c.cost.to_bits())).collect::<Vec<_>>(),
            cyc.cycles.iter().map(|c| (&c.nodes, c.cost.to_bits())).collect::<Vec<_>>(),
            "CyclesQuery mismatch"
        );

        let pf_ppr = PprQuery::new(&[1, 5]).alpha(0.15).eps(1e-4).limit(20).run(vf);
        let pc_ppr = PprQuery::new(&[1, 5]).alpha(0.15).eps(1e-4).limit(20).run(vc);
        assert_eq!(pf_ppr.scores.len(), pc_ppr.scores.len());
        for (a, b) in pf_ppr.scores.iter().zip(&pc_ppr.scores) {
            assert_eq!(a.0, b.0, "Ppr node mismatch");
            assert!((a.1 - b.1).abs() < 1e-12, "Ppr score mismatch");
        }

        // 9. components::compute AND 4*N compute_summary.
        let comp_f = components::compute(flat.graph.view(all_types, u32::MAX, Direction::Undirected));
        let comp_c = components::compute(comp.graph.view(all_types, u32::MAX, Direction::Undirected));
        assert_eq!(comp_f.count(), comp_c.count());
        assert_eq!(comp_f.isolated(), comp_c.isolated());
        assert_eq!(comp_f.largest(10), comp_c.largest(10));
        let sum_f = components::compute_summary(&flat.graph, Some(all_types), 10);
        let sum_c = components::compute_summary(&comp.graph, Some(all_types), 10);
        assert_eq!(sum_f, sum_c, "compute_summary Flat vs Compressed mismatch");
        assert_eq!(sum_c.count, comp_c.count());
        assert_eq!(sum_c.isolated, comp_c.isolated());
        assert_eq!(sum_c.largest, comp_c.largest(10));

        // 10. Temporal (chronological + HopTemplate via PairQuery).
        let tbounds = TemporalBounds::monotonic().with_min_ts(100).with_max_ts(500).with_max_gap(100);
        let (tf, _) = PairQuery::new(1, 8).max_hops(6).cost_cap(30.0).temporal(tbounds).run(&mut sc_f, vf);
        let (tc, _) = PairQuery::new(1, 8).max_hops(6).cost_cap(30.0).temporal(tbounds).run(&mut sc_c, vc);
        assert!(tf.is_some(), "Temporal shortest_path should find a path");
        assert_eq!(path_sig(&tf), path_sig(&tc), "Temporal shortest_path mismatch");

        let tpl = HopTemplate {
            stages: vec![
                HopStage::new(1u64 << e_wire, rgraph_core::ALL_LABELS),
                HopStage::new(1u64 << e_owns, rgraph_core::ALL_LABELS),
            ],
        };
        let (tpf, _) = PairQuery::new(1, 3).max_hops(2).cost_cap(30.0).hop_template(&tpl).run(&mut sc_f, vf);
        let (tpc, _) = PairQuery::new(1, 3).max_hops(2).cost_cap(30.0).hop_template(&tpl).run(&mut sc_c, vc);
        assert!(tpf.is_some(), "HopTemplate shortest_path should find a path");
        assert_eq!(path_sig(&tpf), path_sig(&tpc), "HopTemplate shortest_path mismatch");

        // 11. ProfileAccelerator: pre-allocation budget rejection + full parity on Compressed CSR!
        let prof = &flat.schema.profiles[0];
        assert!(
            ProfileAccelerator::try_build_with_budget(&comp.graph, prof, NoopHopFilter, 64, 1).is_none(),
            "tight budget must reject cleanly before large allocs"
        );
        let acc_f = ProfileAccelerator::build(&flat.graph, prof);
        let acc_c = ProfileAccelerator::build(&comp.graph, prof);
        let mut ascr_f = AccelScratch::new();
        let mut ascr_c = AccelScratch::new();
        let (apf, _) = acc_f.pair(&flat.graph, &mut ascr_f, 1, 11, 40.0, 6);
        let (apc, _) = acc_c.pair(&comp.graph, &mut ascr_c, 1, 11, 40.0, 6);
        assert!(apf.is_some(), "ProfileAccelerator pair should find a path");
        assert_eq!(path_sig(&apf), path_sig(&apc), "ProfileAccelerator pair mismatch");
        let acf = acc_f.cross(&flat.graph, &[1, 2], &[11, 12], 40.0, 6, 1);
        let acc_res = acc_c.cross(&comp.graph, &[1, 2], &[11, 12], 40.0, 6, 1);
        assert!(!acf.is_empty(), "ProfileAccelerator cross should find paths");
        assert_eq!(
            acf.iter().map(|(u, v, p)| (*u, *v, &p.nodes, p.cost.to_bits())).collect::<Vec<_>>(),
            acc_res.iter().map(|(u, v, p)| (*u, *v, &p.nodes, p.cost.to_bits())).collect::<Vec<_>>(),
            "ProfileAccelerator cross mismatch"
        );

        // 12. QueryEngine end-to-end JSON dispatch.
        let eng_f = QueryEngine::new(&flat).with_delta(&delta);
        let eng_c = QueryEngine::new(comp).with_delta(&delta);
        let spec = QuerySpec::from_json(Some(r#"{"direction":"outgoing","maxHops":6,"costCap":30.0}"#)).unwrap();
        let (ef_pair, _) = eng_f.pair(&mut sc_f, 1, 11, &spec, CancelToken::none()).unwrap();
        let (ec_pair, _) = eng_c.pair(&mut sc_c, 1, 11, &spec, CancelToken::none()).unwrap();
        let ef_p = ef_pair.expect("QueryEngine flat pair");
        let ec_p = ec_pair.expect("QueryEngine comp pair");
        assert_eq!(ef_p.nodes.len(), ec_p.nodes.len());
        assert_eq!(ef_p.cost.to_bits(), ec_p.cost.to_bits());

        // 13. refresh_snapshot_edges on Compressed snapshot preserves untouched arcs & hot cols.
        let refreshed =
            refresh_snapshot_edges(comp, 1u64 << e_owns, &[(1, 3, e_owns, Some(2.0))], EdgeAttrsBuilder::new());
        let wire_arc = refreshed.graph.find_arc_exact(0, 256, e_wire, true).expect("wire arc preserved after refresh");
        assert_eq!(refreshed.graph.arc_hot_u32("currency", wire_arc), Some(840));
        assert!(refreshed.has_key_radix());
    }

    drop(flat);
    drop(comp_full);
    drop(comp_ho);
    drop(decomp);
    for p in [flat_path, comp_path, decomp_path] {
        let _ = std::fs::remove_file(p);
    }
}
