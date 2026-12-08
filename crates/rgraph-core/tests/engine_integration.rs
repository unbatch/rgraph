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
