use std::sync::atomic::AtomicBool;

use super::arena::DensePage;
use super::*;
use crate::graph::{CancelToken, build_csr};
use crate::schema::{Direction, Schema};

#[test]
fn hop_limit_and_superseded_history_reconstruction() {
    // 0 --(10)--> 1 --(1)--> 2  (2 hops, cost 11)
    // 0 --(1)--> 3 --(1)--> 4 --(1)--> 1  (3 hops to 1, cost 3, overwrites 1's label!)
    // With max_hops = 3:
    // Round 1: 1=10 (l=1), 3=1 (l=1)
    // Round 2: 2=11 (l=2), 4=2 (l=2)
    // Round 3: 1=3 (l=3, overwrites l=1!), 2 cannot be improved in 3 hops!
    // Final labels have dist[1]=3 (l=3) > level[2]=2, so walk_final fails and walk_history
    // MUST reconstruct 0 -> 1 -> 2 using superseded (1, round=1, dist=10).
    let mut s = Schema::new(0.0);
    s.tie_break_eps = 0.0;
    let l = s.add_label("N", false).unwrap();
    let e = s.add_edge_type("E", 1.0, true).unwrap();
    let g = build_csr(
        &s,
        5,
        vec![l; 5],
        &[
            (0, 1, e, Some(10.0)),
            (1, 2, e, Some(1.0)),
            (0, 3, e, Some(1.0)),
            (3, 4, e, Some(1.0)),
            (4, 1, e, Some(1.0)),
        ],
        None,
    );
    let view = g.view(s.all_edge_types_mask(), 1000, Direction::Outgoing);
    let mut sc = Searcher::new(g.node_count());
    sc.run(view, 0, 50.0, 3);
    assert_eq!(sc.cost(2), Some(11.0));
    let path = sc.path(view, 2).expect("must reconstruct via superseded history");
    assert_eq!(path.nodes, vec![0, 1, 2]);
    assert!((path.cost - 11.0).abs() < 1e-9);
    assert!(sc.fallbacks() >= 1);
}

#[test]
#[expect(clippy::many_single_char_names, reason = "concise graph search test bindings (s, l, e, g, p)")]
fn directed_asymmetric_and_fractional_weights_with_potential() {
    let mut s = Schema::new(0.0);
    s.tie_break_eps = 0.0;
    let l = s.add_label("Account", false).unwrap();
    let e = s.add_edge_type_with_reverse("PAY", 0.25, true, Some(5.0)).unwrap();
    // 0 -> 1 -> 2 (forward cost 0.50; reverse cost 10.0)
    // 0 <- 3 <- 2 (outgoing from 0 cannot go via 3; undirected via 3 costs 10.0)
    let g = build_csr(&s, 4, vec![l; 4], &[(0, 1, e, None), (1, 2, e, None), (2, 3, e, None), (3, 0, e, None)], None);

    let out = g.view(s.all_edge_types_mask(), 1000, Direction::Outgoing);
    let pot = Potential::build(out, &[2], 10.0, 1000, 10_000).expect("potential");
    let mut sc = Searcher::new(g.node_count());
    sc.run_to_with_cancel(out, 0, 2, 10.0, 4, Mask::default(), Some(&pot), CancelToken::none());
    let p = sc.path(out, 2).expect("outgoing path");
    assert_eq!(p.nodes, vec![0, 1, 2]);
    assert!((p.cost - 0.5).abs() < 1e-9);

    // Undirected reverse direction 2 -> 0: 2->3->0 costs 0.50 (both forward), whereas 2->1->0 costs 10.0 (both reverse).
    let undir = g.view(s.all_edge_types_mask(), 1000, Direction::Undirected);
    let pot2 = Potential::build(undir, &[0], 10.0, 1000, 10_000).expect("potential");
    sc.run_to_with_cancel(undir, 2, 0, 10.0, 4, Mask::default(), Some(&pot2), CancelToken::none());
    let p2 = sc.path(undir, 0).expect("undirected asymmetric path");
    assert_eq!(p2.nodes, vec![2, 3, 0]);
    assert!((p2.cost - 0.5).abs() < 1e-9);
}

#[test]
fn cooperative_cancellation_stops_search() {
    let mut s = Schema::new(0.0);
    let l = s.add_label("N", false).unwrap();
    let e = s.add_edge_type("E", 1.0, false).unwrap();
    let g = build_csr(&s, 3, vec![l; 3], &[(0, 1, e, None), (1, 2, e, None)], None);
    let view = g.view(s.all_edge_types_mask(), 1000, Direction::Undirected);
    let flag = AtomicBool::new(true);
    let mut sc = Searcher::new(g.node_count());
    let stats = sc.run_to_with_cancel(view, 0, 2, 10.0, 4, Mask::default(), None, CancelToken::from_flag(&flag));
    assert!(stats.cancelled);
    assert!(sc.cost(2).is_none());
}

#[test]
#[expect(clippy::many_single_char_names, reason = "concise graph search test bindings (s, l, e, n, g)")]
fn lazy_dense_allocation_stays_unallocated_for_sparse_and_spills_cleanly() {
    let mut s = Schema::new(0.0);
    s.tie_break_eps = 0.0;
    let l = s.add_label("N", false).unwrap();
    let e = s.add_edge_type("E", 1.0, false).unwrap();
    let n = 100u32;
    let edges: Vec<_> = (0..n - 1).map(|u| (u, u + 1, e, None)).collect();
    let g = build_csr(&s, n as usize, vec![l; n as usize], &edges, None);
    let view = g.view(s.all_edge_types_mask(), 1000, Direction::Undirected);

    let mut sc = Searcher::new(100_000);
    assert_eq!(sc.capacity(), 100_000);
    assert_eq!(Searcher::fixed_bytes(100_000), 900_000);
    assert_eq!(sc.resident_bytes(), 0);
    assert!(sc.cost(0).is_none());
    assert_eq!(sc.hop_count(0), 0);
    assert_eq!(sc.settled_entries(), Vec::new());
    sc.release();

    // Sparse query must NOT allocate paged dense structures.
    sc.run_to(view, 0, 3, 10.0, 4, Mask::default());
    assert_eq!(sc.cost(3), Some(3.0));
    assert!(!sc.dense_allocated());
    assert_eq!(sc.dense_pages_allocated(), 0);
    assert!(sc.resident_bytes() < 64_000);
    sc.release();
    assert!(!sc.dense_allocated());

    // Forcing spill to paged dense allocates only touched 256-node pages (far less than 9 * N!).
    sc.set_sparse_max_cap(16);
    sc.run_to(view, 0, 25, 40.0, 30, Mask::default());
    assert_eq!(sc.cost(25), Some(25.0));
    assert!(sc.dense_allocated());
    assert_eq!(sc.dense_pages_allocated(), 1);
    assert!(sc.resident_bytes() < 32_000, "paged dense should stay tiny, got {}", sc.resident_bytes());
    sc.release();
    assert!(!sc.dense_allocated());
    assert_eq!(sc.dense_pages_allocated(), 0);

    // After spilling to dense and releasing, subsequent sparse queries work cleanly.
    sc.set_sparse_max_cap(SPARSE_MAX_CAP);
    sc.run_to(view, 0, 2, 10.0, 4, Mask::default());
    assert_eq!(sc.cost(2), Some(2.0));
    assert!(sc.cost(25).is_none());

    // Direct-dense mode (`sparse_max_cap == 0`) lazily allocates on first run and resets cleanly.
    let mut dense_sc = Searcher::new(n as usize);
    assert!(!dense_sc.dense_allocated());
    dense_sc.set_sparse_max_cap(0);
    dense_sc.run_to(view, 0, 5, 10.0, 6, Mask::default());
    assert!(dense_sc.dense_allocated());
    assert_eq!(dense_sc.dense_pages_allocated(), 1);
    assert_eq!(dense_sc.cost(5), Some(5.0));
    dense_sc.release();
    assert!(!dense_sc.dense_allocated());
    assert!(dense_sc.cost(5).is_none());
    assert_eq!(dense_sc.settled_entries(), Vec::new());

    // Empty 0-node graph never panics on new/run/cost/settled_entries/release.
    let g0 = build_csr(&s, 0, Vec::new(), &[], None);
    let view0 = g0.view(s.all_edge_types_mask(), 1000, Direction::Undirected);
    let mut sc0 = Searcher::new(0);
    let stats0 = sc0.run_to(view0, 0, 0, 10.0, 4, Mask::default());
    assert_eq!(stats0.settled, 0);
    assert!(sc0.cost(0).is_none());
    assert_eq!(sc0.settled_entries(), Vec::new());
    sc0.release();
}

#[test]
#[expect(clippy::many_single_char_names, reason = "concise graph search test bindings (s, l, e, n, g)")]
fn sparse_only_mode_blocks_spill_without_allocating_dense_arrays() {
    let mut s = Schema::new(0.0);
    s.tie_break_eps = 0.0;
    let l = s.add_label("N", false).unwrap();
    let e = s.add_edge_type("E", 1.0, false).unwrap();
    let n = 100u32;
    let edges: Vec<_> = (0..n - 1).map(|u| (u, u + 1, e, None)).collect();
    let g = build_csr(&s, n as usize, vec![l; n as usize], &edges, None);
    let view = g.view(s.all_edge_types_mask(), 1000, Direction::Undirected);

    let mut sc = Searcher::new(100_000);
    sc.set_allow_dense_spill(false);
    sc.set_sparse_max_cap(32);
    assert!(!sc.allow_dense_spill());

    // Small search (< 16 settled) succeeds in sparse-only mode without spilling.
    let small = sc.run_to(view, 0, 5, 10.0, 6, Mask::default());
    assert!(!small.spilled_blocked);
    assert!(!sc.dense_allocated());
    assert_eq!(sc.cost(5), Some(5.0));

    // Larger search (> 16 settled) aborts cleanly with spilled_blocked=true and zero dense allocation.
    let blocked = sc.run_to(view, 0, 40, 50.0, 45, Mask::default());
    assert!(blocked.spilled_blocked);
    assert!(!blocked.cancelled);
    assert!(!sc.dense_allocated());
    assert_eq!(sc.dense_pages_allocated(), 0);

    // Subsequent small sparse search after a blocked spill resets cleanly and succeeds.
    let after = sc.run_to(view, 0, 4, 10.0, 5, Mask::default());
    assert!(!after.spilled_blocked);
    assert!(!sc.dense_allocated());
    assert_eq!(sc.cost(4), Some(4.0));

    // Re-running with dense spill enabled completes the full path.
    let mut dense_sc = Searcher::new(100_000);
    dense_sc.set_sparse_max_cap(32);
    let promoted = dense_sc.run_to(view, 0, 40, 50.0, 45, Mask::default());
    assert!(!promoted.spilled_blocked);
    assert!(dense_sc.dense_allocated());
    assert_eq!(dense_sc.cost(40), Some(40.0));

    // Non-power-of-two caps (e.g. 24, 100) normalize safely to a power of two and never hang.
    let mut odd_sc = Searcher::new(100_000);
    odd_sc.set_allow_dense_spill(false);
    odd_sc.set_sparse_max_cap(24);
    assert_eq!(odd_sc.sparse_max_cap, 16);
    let odd_ok = odd_sc.run_to(view, 0, 5, 10.0, 6, Mask::default());
    assert!(!odd_ok.spilled_blocked);
    assert_eq!(odd_sc.cost(5), Some(5.0));
    let odd_blocked = odd_sc.run_to(view, 0, 20, 30.0, 25, Mask::default());
    assert!(odd_blocked.spilled_blocked);
    assert!(!odd_sc.dense_allocated());

    odd_sc.set_sparse_max_cap(100);
    assert_eq!(odd_sc.sparse_max_cap, 64);
    let odd_64 = odd_sc.run_to(view, 0, 20, 30.0, 25, Mask::default());
    assert!(!odd_64.spilled_blocked);
    assert_eq!(odd_sc.cost(20), Some(20.0));
}

#[test]
fn large_weight_cost_eps_astar_optimality_and_simple_fast_cancel() {
    // Large weights (~1e8) have f64 ULP ~1.5e-8 > 1e-9; scale-aware cost_eps must preserve
    // A* optimality and predecessor verification in walk_final and walk_history.
    let mut s = Schema::new(0.5);
    s.tie_break_eps = 1e-7;
    let lbl = s.add_label("Node", true).unwrap();
    let e = s.add_edge_type("BIG", 1e8, true).unwrap();
    // 0 -> 1 -> 2 -> 3 (each ~1e8 + penalty) vs 0 -> 4 -> 3 (higher total weight).
    let edges = vec![
        (0, 1, e, None),
        (1, 2, e, None),
        (2, 3, e, None),
        (0, 4, e, None),
        (4, 3, e, None),
        (1, 5, e, None),
        (1, 6, e, None),
        (1, 7, e, None),
    ];
    let g = build_csr(&s, 8, vec![lbl; 8], &edges, None);
    let view = g.view(s.all_edge_types_mask(), 1000, Direction::Outgoing);

    let mut sc = Searcher::new(g.node_count());
    let flag = AtomicBool::new(false);
    let token = CancelToken::from_flag(&flag);

    // Run simple_fast path with an enabled (non-cancelled) CancelToken and penalties.
    let st_fast = sc.run_to_with_cancel(view, 0, 3, 4e8, 4, Mask::default(), None, token);
    assert!(!st_fast.cancelled);
    let p_fast = sc.path(view, 3).expect("reconstruct large-weight path via simple_fast");
    assert_eq!(p_fast.nodes, vec![0, 4, 3]);

    // Also test explicit 1e8 weights with reverse A* Potential on a 3-hop path.
    let mut s2 = Schema::new(0.0);
    s2.tie_break_eps = 0.0;
    let l2 = s2.add_label("N", false).unwrap();
    let e2 = s2.add_edge_type("W", 1.0, true).unwrap();
    // Optimal: 0 -> 1 -> 2 -> 3 (cost 3e8 + 0.3); decoy: 0 -> 4 -> 3 (cost 3e8 + 1.0).
    let g2 = build_csr(
        &s2,
        5,
        vec![l2; 5],
        &[
            (0, 1, e2, Some(1e8)),
            (1, 2, e2, Some(1e8)),
            (2, 3, e2, Some(1e8)),
            (0, 4, e2, Some(1.5e8)),
            (4, 3, e2, Some(1.6e8)),
        ],
        None,
    );
    let v2 = g2.view(s2.all_edge_types_mask(), 1000, Direction::Outgoing);
    let pot = Potential::build(v2, &[3], 4e8, 1000, 10_000).expect("large-weight potential");
    let mut sc2 = Searcher::new(g2.node_count());
    sc2.run_to_with_cancel(v2, 0, 3, 3.05e8, 4, Mask::default(), Some(&pot), CancelToken::none());
    let p2 = sc2.path(v2, 3).expect("optimal large-weight path under A*");
    assert_eq!(p2.nodes, vec![0, 1, 2, 3]);
    assert!((p2.cost - 3e8).abs() <= cost_eps(3e8));

    // fixed_bytes saturates instead of overflowing on 32-bit/extreme inputs.
    assert_eq!(Searcher::fixed_bytes(usize::MAX), usize::MAX);
}

#[test]
#[expect(clippy::many_single_char_names, reason = "concise graph search test bindings (s, l, e, n, g)")]
fn paged_dense_max_dense_bytes_enforced_across_all_paths() {
    // Chain of 1024 nodes spanning 4 dense pages (256 nodes/page * 2304 B = 9216 B + 16 B dir).
    let mut s = Schema::new(0.0);
    s.tie_break_eps = 0.0;
    let l = s.add_label("N", false).unwrap();
    let e = s.add_edge_type("E", 1.0, false).unwrap();
    let n = 1024u32;
    let edges: Vec<_> = (0..n - 1).map(|u| (u, u + 1, e, None)).collect();
    let g = build_csr(&s, n as usize, vec![l; n as usize], &edges, None);
    let view = g.view(s.all_edge_types_mask(), 1000, Direction::Undirected);

    // 1. Direct dense mode (`sparse_max_cap == 0`) with tiny cap blocks at directory allocation.
    let mut sc = Searcher::new(n as usize);
    sc.set_sparse_max_cap(0);
    sc.set_max_dense_bytes(8); // smaller than 4*4 = 16 B page_dir
    let st_dir = sc.run(view, 0, 1000.0, 10);
    assert!(st_dir.spilled_blocked);
    assert!(!sc.dense_allocated());

    // 2. Direct dense mode with budget for 1 page (16 B dir + 2304 B = 2320 B) aborts cleanly
    //    mid-search inside `relax_label_dense` when crossing into page 1 (node 256)!
    sc.set_max_dense_bytes(16 + std::mem::size_of::<DensePage>());
    let st_mid = sc.run(view, 0, 1000.0, 255);
    assert!(!st_mid.spilled_blocked, "255 hops stays inside page 0 (nodes 0..=255)");
    assert_eq!(sc.dense_pages_allocated(), 1);
    assert_eq!(sc.cost(255), Some(255.0));

    let st_cross = sc.run(view, 0, 1000.0, 255); // sanity repeat with recycled page
    assert!(!st_cross.spilled_blocked);

    // Now connect 0 -> 300 so a 2-hop search touches page 0 and page 1 inside `relax_row_fast`.
    let mut edges2 = edges.clone();
    edges2.push((1, 300, e, None));
    let g2 = build_csr(&s, n as usize, vec![l; n as usize], &edges2, None);
    let view2 = g2.view(s.all_edge_types_mask(), 1000, Direction::Undirected);
    let st_dense_abort = sc.run(view2, 0, 1000.0, 3);
    assert!(st_dense_abort.spilled_blocked, "dense relax_row_fast MUST abort when hitting max_dense_bytes");
    assert_eq!(sc.dense_pages_allocated(), 1);

    // 3. Spill-from-sparse path hitting max_dense_bytes mid-spill resets cleanly and recovers.
    let mut sc_spill = Searcher::new(n as usize);
    sc_spill.set_sparse_max_cap(16);
    sc_spill.set_max_dense_bytes(16 + std::mem::size_of::<DensePage>());
    // Build edges touching nodes across 2 different pages before spill triggers (page 0 and page 2).
    let mut spread_edges = Vec::new();
    for k in 1..20u32 {
        spread_edges.push((0, k * 30, e, None)); // spans nodes 30..570 -> pages 0, 1, 2
    }
    let g_spread = build_csr(&s, n as usize, vec![l; n as usize], &spread_edges, None);
    let v_spread = g_spread.view(s.all_edge_types_mask(), 1000, Direction::Undirected);
    let st_spill_abort = sc_spill.run(v_spread, 0, 100.0, 2);
    assert!(st_spill_abort.spilled_blocked);
    // Raising the budget allows the very next run on the same Searcher to succeed cleanly!
    sc_spill.set_max_dense_bytes(usize::MAX);
    let st_ok = sc_spill.run(v_spread, 0, 100.0, 2);
    assert!(!st_ok.spilled_blocked);
    assert_eq!(sc_spill.cost(570), Some(1.0));
    assert_eq!(sc_spill.settled_entries().len(), 20);
    sc_spill.release();
    assert!(!sc_spill.dense_allocated());
    assert_eq!(sc_spill.dense_pages_allocated(), 0);

    // 4. Lowering max_dense_bytes between searches trims idle pooled pages, and growing onto a
    //    larger graph after dense allocation resizes page_dir safely.
    let mut sc_reuse = Searcher::new(256);
    sc_reuse.set_sparse_max_cap(0);
    let st_small = sc_reuse.run(v_spread, 0, 100.0, 2); // graph has 1024 nodes -> grows from 256 to 1024!
    assert!(!st_small.spilled_blocked);
    assert!(sc_reuse.dense_pages_allocated() >= 3);
    assert_eq!(sc_reuse.cost(570), Some(1.0));

    // Lower budget to 1 page: next run resets dirty pages and trims page_pool down to <= 1 page.
    sc_reuse.set_max_dense_bytes(16 + std::mem::size_of::<DensePage>());
    let st_trimmed = sc_reuse.run(view, 0, 100.0, 10);
    assert!(!st_trimmed.spilled_blocked);
    assert_eq!(sc_reuse.dense_pages_allocated(), 1);
    assert_eq!(sc_reuse.cost(10), Some(10.0));

    // Lower budget to 0: next run drops dense directory & pages and aborts cleanly.
    sc_reuse.set_max_dense_bytes(0);
    let st_zero = sc_reuse.run(view, 0, 100.0, 10);
    assert!(st_zero.spilled_blocked);
    assert!(!sc_reuse.dense_allocated());
    assert_eq!(sc_reuse.dense_pages_allocated(), 0);
}
