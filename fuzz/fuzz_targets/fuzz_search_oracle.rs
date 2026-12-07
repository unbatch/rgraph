#![no_main]

use libfuzzer_sys::fuzz_target;
use rgraph_core::expand;
use rgraph_core::graph::{NoopPathFilter, build_csr};
use rgraph_core::schema::{Direction, Schema};
use rgraph_core::search::{Mask, Potential, Searcher};
use rgraph_core::yen;

fuzz_target!(|data: &[u8]| {
    if data.len() < 8 {
        return;
    }
    let n = ((data[0] as usize) % 10) + 2;
    let et_count = ((data[1] as usize) % 3) + 1;
    let dir = match data[2] % 4 {
        0 => Direction::Undirected,
        1 => Direction::Outgoing,
        2 => Direction::Incoming,
        _ => Direction::Schema,
    };
    let max_hops = (data[3] % 4) + 1;
    let cost_cap = f64::from((data[4] % 12) + 1);
    let src = u32::from(data[5]) % (n as u32);
    let dst = u32::from(data[6]) % (n as u32);

    let mut schema = Schema::new(if data[7] & 1 != 0 { 0.25 } else { 0.0 });
    let lbl = schema.add_label("N", data[7] & 2 != 0).unwrap();
    for i in 0..et_count {
        let base = 0.5 + f64::from((data[7].wrapping_add(i as u8)) % 4) * 0.5;
        let directed = (data[7] >> (i + 2)) & 1 != 0;
        schema.add_edge_type(format!("E{i}"), base, directed).unwrap();
    }

    let mut edges = Vec::new();
    for chunk in data[8..].chunks_exact(4).take(48) {
        let u = u32::from(chunk[0]) % (n as u32);
        let v = u32::from(chunk[1]) % (n as u32);
        let et = chunk[2] % (et_count as u8);
        let w = if chunk[3] & 1 != 0 { Some(f32::from((chunk[3] >> 1) % 8 + 1) * 0.25) } else { None };
        edges.push((u, v, et, w));
    }

    let g = build_csr(&schema, n, vec![lbl; n], &edges, None);
    let view = g.view(schema.all_edge_types_mask(), 1_000, dir);

    let mut sc_sparse = Searcher::new(n);
    let mut sc_dense = Searcher::new(n);
    sc_dense.set_sparse_max_cap(0);

    let pot = Potential::build(view, &[dst], cost_cap * 0.5, 1_024, 8_192);
    let _ = sc_sparse.run_to_with_cancel(
        view,
        src,
        dst,
        cost_cap,
        max_hops,
        Mask::default(),
        pot.as_ref(),
        rgraph_core::CancelToken::none(),
    );
    let _ = sc_dense.run_to(view, src, dst, cost_cap, max_hops, Mask::default());

    let c_sparse = sc_sparse.cost(dst);
    let c_dense = sc_dense.cost(dst);
    assert_eq!(c_sparse.is_some(), c_dense.is_some());
    if let (Some(a), Some(b)) = (c_sparse, c_dense) {
        assert!((a - b).abs() < 1e-7, "sparse={a} dense={b}");
    }

    let (ranked, _) = yen::run(&mut sc_sparse, view, &NoopPathFilter, src, dst, 3, cost_cap, max_hops, 30);
    for w in ranked.windows(2) {
        assert!(w[0].path.cost <= w[1].path.cost + 1e-9);
    }
    let _ = expand::neighbourhood(view, src, 2, n);
});
