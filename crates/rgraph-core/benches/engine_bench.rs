//! Zero-extra-dependency benchmark suite for `rgraph` core algorithms.
//!
//! Run with:
//! ```bash
//! cargo bench
//! ```

use std::hint::black_box;
use std::time::Instant;

use rgraph_core::components;
use rgraph_core::enumerate::{self, Bounds};
use rgraph_core::expand;
use rgraph_core::graph::{CancelToken, NoopPathFilter};
use rgraph_core::hash::{crc32c, fnv1a_64};
use rgraph_core::hot_cols::EdgePredicate;
use rgraph_core::ingest::{SynthConfig, generate_synthetic};
use rgraph_core::schema::Direction;
use rgraph_core::search::{Mask, Potential, Searcher};
use rgraph_core::yen;

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    #[expect(
        clippy::cast_sign_loss,
        clippy::cast_possible_truncation,
        clippy::cast_precision_loss,
        reason = "benchmark sample count and clamped percentile index fit cleanly in f64/usize"
    )]
    let idx = ((sorted.len() as f64 - 1.0) * p.clamp(0.0, 1.0)).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn report(name: &str, mut samples_us: Vec<f64>) {
    samples_us.sort_by(f64::total_cmp);
    #[expect(clippy::cast_precision_loss, reason = "benchmark sample count is small enough for exact f64 conversion")]
    let mean = samples_us.iter().sum::<f64>() / samples_us.len().max(1) as f64;
    let p50 = percentile(&samples_us, 0.50);
    let p95 = percentile(&samples_us, 0.95);
    let p99 = percentile(&samples_us, 0.99);
    println!(
        "{name:<32} n={:<4} mean={mean:>8.1} us  p50={p50:>8.1} us  p95={p95:>8.1} us  p99={p99:>8.1} us",
        samples_us.len()
    );
}

fn main() {
    const NODES: u32 = 50_000;
    let nodes = NODES as usize;
    let t_gen = Instant::now();
    let snap = generate_synthetic(&SynthConfig {
        node_count: nodes,
        avg_degree: 10.0,
        hub_count: 10,
        seed: 42,
        include_attrs: false,
        dataset: "bench-50k".into(),
        schema: None,
    });
    #[expect(clippy::cast_precision_loss, reason = "byte count converted to MiB for benchmark summary display")]
    let hot_mib = snap.hot_bytes() as f64 / (1024.0 * 1024.0);
    println!(
        "Graph: {} nodes, {} edges (generated in {:.1} ms, hot={hot_mib:.2} MiB)",
        snap.graph.node_count(),
        snap.provenance.edge_count,
        t_gen.elapsed().as_secs_f64() * 1000.0,
    );

    let g = &snap.graph;
    let mask = snap.schema.all_edge_types_mask();
    let view = g.view(mask, 2_000, Direction::Undirected);
    let mut searcher = Searcher::new(g.node_count());

    let pairs: Vec<(u32, u32)> = (0..100u32).map(|i| ((i * 397 + 17) % NODES, (i * 991 + 503) % NODES)).collect();

    // 1. Single shortest path (without reverse A* potential).
    let mut s_pair = Vec::with_capacity(pairs.len());
    for &(u, v) in &pairs {
        let t0 = Instant::now();
        let _ = searcher.run_to(view, u, v, 18.0, 6, Mask::default());
        let path = searcher.path(view, v);
        black_box(path.as_ref().map(|p| p.cost));
        s_pair.push(t0.elapsed().as_secs_f64() * 1e6);
    }
    report("pair (no potential, h<=6)", s_pair);

    // 2. Single shortest path (with reverse A* potential).
    let mut s_astar = Vec::with_capacity(pairs.len());
    for &(u, v) in &pairs {
        let t0 = Instant::now();
        let pot = Potential::build(view, &[v], 9.0, 65_536, 500_000);
        let _ = searcher.run_to_with_cancel(view, u, v, 18.0, 6, Mask::default(), pot.as_ref(), CancelToken::none());
        let path = searcher.path(view, v);
        black_box(path.as_ref().map(|p| p.cost));
        s_astar.push(t0.elapsed().as_secs_f64() * 1e6);
    }
    report("pair (with A* pot, h<=6)", s_astar);

    // 3. Yen's k=5 shortest simple paths.
    let mut s_yen = Vec::with_capacity(40);
    for &(u, v) in &pairs[..40] {
        let t0 = Instant::now();
        let (paths, _) = yen::run(&mut searcher, view, &NoopPathFilter, u, v, 5, 18.0, 6, 50);
        black_box(paths.len());
        s_yen.push(t0.elapsed().as_secs_f64() * 1e6);
    }
    report("yen (k=5, h<=6)", s_yen);

    // 4. Shortest-hop path enumeration.
    let mut s_enum = Vec::with_capacity(40);
    for &(u, v) in &pairs[..40] {
        let t0 = Instant::now();
        let out = enumerate::enumerate(
            view,
            &NoopPathFilter,
            u,
            v,
            Bounds { min_hops: 1, max_hops: 5, limit: 20, shortest_only: true, budget: 200_000 },
        );
        black_box(out.paths.len());
        s_enum.push(t0.elapsed().as_secs_f64() * 1e6);
    }
    report("enumerate (shortest, h<=5)", s_enum);

    // 5. 2-hop induced neighbourhood expansion.
    let mut s_exp = Vec::with_capacity(50);
    for &(u, _) in &pairs[..50] {
        let t0 = Instant::now();
        let out = expand::neighbourhood(view, u, 2, 200);
        black_box(out.edges.len());
        s_exp.push(t0.elapsed().as_secs_f64() * 1e6);
    }
    report("expand (depth=2, limit=200)", s_exp);

    // 6. Weakly connected components (full 50k graph).
    let mut s_cc = Vec::with_capacity(5);
    for _ in 0..5 {
        let t0 = Instant::now();
        let cc = components::compute(view);
        black_box(cc.count());
        s_cc.push(t0.elapsed().as_secs_f64() * 1e6);
    }
    report("components (full 50k graph)", s_cc);

    // 7. Sorted-CSR single-type expand & EdgePredicate pushdown.
    let single_type_view = g.view(1u64 << 0, 2_000, Direction::Undirected);
    let mut s_exp_sorted = Vec::with_capacity(50);
    for &(u, _) in &pairs[..50] {
        let t0 = Instant::now();
        let out = expand::neighbourhood(single_type_view, u, 2, 200);
        black_box(out.edges.len());
        s_exp_sorted.push(t0.elapsed().as_secs_f64() * 1e6);
    }
    report("expand sorted-CSR (1 type)", s_exp_sorted);

    bench_predicate_pushdown(nodes, mask, &pairs[..50]);
    bench_checksums();
}

fn bench_predicate_pushdown(nodes: usize, mask: u64, pairs: &[(u32, u32)]) {
    let mut hot_snap = generate_synthetic(&SynthConfig {
        node_count: nodes,
        avg_degree: 10.0,
        hub_count: 10,
        seed: 42,
        include_attrs: false,
        dataset: "bench-50k-hot".into(),
        schema: None,
    });
    let arc_count = hot_snap.graph.arc_count();
    let arc_ts: Vec<i64> = (0..arc_count).map(|i| 1_700_000_000 + i64::try_from(i % 10_000).unwrap_or(0)).collect();
    let arc_amt: Vec<f64> = (0..arc_count).map(|i| f64::from(u32::try_from((i * 37) % 10_000).unwrap_or(0))).collect();
    hot_snap.graph.set_arc_timestamps(arc_ts);
    hot_snap.graph.set_arc_amounts(arc_amt);
    let pred = EdgePredicate { min_ts: Some(1_700_005_000), min_amount: Some(5_000.0), ..Default::default() };
    let pred_view = hot_snap.graph.view(mask, 2_000, Direction::Undirected).with_filter(pred);
    let mut samples = Vec::with_capacity(pairs.len());
    for &(u, _) in pairs {
        let t0 = Instant::now();
        let out = expand::neighbourhood(pred_view, u, 2, 200);
        black_box(out.edges.len());
        samples.push(t0.elapsed().as_secs_f64() * 1e6);
    }
    report("expand predicate pushdown", samples);
}

fn bench_checksums() {
    // CRC32C vs FNV-1a-64 checksum throughput (16 MiB deterministic buffer).
    const BUF_MIB: u32 = 16;
    const SAMPLES: u32 = 20;
    let buf: Vec<u8> = (0..(BUF_MIB as usize * 1024 * 1024))
        .map(|i| u8::try_from((i.wrapping_mul(131).wrapping_add(7)) & 0xff).unwrap_or(0))
        .collect();
    let mut crc_samples = Vec::with_capacity(SAMPLES as usize);
    let mut fnv_samples = Vec::with_capacity(SAMPLES as usize);
    for _ in 0..SAMPLES {
        let t0 = Instant::now();
        black_box(crc32c(black_box(&buf)));
        crc_samples.push(t0.elapsed().as_secs_f64() * 1e6);

        let t1 = Instant::now();
        black_box(fnv1a_64(black_box(&buf)));
        fnv_samples.push(t1.elapsed().as_secs_f64() * 1e6);
    }
    let sample_count = f64::from(SAMPLES);
    let crc_mean_s = (crc_samples.iter().sum::<f64>() / sample_count) * 1e-6;
    let fnv_mean_s = (fnv_samples.iter().sum::<f64>() / sample_count) * 1e-6;
    let payload_gib = f64::from(BUF_MIB) / 1024.0;
    report("checksum crc32c (16 MiB)", crc_samples);
    report("checksum fnv1a_64 (16 MiB)", fnv_samples);
    println!(
        "Checksum throughput: CRC32C={:.2} GiB/s, FNV-1a-64={:.2} GiB/s ({:.1}x)",
        payload_gib / crc_mean_s,
        payload_gib / fnv_mean_s,
        fnv_mean_s / crc_mean_s
    );
}
