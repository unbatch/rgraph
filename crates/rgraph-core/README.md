# `rgraph-core`

Memory-mapped CSR graph engine for exact hop-constrained weighted shortest paths, Yen's *k*-shortest simple paths, chronological and hop-typed queries, bounded CDC overlays, and local graph analytics.

Depends only on optional `memmap2` by default, and zero external crates under `default-features = false` (supports `wasm32-unknown-unknown` and buffer-backed embeds).

## Installation

```toml
[dependencies]
rgraph-core = "0.1.2"

# Zero-dependency buffer-backed mode (no memmap2, ready for wasm32):
# rgraph-core = { version = "0.1.2", default-features = false }
```

## Quick Example

```rust
use rgraph_core::delta::{DeltaEdge, DeltaLimits, DeltaOverlay};
use rgraph_core::hot_cols::EdgePredicate;
use rgraph_core::pack::open_snapshot_verified;
use rgraph_core::query::PairQuery;
use rgraph_core::search::Searcher;
use rgraph_core::temporal::{HopTemplate, TemporalBounds};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Pass verify = true when opening snapshots from external or untrusted storage
    let snap = open_snapshot_verified("mygraph.rgraph", true)?;
    snap.warm();

    let alice = snap.resolve_ref("Person:p_alice").expect("alice");
    let acc1 = snap.resolve_ref("Account:acc_1001").expect("acc_1001");
    let acc2 = snap.resolve_ref("Account:acc_2002").expect("acc_2002");

    // Optional bounded CDC overlay (empty overlay costs one Option check)
    let mut delta = DeltaOverlay::with_limits(DeltaLimits::default());
    let wire = snap.schema.edge_type_by_name("TRANSFERS_TO").unwrap();
    delta.add_edge(
        DeltaEdge::new(acc1, acc2, wire)
            .with_weight(0.5)
            .with_timestamp(1_700_001_500)
            .with_amount(5000.0),
    )?;

    let predicate = EdgePredicate::new().with_min_ts(1_700_000_000).with_min_amount(1000.0);
    let temporal = TemporalBounds::monotonic().with_max_gap(86_400);
    let template = HopTemplate::parse(&snap.schema, "HAS_ACCOUNT:Account,TRANSFERS_TO:Account")?;

    let view = snap
        .view_profile("default")
        .unwrap()
        .with_delta(&delta)
        .with_filter(predicate);

    let mut searcher = Searcher::new(snap.graph.node_count());
    let (best, _stats) = PairQuery::new(alice, acc2)
        .max_hops(4)
        .cost_cap(20.0)
        .temporal(temporal)
        .hop_template(&template)
        .run(&mut searcher, view);

    println!("Best path: {best:?}");
    Ok(())
}
```

## Modules

| Module | Responsibility |
|---|---|
| `engine` | Shared `QueryEngine`, `QuerySpec`, `ResolvedQuery`, `DeltaMutation`, and delta-aware hydration |
| `query` | Query builders: `PairQuery`, `YenQuery`, `EnumerateQuery`, `ExpandQuery`, `ReachQuery`, `MeetQuery`, `CyclesQuery`, `PprQuery` |
| `pack` | `RGRAPH01` mmap/buffer open, verification, atomic write, and `refresh_snapshot_edges` |
| `hot_cols` | `EdgePredicate` and `PredicateFilter` over built-in and named typed hot columns |
| `temporal` | `TemporalBounds` (Pareto-minimal Bellman-Ford / stage-DAG A*) and `HopTemplate` |
| `delta` | Bounded `DeltaOverlay` (edge additions, base-CSR tombstones, node attribute patches) |
| `accel` | Opt-in Tier 2 `ProfileAccelerator` (`8 B/arc` weight-sorted CSR projections + `AccelScratch`) |
| `components` | Parallel lock-free Afforest weakly connected components |
| `label_index` | Zero-copy 16-bit Roaring `LabelIndex` (Array, Bitset, and Run containers) |
| `ingest` / `external_build` | In-memory `NodeArena` and disk-spilling external merge-sort CSV/TSV/JSONL builders |

## Examples, Tests, and Benchmarks

```bash
cargo run -p rgraph-core --example custom_filter
cargo test -p rgraph-core --no-default-features
cargo bench -p rgraph-core --bench engine_bench
```

## Documentation

[Architecture](https://github.com/unbatch/rgraph/blob/main/docs/architecture.md) · [Benchmarks](https://github.com/unbatch/rgraph/blob/main/docs/benchmarks.md) · [Wiki: Architecture](https://github.com/unbatch/rgraph/wiki/Architecture) · [Wiki: RGRAPH01 Format](https://github.com/unbatch/rgraph/wiki/RGRAPH01-Binary-Format)
