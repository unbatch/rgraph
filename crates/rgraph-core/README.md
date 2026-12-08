# `rgraph-core`

Zero-bloat, memory-mapped CSR graph engine for exact hop-constrained weighted shortest paths, Yen's *k*-shortest simple paths, chronological & hop-typed AML queries, hybrid CDC overlays, and local analytics on 100M+ node graphs.

- **Minimal dependencies**: depends **only on optional `memmap2`** by default, and **zero external dependencies** with `default-features = false` (ready for `wasm32-unknown-unknown` and embedded targets).
- **Single-file `RGRAPH01` snapshots**: unconditional header + section directory checksum, adaptive `u32`/`u64` CSR offsets, `(etype, target)`-sorted rows, SSE4.2 / slice-by-8 CRC32C checksums, built-in and extensible named typed hot columns (`i64`/`u32`/`f32`/`f64`), zero-copy compressed Roaring/bitpacked `LabelIndex`, and cold string-dictionary attributes.

## Installation

```toml
[dependencies]
rgraph-core = "0.1.2"

# Zero-dependency buffer-backed mode (no memmap2, ideal for wasm32):
# rgraph-core = { version = "0.1.2", default-features = false }
```

## Quick Example

```rust
use rgraph_core::delta::{DeltaEdge, DeltaLimits, DeltaOverlay};
use rgraph_core::hot_cols::EdgePredicate;
use rgraph_core::pack::open_snapshot_verified;
use rgraph_core::query::{PairQuery, YenQuery};
use rgraph_core::search::Searcher;
use rgraph_core::temporal::{HopTemplate, TemporalBounds};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Verify checksums + structural invariants when opening untrusted snapshots
    let snap = open_snapshot_verified("mygraph.rgraph", true)?;
    snap.warm();

    let alice = snap.resolve_ref("Person:p_alice").expect("alice");
    let acc2 = snap.resolve_ref("Account:acc_2002").expect("acc_2002");

    // Optional bounded CDC overlay (zero overhead when empty)
    let mut delta = DeltaOverlay::with_limits(DeltaLimits::default());
    let wire_type = snap.schema.edge_type_by_name("TRANSFERS_TO").unwrap();
    delta.add_edge(
        DeltaEdge::new(alice, acc2, wire_type)
            .with_timestamp(1_700_002_000)
            .with_amount(5000.0),
    )?;

    // Push numeric predicates + chronological bounds + hop template into the search loop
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

    let (top_k, _yen_stats) = YenQuery::new(alice, acc2, 3)
        .max_hops(4)
        .cost_cap(20.0)
        .run(&mut searcher, snap.view_profile("default").unwrap());
    println!("Top-k count: {}", top_k.len());
    Ok(())
}
```

## Key Modules

- `engine` — shared `QueryEngine` / `QuerySpec` / `ResolvedQuery` / `DeltaMutation` facade and delta-aware structured hydration
- `accel` — opt-in Tier 2 `ProfileAccelerator` (`8 B/arc` weight-sorted sequential CSR projections + `AccelScratch`) with exact `Path` parity
- `pack` — `open_snapshot_verified`, `open_snapshot_from_bytes`, `open_snapshot_from_vec`, `write_snapshot_with_options`, `refresh_snapshot_edges`, `inspect_snapshot`
- `external_build` — disk-spilling `ExternalCsrBuilder`, `ChunkedStringDictBuilder`, `StagedNodeAttrs`, `external_import_csv`, `external_import_jsonl`
- `label_index` — zero-copy compressed Roaring/bitpacked `LabelIndex` (Array/Bitset/Run 16-bit containers)
- `query` — ergonomic builders: `PairQuery`, `YenQuery`, `EnumerateQuery`, `ExpandQuery`, `ReachQuery`, `MeetQuery`, `CyclesQuery`, `PprQuery`
- `hot_cols` — `EdgePredicate` / `PredicateFilter` over built-in and extensible named typed hot columns (`NamedHotCol`, `NamedHotPredicate`)
- `temporal` — `TemporalBounds` (Pareto-minimal Bellman-Ford / stage-DAG A*) and `HopTemplate`
- `delta` — `DeltaOverlay` in-memory edge additions, base-CSR tombstones, and node attribute patches
- `components` — parallel lock-free Afforest weakly connected components
- `ingest` — low-RAM `NodeArena` CSV/TSV/JSONL importers and synthetic generator

## Custom Filters & Benchmarks

```bash
# Run custom HopFilter + PathFilter + Direction::Schema + CancelToken example
cargo run -p rgraph-core --example custom_filter

# Run zero-dependency microbenchmarks
cargo bench -p rgraph-core --bench engine_bench

# Verify zero-dependency build
cargo test -p rgraph-core --no-default-features
```

See [Architecture & `RGRAPH01` Format](https://github.com/unbatch/rgraph/blob/main/docs/architecture.md) and [Benchmarks](https://github.com/unbatch/rgraph/blob/main/docs/benchmarks.md) for deep dives.
