# `rgraph-core`

Memory-mapped CSR graph engine for exact hop-constrained weighted shortest paths, Yen's *k*-shortest simple paths, chronological and hop-typed queries, bounded CDC overlays, and local graph analytics on 100M+ node graphs.

- **Dependencies**: depends only on optional `memmap2` by default, and zero external crates with `default-features = false` (supports `wasm32-unknown-unknown` and buffer-backed embeds).
- **Storage format**: single-file `RGRAPH01` snapshots with unconditional header/directory checksum, adaptive `u32`/`u64` CSR offsets, sorted `(etype, target)` rows, SSE4.2 / slice-by-8 CRC32C checksums, built-in and named typed hot columns (`i64`/`u32`/`f32`/`f64`), zero-copy Roaring `LabelIndex`, and string-dictionary cold attributes.

## Installation

```toml
[dependencies]
rgraph-core = "0.1.2"

# Zero-dependency buffer-backed mode (no memmap2, ready for wasm32):
# rgraph-core = { version = "0.1.2", default-features = false }
```

## Example

```rust
use rgraph_core::delta::{DeltaEdge, DeltaLimits, DeltaOverlay};
use rgraph_core::hot_cols::EdgePredicate;
use rgraph_core::pack::open_snapshot_verified;
use rgraph_core::query::{PairQuery, YenQuery};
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
    let wire_type = snap.schema.edge_type_by_name("TRANSFERS_TO").unwrap();
    delta.add_edge(
        DeltaEdge::new(acc1, acc2, wire_type)
            .with_weight(0.5)
            .with_timestamp(1_700_001_500)
            .with_amount(5000.0),
    )?;

    // Push numeric predicates, chronological bounds, and hop template into the search loop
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

## Modules

| Module | Responsibility |
|---|---|
| `engine` | Shared `QueryEngine`, `QuerySpec`, `ResolvedQuery`, `DeltaMutation`, and delta-aware hydration |
| `accel` | Opt-in Tier 2 `ProfileAccelerator` (`8 B/arc` weight-sorted CSR projections + `AccelScratch`) |
| `pack` | `open_snapshot_verified`, `open_snapshot_from_bytes`, `open_snapshot_from_vec`, `write_snapshot_with_options`, `refresh_snapshot_edges`, `inspect_snapshot` |
| `external_build` | Disk-spilling `ExternalCsrBuilder`, `ChunkedStringDictBuilder`, `StagedNodeAttrs`, `external_import_csv`, `external_import_jsonl` |
| `label_index` | Zero-copy 16-bit Roaring `LabelIndex` (Array, Bitset, and Run containers) |
| `query` | Query builders: `PairQuery`, `YenQuery`, `EnumerateQuery`, `ExpandQuery`, `ReachQuery`, `MeetQuery`, `CyclesQuery`, `PprQuery` |
| `hot_cols` | `EdgePredicate` / `PredicateFilter` over built-in and named typed hot columns (`NamedHotCol`, `NamedHotPredicate`) |
| `temporal` | `TemporalBounds` (Pareto-minimal Bellman-Ford / stage-DAG A*) and `HopTemplate` |
| `delta` | Bounded `DeltaOverlay` for edge additions, base-CSR tombstones, and node attribute patches |
| `components` | Parallel lock-free Afforest weakly connected components |
| `ingest` | Low-RAM `NodeArena` CSV/TSV/JSONL importers and synthetic graph generator |

## Examples and Benchmarks

```bash
# Custom HopFilter + PathFilter + Direction::Schema + CancelToken example
cargo run -p rgraph-core --example custom_filter

# Built-in microbenchmarks
cargo bench -p rgraph-core --bench engine_bench

# Zero-dependency build verification
cargo test -p rgraph-core --no-default-features
```

See [Architecture and `RGRAPH01` Format](https://github.com/unbatch/rgraph/blob/main/docs/architecture.md) and [Benchmarks](https://github.com/unbatch/rgraph/blob/main/docs/benchmarks.md) for format specifications and measurements.
