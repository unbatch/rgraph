# `rgraph-cli` (`rgraph`)

Standalone CLI binary with 20 subcommands for building, compressing (`compress`/`decompress`), refreshing, inspecting, querying, analyzing, and benchmarking `RGRAPH01` snapshots (including `--trusted-open`, `--compress-csr`, `--id-mode dense-u32`, `--no-header`, and multi-member `.gz` shard streaming).

## Build

```bash
# Default build (rgraph-core + memmap2 + flate2)
cargo build --release -p rgraph-cli

# With optional streaming Apache Parquet importer
cargo build --release -p rgraph-cli --features parquet
```

## Subcommands

| Group | Commands |
|---|---|
| Build & maintenance | `generate`, `import`, `compress`, `decompress`, `refresh`, `inspect` |
| Entity lookup | `find`, `node` |
| Pathfinding & enumeration | `path`, `yens`, `shortest`, `pattern`, `expand`, `cross` |
| Analytics & WCC | `reach`, `meet`, `cycles`, `ppr`, `components` |
| Benchmarking | `bench` |

Run `rgraph help <COMMAND>` or `rgraph <COMMAND> --help` for full flag details.

## Quick Examples

### Build, Import, Refresh, and Inspect

```bash
# Synthetic snapshot
rgraph generate --nodes 50000 --avg-degree 12 --out demo.rgraph

# CSV / TSV / JSONL import (auto-populates hot ts/amount/code/score sections)
rgraph import \
  --nodes examples/nodes.csv \
  --edges examples/edges.csv \
  --schema examples/schema.toml \
  --string-cols country,currency \
  --skip-dangling --dedup-nodes \
  --out mygraph.rgraph

# Edge-list-only import (auto-creates nodes and infers schema)
rgraph import --edges examples/edges.csv --out quick.rgraph

# Streaming Parquet (--features parquet) or disk-spilling external merge-sort (>RAM)
rgraph import --format parquet --nodes nodes.parquet --edges edges.parquet --schema examples/schema.toml --out graph.rgraph
rgraph import --nodes nodes.csv --edges edges.csv --schema examples/schema.toml \
  --external --spill-dir /tmp/rgraph-spill --memory-budget-mb 4096 --partitions 32 --out huge.rgraph

# Replace selected edge types and verify checksums
rgraph refresh mygraph.rgraph --edges examples/edges.csv --types TRANSFERS_TO --out mygraph-v2.rgraph
rgraph inspect mygraph.rgraph --verify
```

> **Note on `refresh`:** Built-in hot edge columns (`timestamp`, `amount`) are preserved on untouched edge types; replacement edges receive missing sentinels (`i64::MIN`, `f64::NAN`) in built-in hot edge columns while keeping all columns in cold `EdgeAttrs`. Use `rgraph import` if refreshed edge types need hot-column predicate pushdown.

### Query, Analytics, and Export

```bash
# Entity search and node inspection
rgraph find demo.rgraph "Organization" --limit 10
rgraph find demo.rgraph --top-degree --limit 10
rgraph node demo.rgraph "#5" --attrs

# Shortest path, Yen's k-shortest, enumeration, and expansion (--format text|json|dot|mermaid)
rgraph path demo.rgraph "#5" "#120" --max-hops 6 --cost-cap 18.0 --attrs
rgraph yens demo.rgraph "#5" "#120" -k 5 --format mermaid
rgraph shortest demo.rgraph "#5" "#120" --max-hops 6 --limit 10
rgraph pattern demo.rgraph "#5" "#120" --min-hops 2 --max-hops 4 --limit 10
rgraph expand demo.rgraph "#5" --depth 2 --limit 40 --format dot > sub.dot

# Chronological, amount, and named hot-column pushdown
rgraph path mygraph.rgraph Person:p_alice Account:acc_2002 \
  --min-ts 1700000000 --min-amount 1000 --monotonic --max-gap 86400 \
  --hop-template "HAS_ACCOUNT:Account,TRANSFERS_TO:Account" --attrs
rgraph path custom.rgraph Person:p_alice Account:acc_2002 \
  --allowed-node-codes 10,20 --max-node-score 0.85 \
  --named-pred arc:fee:f64:..5.0 --named-pred node:tier:u32:in=1,2

# Analytics, batch cross-product, WCC, and benchmark
rgraph reach demo.rgraph "#5" --max-hops 3 --cost-cap 12.0 --limit 30
rgraph meet demo.rgraph --seeds "#5,#120,#42" --min-seeds 2 --max-hops 4
rgraph cycles demo.rgraph "#5" --min-hops 2 --max-hops 5 --format mermaid
rgraph ppr demo.rgraph --seeds "#5" --alpha 0.15 --eps 1e-4 --limit 20
rgraph cross demo.rgraph --left "#1,#2,#3" --right "#50,#60" --max-hops 6 --threads 4
rgraph components demo.rgraph --top 5 --json
rgraph bench demo.rgraph --queries 200 -k 3
```

## Documentation

[Wiki: Ingestion & CLI Reference](https://github.com/unbatch/rgraph/wiki/Ingestion-and-CLI-Reference) · [Examples](https://github.com/unbatch/rgraph/blob/main/examples/README.md) · [Benchmarks](https://github.com/unbatch/rgraph/blob/main/docs/benchmarks.md)
