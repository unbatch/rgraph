# `rgraph-cli` (`rgraph`)

Standalone CLI binary with 18 subcommands for building, refreshing, inspecting, querying, analyzing, and benchmarking `RGRAPH01` snapshots.

## Build

```bash
# Default build (depends only on rgraph-core + memmap2)
cargo build --release -p rgraph-cli

# With optional streaming Apache Parquet importer
cargo build --release -p rgraph-cli --features parquet
```

## Command Reference

### Build, Refresh, and Inspect

```bash
# Generate a deterministic synthetic snapshot
rgraph generate --nodes 50000 --avg-degree 12 --out demo.rgraph

# Import nodes + edges from CSV, TSV, or JSONL (auto-populates hot ts/amount/code/score sections)
rgraph import \
  --nodes examples/nodes.csv \
  --edges examples/edges.csv \
  --schema examples/schema.toml \
  --string-cols country,currency \
  --skip-dangling --dedup-nodes \
  --out mygraph.rgraph

# Edge-list-only import (auto-creates nodes and infers schema)
rgraph import --edges examples/edges.csv --out quick.rgraph

# Streaming Apache Parquet import (requires --features parquet)
rgraph import --format parquet --nodes nodes.parquet --edges edges.parquet --schema examples/schema.toml --out graph.rgraph

# Disk-spilling external merge-sort CSR import for >RAM graphs (CSV/TSV/JSONL/Parquet)
rgraph import --nodes nodes.csv --edges edges.csv --schema examples/schema.toml \
  --external --spill-dir /tmp/rgraph-spill --memory-budget-mb 4096 --partitions 32 \
  --out huge-graph.rgraph

# Replace selected edge types while preserving node IDs, keys, names, and node attributes
rgraph refresh mygraph.rgraph --edges examples/edges.csv --types TRANSFERS_TO --out mygraph-v2.rgraph

# Inspect header, embedded schema, sections, and verify parallel CRC32C / FNV-1a checksums
rgraph inspect mygraph.rgraph --verify
```

> **Note on `refresh`:** `rgraph refresh` preserves built-in hot edge columns (`timestamp`, `amount`) on untouched edge types. Replacement edges receive missing sentinels (`i64::MIN`, `f64::NAN`) in built-in hot edge columns while keeping their columns in cold `EdgeAttrs`. Use a full `rgraph import` when refreshed edge types require hot-column predicate pushdown.

### Entity Search and Pathfinding

```bash
# Search nodes by key/name substring or list highest-degree hubs
rgraph find demo.rgraph "Organization" --limit 10
rgraph find demo.rgraph --top-degree --limit 10
rgraph node demo.rgraph "#5" --attrs

# Weighted shortest path and Yen's k-shortest (--format text|json|dot|mermaid)
rgraph path demo.rgraph "#5" "#120" --max-hops 6 --cost-cap 18.0 --attrs
rgraph yens demo.rgraph "#5" "#120" -k 5 --format mermaid

# Chronological + amount pushdown + hop-typed template on examples/ mygraph.rgraph
rgraph path mygraph.rgraph Person:p_alice Account:acc_2002 \
  --min-ts 1700000000 --min-amount 1000 \
  --monotonic --max-gap 86400 \
  --hop-template "HAS_ACCOUNT:Account,TRANSFERS_TO:Account" --attrs

# Node hot codes/scores and extensible named hot-column predicates
rgraph path custom.rgraph Person:p_alice Account:acc_2002 \
  --allowed-node-codes 10,20 --max-node-score 0.85 \
  --named-pred arc:fee:f64:..5.0 --named-pred node:tier:u32:in=1,2 \
  --named-pred-json '{"name":"epoch","scope":"arc","type":"i64","min":1700000000}'

# Enumerate minimum-hop paths or [min-hops..=max-hops] patterns
rgraph shortest demo.rgraph "#5" "#120" --max-hops 6 --limit 10
rgraph pattern demo.rgraph "#5" "#120" --min-hops 2 --max-hops 4 --limit 10

# Induced k-hop neighbourhood expansion
rgraph expand demo.rgraph "#5" --depth 2 --limit 40 --format dot > sub.dot
```

### Analytics, Cross-Product, and Benchmarking

```bash
# Reachability tree, multi-seed bridges, simple cycles, Local Push PPR
rgraph reach demo.rgraph "#5" --max-hops 3 --cost-cap 12.0 --limit 30 --attrs
rgraph meet demo.rgraph --seeds "#5,#120,#42" --min-seeds 2 --max-hops 4
rgraph cycles demo.rgraph "#5" --min-hops 2 --max-hops 5 --format mermaid
rgraph ppr demo.rgraph --seeds "#5" --alpha 0.15 --eps 1e-4 --limit 20

# Multi-threaded left x right cross-product (inline CSV, @file, file path, or `-` stdin)
rgraph cross demo.rgraph --left "#1,#2,#3" --right "#50,#60" --max-hops 6 --threads 4

# Parallel Afforest weakly connected components and built-in benchmark
rgraph components demo.rgraph --top 5 --json
rgraph bench demo.rgraph --queries 200 -k 3
```

Run `rgraph help <COMMAND>` or `rgraph <COMMAND> --help` for full flag details.
