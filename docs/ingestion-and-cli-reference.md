# Ingestion & CLI Reference

The `rgraph` CLI (`crates/rgraph-cli`) provides 20 subcommands for building, compressing, refreshing, inspecting, querying, analyzing, and benchmarking `RGRAPH01` snapshots.

## Subcommand Overview

| Group | Subcommands |
|---|---|
| Build & maintenance | `generate`, `import`, `compress`, `decompress`, `refresh`, `inspect` |
| Entity lookup | `find`, `node` |
| Pathfinding & enumeration | `path`, `yens`, `shortest`, `pattern`, `expand`, `cross` |
| AML & analytics | `reach`, `meet`, `cycles`, `ppr`, `components` |
| Benchmarking | `bench` |

Run `rgraph help <subcommand>` or `rgraph <subcommand> --help` for full option lists.

## Input File Conventions

### Nodes File (`nodes.csv`, `nodes.tsv`, `nodes.jsonl`, or `nodes.parquet`)
Optional when importing edge-list-only graphs.
- `key` (required): unique entity identifier (combine with `label` via `Label:key` references).
- `label` (optional): node type name (up to 255 named labels; missing values map to `Unknown`).
- `name` (optional): human-readable display name indexed by `rgraph find`.
- Extra columns: inferred automatically as `bool`, `i64`, `f64`, or string-dictionary `String`. Pass `--string-cols col1,col2` to prevent numeric coercion on IDs with leading zeros, account numbers, phone numbers, or date strings.

### Edges File (`edges.csv`, `edges.tsv`, `edges.jsonl`, or `edges.parquet`)
- `src` (`from` / `source`) and `dst` (`to` / `target`): endpoint node keys. Pass `--skip-dangling` to ignore edges referencing missing nodes when `--nodes` is supplied.
- `type` (`edge_type`, optional): edge type name (defaults to `"LINK"`, max 64 types).
- `weight` (optional): explicit strictly positive finite `f32` weight (`> 0.0`). Empty or `NaN` falls back to the schema's edge-type weight.
- Extra columns: stored in orientation-aware `EdgeAttrs`.

### Hot Column Auto-Detection

Standard column names (case-insensitive) are automatically written to aligned hot CSR sections during CSV, TSV, JSONL, Parquet, and `--external` imports:

| Column Names | Section | Type | Missing Sentinel |
|---|---|---|---|
| `timestamp`, `ts` | `CsrArcTimestamps` (`29`) | `i64` (Unix seconds) | `i64::MIN` |
| `amount` | `CsrArcAmounts` (`30`) | `f64` | `f64::NAN` |
| `category_code`, `jurisdiction_code` | `NodeHotCodes` (`31`) | `u32` | `0` |
| `risk_score`, `score` | `NodeHotScores` (`32`) | `f32` | `f32::NAN` |

## Authoring `schema.toml`

Schemas declare labels, edge weights, directionality, hub caps, and named query profiles:

```toml
[model]
degree_penalty_alpha = 0.5
tie_break_eps = 1e-6

[[labels]]
name = "Person"
penalized = false

[[labels]]
name = "Organization"
penalized = true

[[edge_types]]
name = "TRANSFERS_TO"
weight = 2.0
reverse_weight = 3.5
directed = true

[[profiles]]
name = "cashflow"
allowed_types = ["TRANSFERS_TO", "HAS_ACCOUNT"]
direction = "outgoing"
hub_threshold = 10_000
max_hops = 6
default_cost_cap = 20.0
exempt_endpoints = true
```

Note on `mass_limits`: `rgraph` checks per-edge-type `mass_limits` against the destination (far) endpoint of each stored edge. When modeling hub-like entities such as virtual addresses or registered agents, orient the edge toward the hub (for example `Entity -[REGISTERED_AT]-> Address`).

## In-Memory vs. Disk-Spilling External Builds (`--external`)

For graphs whose intermediate edge arrays fit in RAM:

```bash
rgraph import \
  --nodes examples/nodes.csv \
  --edges examples/edges.csv \
  --schema examples/schema.toml \
  --string-cols country,currency \
  --skip-dangling --dedup-nodes \
  --out mygraph.rgraph
```

For `100M–500M+` node / `2B–5B+` edge graphs on `8–64 GiB` build machines, add `--external`. `ExternalNodeBuilder` streams node keys/labels/indices out-of-core and resolves edges via a 2-pass partitioned hash-join (or bypasses joins completely with `--id-mode dense-u32` on pre-indexed `0..N-1` vertex/edge shards); `ExternalCsrBuilder` spills adaptive `9 B` arcs into up to `4,096` append-only partition containers, runs parallel radix sort + pipelined ordered-drain k-way merge directly into `.rgraph` via `seek(0)` backfill, and supports `--compress-csr`, `--threads N`, `--no-header`, and repeatable/directory multi-member `.gz` inputs:

```bash
# Build Common Crawl 2026 Hostgraph (250.6M nodes / 4.39B CSR arcs) inside 8 GiB RAM (1.51 GiB peak RSS)
rgraph import \
  --nodes ./vertices_dir \
  --edges ./edges_dir \
  --schema schema.toml \
  --format tsv --no-header --id-mode dense-u32 \
  --external --compress-csr \
  --spill-dir /mnt/nvme/rgraph-spill \
  --memory-budget-mb 2048 \
  --partitions 1024 --threads 16 \
  --out cc-2026-host.rgraph

# Stream-compress or decompress any existing RGRAPH01 snapshot in O(max_deg) RAM
rgraph compress flat.rgraph compressed.rgraph
rgraph decompress compressed.rgraph flat.rgraph
```

Streaming Apache Parquet import works in both in-memory and `--external` modes when built with `--features parquet`:

```bash
cargo build --release -p rgraph-cli --features parquet
rgraph import --format parquet --nodes nodes.parquet --edges edges.parquet --schema schema.toml --out graph.rgraph
```

## Incremental Edge Refresh (`rgraph refresh`)

```bash
rgraph refresh mygraph.rgraph --edges new_transfers.csv --types TRANSFERS_TO --out mygraph-v2.rgraph
```

`rgraph refresh` reuses node IDs, keys, display names, hot node columns, and `NodeAttrs` via `O(1)` mapped region clones while rebuilding only the specified edge types. Untouched edge types retain their built-in hot edge columns; replacement edges receive missing sentinels (`i64::MIN`, `f64::NAN`) in built-in hot edge columns (all columns are preserved in cold `EdgeAttrs`). On Windows, always write to a new filename rather than overwriting an open memory-mapped snapshot in place.

## Querying, Predicates, and Exports

All path and analytics subcommands support `--trusted-open` (`VerifyMode::HeaderOnly` for pre-verified snapshots), `--verify` (`VerifyMode::Full`), `--format text|json|dot|mermaid`, `--attrs`, `--profile`, `--direction`, `--edge-types`, `--allowed-labels`, `--exclude-labels`, `--hub-threshold`, built-in hot bounds (`--min-ts`, `--max-ts`, `--min-amount`, `--max-amount`, `--allowed-node-codes`, `--min-node-score`, `--max-node-score`), and named hot-column predicates:

```bash
# Built-in temporal + amount + hop-template path query
rgraph path mygraph.rgraph Person:p_alice Account:acc_2002 \
  --min-ts 1700000000 --min-amount 1000 \
  --monotonic --max-gap 86400 \
  --hop-template "HAS_ACCOUNT:Account,TRANSFERS_TO:Account" \
  --attrs

# Named RGRAPH01 hot-column predicate syntax
rgraph path custom.rgraph Person:p_alice Account:acc_2002 \
  --named-pred arc:fee:f64:..5.0 \
  --named-pred node:tier:u32:in=1,2 \
  --named-pred-json '{"name":"epoch","scope":"arc","type":"i64","min":1700000000}'

# Yen's k-shortest and Mermaid export
rgraph yens demo.rgraph "#5" "#120" -k 5 --format mermaid

# Batch cross-product (inline refs, @file, file path, or `-` stdin)
rgraph cross demo.rgraph --left "#1,#2,#3" --right "#50,#60" --max-hops 6 --threads 4
```
