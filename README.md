<h1 align="center"><img src="docs/assets/banner.png" alt="rgraph"></h1>

**Memory-mapped CSR graph engine for exact hop-constrained weighted shortest paths, Yen's *k*-shortest simple paths, temporal AML queries, and multi-dataset GraphRAG serving on 100M+ node graphs.**

[![CI](https://img.shields.io/github/actions/workflow/status/unbatch/rgraph/ci.yml?branch=main&label=ci&style=flat-square&labelColor=101418)](https://github.com/unbatch/rgraph/actions/workflows/ci.yml)
[![Release](https://img.shields.io/badge/release-v0.1.2-ff5a1f?style=flat-square&labelColor=101418)](CHANGELOG.md)
[![Rust](https://img.shields.io/badge/rust-1.100%2B-ff5a1f?style=flat-square&labelColor=101418)](Cargo.toml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-ff5a1f?style=flat-square&labelColor=101418)](LICENSE)
[![Core Deps](https://img.shields.io/badge/core%20deps-memmap2%20only%20%280%20on%20wasm32%29-ff5a1f?style=flat-square&labelColor=101418)](crates/rgraph-core/README.md)
[![MCP](https://img.shields.io/badge/MCP-2025--03--26-ff5a1f?style=flat-square&labelColor=101418)](docs/service.md#mcp-server-post-mcp-and-rgraph-mcp)
[![Bindings](https://img.shields.io/badge/bindings-Go%2C%20Python%2C%20WASM%2C%20C--ABI-ff5a1f?style=flat-square&labelColor=101418)](#workspace-layout)

---

## Architecture

General-purpose graph databases (Neo4j, Memgraph, JanusGraph, TigerGraph) optimize for concurrent OLTP writes and open-ended Cypher or Gremlin queries. Analytical pathfinding on 10M to 150M+ node heterogeneous graphs hits three recurring bottlenecks in those systems:

1. **Memory amplification**: pointer-heavy object layouts consume 50 to 150+ bytes per edge, compared to **10 bytes per edge** in `rgraph`'s dual-arc CSR (`9 * N + 10 * M` bytes for the base hot graph).
2. **Post-hoc hop filtering**: running unbounded Dijkstra and discarding routes longer than `max_hops` either misses cheaper short paths or blows up on high-degree hubs.
3. **Startup and query overhead**: cold loads take minutes, and per-query subgraph materialization adds GC pressure.

`rgraph` packs an immutable graph into a single memory-mapped `RGRAPH01` file, keeps hot adjacency arrays contiguous in RAM, and demand-pages keys, display names, and attributes only when results are hydrated.

### Core Capabilities

- **Single-file `RGRAPH01` snapshots**: unconditional header and section directory integrity checksum, adaptive `u32`/`u64` CSR offsets (`u32` up to 4.29B arcs), `(etype, target)`-sorted CSR rows, SSE4.2 / slice-by-8 CRC32C section checksums (`12.00 GiB/s`), built-in and named typed hot columns (`i64`/`u32`/`f32`/`f64`), compressed zero-copy Roaring `LabelIndex`, and string-dictionary cold attributes.
- **Bounded-RAM external builder**: `--external` runs a range-partitioned external merge-sort CSR builder and chunked string-dictionary builder for CSV, TSV, JSONL, and Parquet inputs, allowing 500M+ node / 5B+ edge graphs to build on 32 to 64 GiB machines.
- **Shared `QueryEngine` kernel**: CLI, HTTP, MCP, C-ABI, Go, Python, and WebAssembly all run through `rgraph_core::engine::QueryEngine`. Tier 0 executes synchronous-round `f64` Bellman-Ford with split sparse/dense arenas, admissible reverse A* potentials, `EndpointPenalty` lookup tables, Pareto-minimal chronological `TemporalBounds`, and `HopTemplate` stage filters. Opt-in Tier 2 (`ProfileAccelerator`) pre-materializes `8 B/arc` weight-sorted sequential projections for `pair` and parallel `cross` queries with exact `Path` parity.
- **Live CDC `DeltaOverlay`**: bounded in-memory edge additions, base-CSR tombstones, and node attribute patches composited across traversal, analytics, temporal, and WCC kernels with a single `Option` check when empty.
- **Analytical and AML primitives**: single-source reachability (`reach`), multi-seed bridge discovery (`meet`), bounded simple cycles (`cycles`), Local Push Personalized PageRank (`ppr`), and parallel lock-free Afforest weakly connected components (`components`).
- **Declarative schemas**: up to 64 edge types (`u64` mask) and 255 node labels (`[u64; 4]` mask) configured in `schema.toml` or inferred from input files (including edge-list-only imports), supporting `undirected`, `outgoing`, `incoming`, `schema`, and `schema_reverse` traversal, asymmetric weights, logarithmic degree penalties, hub caps, and per-edge-type mass-node limits.
- **Multi-dataset service, MCP, and bindings**: `rgraph-core` depends only on optional `memmap2` (`0` external deps on `wasm32`). The workspace adds `rgraphd` (multi-dataset HTTP/1.1 service, per-client ACLs, R2/S3 `manifest.json` sync, embedded Web Graph Explorer), native MCP (`POST /mcp` and `rgraph-mcp` stdio), C-ABI (`rgraph-ffi`), Go SDK, Python package (PyO3/Arrow/NumPy/NetworkX), and WebAssembly (`rgraph-wasm`).

### Feature Parity Across Surfaces

| Capability | Core (`rgraph-core`) | CLI (`rgraph`) | HTTP (`rgraphd`) | Web Explorer | MCP (`rgraph-mcp` / `/mcp`) | C-ABI (`rgraph-ffi`) | Go (`bindings/go`) | Python (`rgraph-py`) | WASM (`rgraph-wasm`) |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| Pair / Yen's *k*-shortest | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes |
| Shortest / Pattern enumeration | Yes | Yes | Yes | Yes | No | Yes | Yes | Yes | Yes |
| Induced `expand` / `reach` / `meet` | Yes | Yes | Yes | Yes | `expand`, `meet` | Yes | Yes | Yes | Yes |
| `cycles` / `ppr` / `components` | Yes | Yes | Yes | Yes | `cycles`, `ppr` | Yes | Yes | Yes | Yes |
| Entity search (`find` / `node`) | Yes | Yes | Yes | Yes | `find_entities` | Yes | Yes | Yes | Yes |
| Hot-column pushdown (`ts`/`amount`/`code`/`score`/`named`) | Yes | Yes | `ts`, `amount`, `named` | `ts`, `amount` | `ts`, `amount`, `named` | Yes | Yes | Yes | Yes |
| `TemporalBounds` & `HopTemplate` | Yes | Yes | Yes | No `minGap` | Yes | Yes | Yes | Yes | Yes |
| Live CDC `DeltaOverlay` | Yes | No | `/admin/delta` | Live reads | Live reads | Yes | Yes | Yes | Yes |
| `RGRAPH01` (header checksum, named cols, `LabelIndex`) | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes |
| Disk-spilling external build | Yes | `--external` | No | No | No | No | No | No | No |
| Multi-dataset, ACLs, R2 Sync | No | No | `/v1/graphs`, `/admin/sync` | Dataset switcher | `dataset` + ACL | No | No | No | R2 `fetch` |
| Exports / Interop | DOT, Mermaid | DOT, Mermaid | OpenAPI, JSON | DOT, Mermaid | JSON, Mermaid | JSON | Go structs | Arrow, NumPy, NX, Mermaid | JSON |

---

## Benchmarks

![Query Latency vs. Graph Size (10k to 5M Nodes)](docs/assets/chart-bench-scaling.png)

![Hot RAM Footprint vs. Graph Size (10M to 500M Nodes)](docs/assets/chart-memory-scaling.png)

Measured on a single host (`Intel Core i9-14900KF`, 256 GiB DDR5, NVMe SSD, `--release` with `lto = true`, `codegen-units = 1`) against the public **Common Crawl 2026 Web Hostgraph** (`145,593,231` domain nodes, `1,664,605,536` directed edges, `3,329,211,072` stored CSR arcs). Full memory formulas, scaling measurements (`10k` to `5M` nodes), and reproducible commands are in [docs/benchmarks.md](docs/benchmarks.md).

| Workload | Parameters | Result | Notes |
|---|---|---:|---|
| Hot CSR memory | Adaptive `u32` offsets, implicit `deg` | **16.72 GiB** | Exact `9*N + 10*M` B (`21.60 GiB` `.rgraph` incl. 145.6M keys + `51 KiB` `LabelIndex`) |
| `open` (`mmap`) / `warm` | File map / 4-thread parallel prefault | **0.164 ms** / **1.24 s** | Header checksum verified on open; `13.5 GiB/s` prefault throughput |
| `pair` (directed, `hub=5k`, `hops=5`, A*) | 100 random active pairs | **8.42 ms** p50 | Admissible reverse A* pruning |
| `pair` (directed, `hub=50k`, `hops=5`, A*) | 100 random active pairs | **79.39 ms** p50 | 3.03× faster p50 and 2.54× fewer settled vs unassisted Bellman-Ford (`240.7 ms`) |
| `ppr` (Local Push) | 20 seeds, `alpha=0.15`, `eps=1e-4` | **0.083 ms** p50 | Sub-millisecond proximity ranking on 3.33B arcs |
| `cross` (`100 × 100` directed pairs) | 10,000 pairs, `hops=4`, 16 threads | **0.96 s** | 10,389 pairs/sec using lazy dense `Searcher` arenas |
| `components` (Afforest WCC) | Full 145.6M nodes / 3.33B arcs | **1.39 s** | 2.40B arcs/sec (`2,856,670` components, giant = `142.67M`) |

Microbenchmarks on the same host: hardware SSE4.2 CRC32C hashes sections at **12.00 GiB/s** (9.1× faster than `FNV-1a-64` at `1.32 GiB/s`), and sorted-CSR `expand::neighbourhood` next to a 500k-degree hub runs in **2.9 µs** p50 via `O(log deg)` Chiba-Nishizeki binary search.

---

## Quickstart

### 1. Build

Requires Rust `1.100+` (`rust-version = "1.100"` in [`Cargo.toml`](Cargo.toml)).

```bash
# Core library and CLI (rgraph-core depends only on optional memmap2)
cargo build --release -p rgraph-cli

# CLI with optional streaming Apache Parquet importer
cargo build --release -p rgraph-cli --features parquet

# Multi-dataset HTTP service (rgraphd), Web Explorer, and stdio MCP server (rgraph-mcp)
cargo build --release -p rgraph-service

# Flat C-ABI shared library (rgraph_ffi.dll / librgraph_ffi.so / librgraph_ffi.dylib)
cargo build --release -p rgraph-ffi

# WebAssembly check (zero external deps via --no-default-features)
cargo check --locked --target wasm32-unknown-unknown -p rgraph-wasm
```

### Workspace Layout

| Crate / Package | Role | Key Dependencies |
|---|---|---|
| [`crates/rgraph-core`](crates/rgraph-core/README.md) | CSR kernel, `RGRAPH01` codec, search, Yen, enumerate, expand, analytics, temporal, delta, components, ingest | Optional `memmap2` (`0` deps with `--no-default-features`) |
| [`crates/rgraph-cli`](crates/rgraph-cli/README.md) | Standalone `rgraph` CLI (18 subcommands, optional `--features parquet`) | `rgraph-core` (optional `parquet`, `arrow-array`, `arrow-schema`) |
| [`crates/rgraph-service`](crates/rgraph-service/README.md) | `rgraphd` HTTP/1.1 daemon, R2/S3 sync, Web Explorer, MCP (`POST /mcp` + `rgraph-mcp`) | `rgraph-core`, `axum`, `tokio`, `serde`, `serde_json`, `toml`, `reqwest`, `rustls`, `flate2`, `sha2` |
| [`crates/rgraph-ffi`](crates/rgraph-ffi/README.md) | 32-symbol flat C-ABI (`cdylib` + [`include/rgraph.h`](crates/rgraph-ffi/include/rgraph.h)) | `rgraph-core` |
| [`crates/rgraph-wasm`](crates/rgraph-wasm/README.md) | `wasm-bindgen` bindings and static R2 browser demo (`demo/index.html`) | `rgraph-core` (`default-features = false`), `wasm-bindgen` |
| [`crates/rgraph-py`](crates/rgraph-py/README.md) | PyO3 (`abi3-py39`) Python package (`from_arrow`, `to_numpy`, `to_networkx`, `to_mermaid`) | `rgraph-core`, `pyo3` (independent build) |
| [`bindings/go`](bindings/go/README.md) | Go SDK (`sync.Pool` arenas, `context.Context` cancel; `CGO_ENABLED=0` on Windows, `cgo` `dlopen` on Unix) | Go stdlib |
| [`examples/`](examples/README.md) & [`fuzz/`](fuzz/README.md) | Sample CSVs, declarative `schema.toml`, `rgraphd.toml`, and `cargo-fuzz` targets | None |

### 2. Local Demo with Web Graph Explorer

Start `rgraphd` without a config file, or run `docker compose up --build` (which generates a 5,000-node demo snapshot when no snapshot exists):

```bash
# Generate a synthetic snapshot and serve locally
./target/release/rgraph generate --nodes 50000 --avg-degree 12 --out demo.rgraph
./target/release/rgraphd --snapshot demo.rgraph --bind 127.0.0.1:8080 --allow-anonymous --cors "*"

# Multi-dataset serving (/v1/graphs/icij/..., /v1/graphs/ted/...)
./target/release/rgraphd --graph icij=icij.rgraph --graph ted=ted.rgraph --allow-anonymous

# Automatic R2 / S3 manifest.json polling every 300s
./target/release/rgraphd --snapshot demo.rgraph \
  --manifest-url https://data.unbatch.dev/rgraph/cc-2026-domain/latest/manifest.json \
  --sync-interval-secs 300 \
  --allow-anonymous

# Or start via Docker Compose
docker compose up --build
```

Open `http://127.0.0.1:8080/` for the embedded **Web Graph Explorer** (no external CDN assets, live entity search, 10 query modes, edge-type and label filters, dataset switcher, URL hash sharing, dark/light themes, and DOT/Mermaid copy).

Query the HTTP API directly:

```bash
curl -s http://127.0.0.1:8080/paths/pair \
  -H 'Content-Type: application/json' \
  -d '{"source":"#5","target":"#120","maxHops":6,"costCap":18.0,"includeAttrs":true}'
```

### 3. CLI Workflows

```bash
# Inspect header, schema, and verify parallel CRC32C / FNV-1a checksums
./target/release/rgraph inspect demo.rgraph --verify

# Search nodes by key/name substring or list highest-degree hubs
./target/release/rgraph find demo.rgraph "Organization" --limit 10
./target/release/rgraph find demo.rgraph --top-degree --limit 10
./target/release/rgraph node demo.rgraph "#5" --attrs

# Weighted shortest path, Yen's k-shortest, and induced neighbourhood (text|json|dot|mermaid)
./target/release/rgraph path demo.rgraph "#5" "#120" --max-hops 6 --cost-cap 18.0 --attrs
./target/release/rgraph yens demo.rgraph "#5" "#120" -k 5 --format mermaid
./target/release/rgraph expand demo.rgraph "#5" --depth 2 --limit 40 --format dot > sub.dot

# Enumerate minimum-hop paths or [min-hops..=max-hops] patterns
./target/release/rgraph shortest demo.rgraph "#5" "#120" --max-hops 6 --limit 10
./target/release/rgraph pattern demo.rgraph "#5" "#120" --min-hops 2 --max-hops 4 --limit 10

# AML / security analytics on the same snapshot
./target/release/rgraph reach demo.rgraph "#5" --max-hops 3 --cost-cap 12.0 --limit 30
./target/release/rgraph meet demo.rgraph --seeds "#5,#120,#42" --min-seeds 2 --max-hops 4
./target/release/rgraph cycles demo.rgraph "#5" --min-hops 2 --max-hops 5 --format mermaid
./target/release/rgraph ppr demo.rgraph --seeds "#5" --alpha 0.15 --eps 1e-4 --limit 20

# Multi-threaded left x right cross-product (inline refs, @file, file path, or `-` stdin)
./target/release/rgraph cross demo.rgraph --left "#1,#2,#3" --right "#50,#60" --max-hops 6 --threads 4

# Parallel weakly connected components and built-in benchmark
./target/release/rgraph components demo.rgraph --top 5
./target/release/rgraph bench demo.rgraph --queries 200 -k 3
```

### 4. Importing Data and Temporal Queries

Sample CSVs with timestamps, amounts, and risk scores live in [`examples/`](examples/README.md).

```bash
# Edge-list-only import (auto-creates nodes and infers schema)
./target/release/rgraph import --edges examples/edges.csv --out quick.rgraph

# Full nodes + edges import with schema.toml
# Use --string-cols to preserve leading-zero IDs or categorical text
./target/release/rgraph import \
  --nodes examples/nodes.csv \
  --edges examples/edges.csv \
  --schema examples/schema.toml \
  --string-cols country,currency \
  --skip-dangling \
  --dedup-nodes \
  --out mygraph.rgraph

# Chronological + amount pushdown + hop-typed template query
# Matches: Person:p_alice -[HAS_ACCOUNT]-> Account:acc_1001 -[TRANSFERS_TO]-> Account:acc_2002
./target/release/rgraph path mygraph.rgraph Person:p_alice Account:acc_2002 \
  --min-ts 1700000000 \
  --min-amount 1000 \
  --monotonic \
  --max-gap 86400 \
  --hop-template "HAS_ACCOUNT:Account,TRANSFERS_TO:Account" \
  --attrs

# Streaming Apache Parquet import (requires --features parquet)
cargo build --release -p rgraph-cli --features parquet
./target/release/rgraph import \
  --format parquet \
  --nodes nodes.parquet \
  --edges edges.parquet \
  --schema examples/schema.toml \
  --out parquet_graph.rgraph
```

Standard column names are packed automatically into aligned hot CSR sections during CSV, TSV, JSONL, and Parquet imports:

| Input Column Names (case-insensitive) | `RGRAPH01` Section | Type | Missing Sentinel | Footprint |
|---|---|---|---|---:|
| `timestamp`, `ts` | `CsrArcTimestamps` (`29`) | `i64` (Unix seconds) | `i64::MIN` | `16 * M` B |
| `amount` | `CsrArcAmounts` (`30`) | `f64` | `f64::NAN` | `16 * M` B |
| `category_code`, `jurisdiction_code` | `NodeHotCodes` (`31`) | `u32` | `0` | `4 * N` B |
| `risk_score`, `score` | `NodeHotScores` (`32`) | `f32` | `f32::NAN` | `4 * N` B |

Input conventions:
- `nodes.csv` (optional): `key` (required), `label`, `name`, plus extra columns inferred as `bool`, `i64`, `f64`, or string-dictionary `String` (override with `--string-cols`).
- `edges.csv`: `src` (`from`/`source`), `dst` (`to`/`target`), `type` (`edge_type`, defaults to `"LINK"`), optional positive `weight`, plus extra edge attribute columns.

### 5. MCP Server (`rgraph-mcp` and `POST /mcp`)

Configure Claude Desktop, Cursor, or another MCP (`2025-03-26`) stdio client:

```json
{
  "mcpServers": {
    "rgraph": {
      "command": "/path/to/rgraph-mcp",
      "args": ["--snapshot", "/path/to/mygraph.rgraph", "--max-nodes", "50", "--max-paths", "10"]
    }
  }
}
```

Or call Streamable HTTP MCP on `rgraphd`:

```bash
curl -s http://127.0.0.1:8080/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"shortest_path","arguments":{"source":"Person:p_alice","target":"Account:acc_2002","temporal":{"monotonic":true}}}}'
```

Exposed tools: `graph_schema`, `find_entities`, `shortest_path`, `k_shortest_paths`, `common_bridges`, `find_cycles`, `expand_neighbourhood`, and `ppr_neighborhood`. See [docs/service.md](docs/service.md#mcp-server-post-mcp-and-rgraph-mcp) for auth, ACLs, and output limits.

### 6. Multi-Dataset Queries and Live `DeltaOverlay`

```bash
# Query a named dataset on a multi-dataset rgraphd instance
curl -s http://127.0.0.1:8080/v1/graphs/icij/paths/pair \
  -H 'Authorization: Bearer <client-token>' \
  -H 'Content-Type: application/json' \
  -d '{"source":"Entity:82007599","target":"Entity:82005612","maxHops":6,"includeAttrs":true}'

# Apply real-time CDC mutations (requires admin token)
curl -s -X POST http://127.0.0.1:8080/admin/delta \
  -H 'Authorization: Bearer <admin-token>' \
  -H 'Content-Type: application/json' \
  -d '{
    "addEdges": [{"from":"Account:acc_1001","to":"Account:acc_2002","type":"TRANSFERS_TO","weight":0.8,"timestamp":1700001500,"amount":9500.0}],
    "deleteEdges": [{"from":"Person:p_alice","to":"Person:p_bob","type":"KNOWS"}],
    "patchNodeAttrs": [{"node":"Account:acc_2002","attrs":{"sanctioned":true}}]
  }'
```

### 7. Open Datasets (`data.unbatch.dev`)

ETL scripts and Cloudflare R2 bundle recipes live in [`scripts/datasets/`](scripts/datasets/README.md):

- **Common Crawl 2026 Web Hostgraph (`cc-2026-domain`)**: 145,593,231 nodes, 1,664,605,536 directed edges, 3,329,211,072 CSR arcs (`21.60 GiB` `.rgraph`, `10.95 GiB` `.rgraph.gz`).
- **ICIJ Offshore Leaks (`build_icij.py`)**: ~2.02M nodes, ~2.90M collapsed edges, dual-role deduplication, `HAS_INTERMEDIARY` orientation flip, and ODbL / CC BY-SA attribution.
- **EU TED 2023 Contract Award Notices (`build_eu_ted.py`)**: EUR-value-weighted procurement graph (`AWARDED_TO`, `CO_AWARDED`, CPV sectors, NUTS regions).

```bash
# Fetch and verify the hosted 145.6M-node Common Crawl hostgraph
./scripts/fetch-dataset.sh \
  --url "https://data.unbatch.dev/rgraph/cc-2026-domain/latest/cc-2026-domain.rgraph.gz" \
  --sha256 "1c75f4556fcd6e46178326be32e6ecb64ae83c321b23230050b3293d626f6b51" \
  --out ./data/cc-2026-domain.rgraph
```

---

## Embedded Rust Library

```toml
[dependencies]
rgraph-core = "0.1.2"
```

```rust
use rgraph_core::delta::{DeltaEdge, DeltaLimits, DeltaOverlay};
use rgraph_core::hot_cols::EdgePredicate;
use rgraph_core::pack::open_snapshot_verified;
use rgraph_core::query::PairQuery;
use rgraph_core::search::Searcher;
use rgraph_core::temporal::{HopTemplate, TemporalBounds};

let snap = open_snapshot_verified("mygraph.rgraph", true)?;
snap.warm();

let alice = snap.resolve_ref("Person:p_alice").expect("alice");
let acc1 = snap.resolve_ref("Account:acc_1001").expect("acc_1001");
let acc2 = snap.resolve_ref("Account:acc_2002").expect("acc_2002");

// Optional live CDC delta overlay (empty overlay incurs one Option check)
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

assert!(best.is_some());
```

Custom domain filters plug into the kernel via `HopFilter` and `PathFilter`. See [`crates/rgraph-core/examples/custom_filter.rs`](crates/rgraph-core/examples/custom_filter.rs) (`cargo run -p rgraph-core --example custom_filter`).

---

## Engine Comparison and Non-Goals

| Engine | Primary Model | RAM (100M nodes / 250M edges) | Startup / Open | Exact Hop-Constrained Weighted + Yen's | Embeddable Rust Lib |
|---|---|---:|---:|---|---|
| **`rgraph`** | Immutable mmap CSR + optional `DeltaOverlay` | **~3.2 GiB** (`9*N + 10*M`) | **< 1 ms** mmap | Native kernel, A*, temporal, hub/mass rules | Yes (`memmap2` only) |
| **`petgraph`** | In-memory Rust graph structs | ~18 to 30 GiB + build time | Rebuild per process | Custom | Yes |
| **Neo4j / Memgraph** | General OLTP property graph DB | ~40 to 100+ GiB | Minutes (load/recover) | Post-hoc / Cypher | No (server) |
| **Kuzu** | Embedded columnar graph DB | Disk + buffer pool | Fast open | Cypher-focused | Yes (C++/bindings) |

`rgraph` intentionally leaves three areas out of scope:
- Concurrent multi-writer OLTP ACID transactions. Pair immutable snapshots with `rgraph refresh`, atomic `POST /admin/reload` or `/admin/sync`, and bounded `DeltaOverlay` mutations instead.
- General Cypher, Gremlin, or SPARQL query planning.
- Multi-machine distributed graph sharding. Single-host RAM fits 100M to 500M+ node CSR snapshots without network-hop latency.

---

## Documentation

- [Architecture and `RGRAPH01` Binary Format](docs/architecture.md)
- [Benchmarks and Memory Footprint](docs/benchmarks.md)
- [HTTP Service (`rgraphd`), MCP Server, and Web Explorer](docs/service.md)
- [Open Dataset ETL and R2 Bundles](scripts/datasets/README.md)
- [Roadmap](docs/roadmap.md)
- [GitHub Wiki](https://github.com/unbatch/rgraph/wiki)
- [Examples](examples/README.md) and [Fuzzing Harness](fuzz/README.md)
- Crate and binding guides: [`rgraph-core`](crates/rgraph-core/README.md), [`rgraph-cli`](crates/rgraph-cli/README.md), [`rgraph-service`](crates/rgraph-service/README.md), [`rgraph-ffi`](crates/rgraph-ffi/README.md), [`bindings/go`](bindings/go/README.md), [`rgraph-py`](crates/rgraph-py/README.md), [`rgraph-wasm`](crates/rgraph-wasm/README.md)
- [Changelog](CHANGELOG.md), [Security Policy](SECURITY.md), [Contributing](CONTRIBUTING.md)

## License

Licensed under the Apache License, Version 2.0 ([LICENSE](LICENSE)).
