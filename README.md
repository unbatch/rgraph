<h1 align="center"><img src="docs/assets/banner.png" alt="rgraph"></h1>

**Zero-bloat memory-mapped CSR graph engine for hop-constrained weighted shortest paths, Yen's *k*-shortest simple paths, chronological & hop-typed AML analytics, and multi-dataset GraphRAG serving on 100M+ node graphs.**

[![CI](https://img.shields.io/github/actions/workflow/status/unbatch/rgraph/ci.yml?branch=main&label=ci&style=flat-square&labelColor=101418)](https://github.com/unbatch/rgraph/actions/workflows/ci.yml)
[![Release](https://img.shields.io/badge/release-v0.1.2-ff5a1f?style=flat-square&labelColor=101418)](CHANGELOG.md)
[![Rust](https://img.shields.io/badge/rust-1.100%2B-ff5a1f?style=flat-square&labelColor=101418)](Cargo.toml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-ff5a1f?style=flat-square&labelColor=101418)](LICENSE)
[![Core Deps](https://img.shields.io/badge/core%20deps-memmap2%20only%20%280%20on%20wasm32%29-ff5a1f?style=flat-square&labelColor=101418)](crates/rgraph-core/README.md)
[![MCP](https://img.shields.io/badge/MCP-2025--03--26-ff5a1f?style=flat-square&labelColor=101418)](docs/service.md#native-mcp-server-post-mcp--rgraph-mcp-stdio-binary)
[![Bindings](https://img.shields.io/badge/bindings-Go%2C%20Python%2C%20WASM%2C%20C--ABI-ff5a1f?style=flat-square&labelColor=101418)](#workspace-layout)

---

## Architecture at a Glance

```mermaid
flowchart LR
    Ingest["Ingest: CSV / TSV / JSONL / Parquet / Arrow (In-Memory & Disk-Spilling --external)"] --> Snap["RGRAPH01 mmap CSR + Named Hot Cols + LabelIndex (CRC32C + Header Checksum)"]
    Snap --> Kernel["Shared QueryEngine Facade + Traversal/Analytics Kernel + DeltaOverlay"]
    Kernel --> CLI["rgraph CLI"]
    Kernel --> Svc["rgraphd HTTP/1.1 + Web Explorer + R2 Sync"]
    Kernel --> MCP["MCP Server (POST /mcp & rgraph-mcp stdio)"]
    Kernel --> FFI["rgraph-ffi C-ABI & Go SDK"]
    Kernel --> Py["rgraph-py (PyO3 + Arrow / NumPy / NetworkX)"]
    Kernel --> Wasm["rgraph-wasm (Zero-Server Browser / R2)"]
```

---

## Why `rgraph`?

General-purpose graph databases (Neo4j, Memgraph, JanusGraph, TigerGraph) optimize for OLTP writes and arbitrary Cypher/Gremlin pattern matching. On large heterogeneous graphs (10M–150M+ nodes with supernode hubs), analytical pathfinding and investigation workloads suffer from:

- Pointer-chasing object graphs and high RAM amplification (50–150+ bytes/edge vs. **~10 bytes/edge** in CSR);
- Post-hoc hop filtering (running unbounded Dijkstra and discarding paths longer than `max_hops`, which misses cheaper short paths or explodes on hubs);
- GC pauses and per-query subgraph materialization overhead.

### Capability Highlights

- **Single-file zero-copy `RGRAPH01` mmap snapshots**: unconditional header + section directory integrity checksum, adaptive `u32`/`u64` CSR arc offsets (`u32` up to 4.29B arcs), `(etype, target)`-sorted CSR rows (`COMPAT_FLAG_SORTED_CSR`), hardware SSE4.2 / slice-by-8 **CRC32C** section checksums (**12.00 GiB/s**, with optional `FNV-1a-64` support), built-in & extensible **named typed hot columns** (`i64`/`u32`/`f32`/`f64`, node- or arc-aligned), zero-copy compressed Roaring/bitpacked **label indices** (`LabelIndex`), `u32` node IDs, embedded schema, UTF-8 keys, display names, and string-dictionary attributes mapped directly via `memmap2`.
- **Disk-spilling external merge-sort CSR builder (`--external`)**: range-partitioned external merge-sort edge builder (`ExternalCsrBuilder`) + chunked string-dictionary builder (`ChunkedStringDictBuilder`) streaming directly to snapshot files for CSV, TSV, JSONL, and Parquet so 500M+ node / 5B+ edge graphs build cleanly on 32–64 GiB build machines.
- **Unified `QueryEngine` facade & two-tier progressive acceleration**: every surface (`rgraph-cli`, `rgraph-service` HTTP + MCP, `rgraph-ffi`, `bindings/go`, `rgraph-py`, `rgraph-wasm`) shares `rgraph_core::engine::QueryEngine` for profile resolution, view construction, predicate/temporal/template/delta dispatch, cancellation, and delta-aware hydration. Tier 0 (`+0 GiB RAM`) runs synchronous-round `f64` Bellman-Ford with split sparse/dense arenas, direct `PotSlot` reverse A* potentials (`HopRules`-aware), sorted-CSR selective code-range skips, `EndpointPenalty` + L1 `penalty_lut`, Pareto-minimal chronological `TemporalBounds`, and `HopTemplate` constraints; opt-in Tier 2 (`accelerate_profiles` / `--accelerate-profiles`) pre-materializes `8 B/arc` weight-sorted sequential CSR projections + L3 `hub_bits` with 100% exact `Path` reconstruction.
- **Hybrid CDC `DeltaOverlay`**: bounded in-memory overlay (edge additions, base-CSR tombstones, and node attribute patches via `View::with_delta` and `POST /admin/delta`) composited transparently across all search, enumeration, expand, analytics, temporal, and WCC kernels with zero overhead when empty.
- **Fraud, AML & Security CSR primitives**: single-source reachability (`reach`), multi-seed common bridge discovery (`meet`), bounded simple cycles (`cycles`), Local Push Personalized PageRank (`ppr`), and parallel lock-free Afforest weakly connected components (`components`).
- **Declarative, schema-driven model**: up to **64 edge types** (`u64` bitmask) and **255 node labels** (`[u64; 4]` bitmask) in `schema.toml` or auto-inferred from CSV/TSV/JSONL/Parquet (including **edge-list-only** imports) — supporting `undirected`, `outgoing`, `incoming`, and per-edge-type `schema` traversal, asymmetric forward/reverse weights, explicit per-edge weights, logarithmic degree penalties, hub caps, and per-edge-type mass-node limits.
- **Multi-dataset service, native GraphRAG MCP & multi-language bindings**: zero-dep core (`memmap2`-only, `0` deps on `wasm32`), multi-dataset `rgraphd` HTTP/1.1 daemon with per-client ACLs, built-in R2/S3 `manifest.json` sync puller, embedded zero-CDN Web Graph Explorer, native MCP server (`POST /mcp` + `rgraph-mcp` stdio), `purego`-ready C-ABI + Go SDK, PyO3/Arrow/NumPy/NetworkX Python package, and zero-server WebAssembly browser engine.

### Cross-Surface Feature Parity Matrix

| Capability | Core (`rgraph-core`) | CLI (`rgraph`) | HTTP (`rgraphd`) | Web Explorer | MCP (`rgraph-mcp` / `/mcp`) | C-ABI (`rgraph-ffi`) | Go (`bindings/go`) | Python (`rgraph-py`) | WASM (`rgraph-wasm`) |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| Pair / Yen's *k*-shortest | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes |
| Shortest / Pattern enumeration | Yes | Yes | Yes | Yes | — | Yes | Yes | Yes | Yes |
| Induced `expand` / `reach` / `meet` | Yes | Yes | Yes | Yes | Yes (`expand`/`meet`) | Yes | Yes | Yes | Yes |
| `cycles` / `ppr` / `components` | Yes | Yes | Yes | Yes | Yes (`cycles`/`ppr`) | Yes | Yes | Yes | Yes |
| Entity search (`find` / `node`) | Yes | Yes | Yes | Yes | Yes (`find_entities`) | Yes | Yes | Yes | Yes |
| Hot-col predicate pushdown (`ts`/`amount`/`code`/`score`/`named`) | Yes | Yes | Yes (`ts`/`amount`/`named`) | Yes (`ts`/`amount`) | Yes (`ts`/`amount`/`named`) | Yes | Yes | Yes | Yes |
| Chronological `TemporalBounds` & `HopTemplate` | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes |
| Hybrid CDC `DeltaOverlay` | Yes | — | Yes (`/admin/delta`) | Live reads | Live reads | Yes | Yes | Yes | Yes |
| `RGRAPH01` (header checksum, named hot cols, `LabelIndex`) | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes |
| Disk-spilling external merge-sort build | Yes | Yes (`--external`) | — | — | — | — | — | — | — |
| Multi-dataset & ACLs / R2 Sync | — | — | Yes (`/v1/graphs`, `/admin/sync`) | Dataset switcher | Yes (`dataset` + ACL) | — | — | — | R2 `fetch` |
| DOT / Mermaid / Arrow / NumPy | DOT + Mermaid | DOT + Mermaid | OpenAPI + JSON | DOT + Mermaid | JSON + Mermaid | JSON | Typed structs | Arrow + NumPy + NX + Mermaid | JSON |

---

## Public Billion-Arc Benchmarks

All measurements on a single workstation (`Intel Core i9-14900KF`, 256 GiB DDR5, NVMe SSD, `--release` with `lto = true`, `codegen-units = 1`). Full tables, memory formulas, and reproducible commands live in [docs/benchmarks.md](docs/benchmarks.md).

### 145.6M Nodes / 1.66B Edges (3.33B CSR Arcs — Common Crawl 2026 Web Hostgraph)

| Workload | Parameters | Result | Notes |
|---|---|---:|---|
| Hot CSR memory footprint | adaptive `u32` offsets + implicit `deg` | **16.72 GiB** | Exact `9*N + 10*M` bytes for **3.33B CSR arcs** (`21.60 GiB` total `.rgraph` incl. 145.6M keys + `51 KiB` Roaring `LabelIndex`) |
| `open` (`mmap`) / `warm` (prefault) | zero-copy file map + parallel page fault | **0.164 ms** / **1.24 s** | Instant metadata & header-checksum open; **13.5 GiB/s** sustained prefault |
| `pair` (directed, `hub=5k`, `hops=5`, + A*) | 100 random active pairs | **8.42 ms** p50 | Admissible reverse A* lower-bound pruning |
| `pair` (directed, `hub=50k`, `hops=5`, + A*) | 100 random active pairs | **79.39 ms** p50 | **3.03× faster p50** and `2.54×` fewer settled vs unassisted Bellman-Ford (`240.7 ms`) |
| `ppr` (Local Push) | 20 seeds, `alpha=0.15`, `eps=1e-4` | **0.083 ms** p50 | Sub-millisecond personalized PageRank on 145.6M nodes / 3.33B arcs |
| `cross` (`100 × 100` directed pairs) | 10,000 pairs, `hops=4`, 16 threads | **0.96 s** | **10,389 pairs/sec** via lazy dense `Searcher` |
| `components` (Afforest WCC) | full **145.6M nodes / 3.33B CSR arcs** | **1.39 s** | **2.40B arcs/sec** (`2,856,670` components, giant = `142.67M`) |

### Kernel Micro-Architecture Highlights

- **Hardware SSE4.2 CRC32C checksums**: **12.00 GiB/s** (**9.1× faster** than `FNV-1a-64` at `1.32 GiB/s`), enabled by default in `RGRAPH01`.
- **Sorted-CSR `expand`**: **2.9 µs** p50 induced-neighbourhood expansion even when adjacent to a 500k-degree supernode hub via `O(log deg)` Chiba–Nishizeki binary-search probing.

---

## Quickstart

### 1. Build

```bash
# Core library + CLI (rgraph-core depends only on optional memmap2)
cargo build --release -p rgraph-cli

# CLI with optional streaming Apache Parquet / Arrow importer
cargo build --release -p rgraph-cli --features parquet

# Multi-dataset HTTP service (rgraphd), Web Explorer, and stdio MCP server (rgraph-mcp)
cargo build --release -p rgraph-service

# Flat purego-ready C-ABI shared library (rgraph_ffi.dll / librgraph_ffi.so / librgraph_ffi.dylib)
cargo build --release -p rgraph-ffi

# WebAssembly build (zero-dependency core via --no-default-features)
cargo check --locked --target wasm32-unknown-unknown -p rgraph-wasm
```

### Workspace Layout

| Crate / Package | Role | Dependencies |
|---|---|---|
| [`crates/rgraph-core`](crates/rgraph-core/README.md) | CSR kernel, `RGRAPH01` mmap/buffer codec, search/Yen/enumerate/expand/analytics/temporal/delta/components, ingest | Optional `memmap2` only (`0` deps with `--no-default-features`) |
| [`crates/rgraph-cli`](crates/rgraph-cli/README.md) | Standalone `rgraph` CLI binary (optional `--features parquet` streaming importer) | `rgraph-core` only (optional `parquet` / `arrow-array`) |
| [`crates/rgraph-service`](crates/rgraph-service/README.md) | Multi-dataset `rgraphd` HTTP/1.1 daemon, R2/S3 `manifest.json` sync puller, embedded Web Explorer, native MCP server (`POST /mcp` + `rgraph-mcp`) | `rgraph-core`, `axum`, `tokio`, `serde`, `toml`, `reqwest` (`rustls`), `flate2`, `sha2` |
| [`crates/rgraph-ffi`](crates/rgraph-ffi/README.md) | Flat `purego`-ready C-ABI (`cdylib` + [`include/rgraph.h`](crates/rgraph-ffi/include/rgraph.h)) | `rgraph-core` only |
| [`crates/rgraph-wasm`](crates/rgraph-wasm/README.md) | `wasm-bindgen` bindings + zero-server Cloudflare R2 browser demo (`demo/index.html`) | `rgraph-core` (`default-features = false`), `wasm-bindgen` |
| [`crates/rgraph-py`](crates/rgraph-py/README.md) | PyO3 (`abi3-py39`) + Maturin Python package (`from_arrow`, `to_numpy`, `to_networkx`, `to_mermaid`) | `rgraph-core`, `pyo3` (independent build) |
| [`bindings/go`](bindings/go/README.md) | Idiomatic Go SDK (`sync.Pool` arenas, `context.Context` cancel; Windows-native `CGO_ENABLED=0`, cgo/`purego` on Linux/macOS) | Go stdlib only |
| [`examples/`](examples/README.md) & [`fuzz/`](fuzz/README.md) | Sample entity/transaction CSVs, declarative schema, `rgraphd.toml`, and `cargo-fuzz` targets | — |

### 2. Instant Demo with Built-In Web Graph Explorer

Start `rgraphd` with zero config files, or run `docker compose up --build` (auto-generates a 5,000-node demo snapshot if none exists):

```bash
# Option A: Generate a synthetic snapshot and serve locally
./target/release/rgraph generate --nodes 50000 --avg-degree 12 --out demo.rgraph
./target/release/rgraphd --snapshot demo.rgraph --bind 127.0.0.1:8080 --allow-anonymous --cors "*"

# Multi-dataset serving (/v1/graphs/icij/..., /v1/graphs/ted/...)
./target/release/rgraphd --graph icij=icij.rgraph --graph ted=ted.rgraph --allow-anonymous

# Automatic R2 / S3 manifest.json background sync (poll every 300s)
./target/release/rgraphd --snapshot demo.rgraph --manifest-url https://data.unbatch.dev/rgraph/cc-2026-domain/latest/manifest.json --sync-interval-secs 300 --allow-anonymous

# Option B: One-command Docker Compose
docker compose up --build
```

Open **`http://127.0.0.1:8080/`** in your browser to launch the built-in **Web Graph Explorer** (live entity search, interactive canvas with curved edges, all 10 query modes, edge-type & label filters, dataset switcher, URL hash sharing, dark/light WCAG 2.2 themes, and 1-click DOT/Mermaid copy).

Or query directly with `curl`:

```bash
curl -s http://127.0.0.1:8080/paths/pair \
  -H 'Content-Type: application/json' \
  -d '{"source":"#5","target":"#120","maxHops":6,"costCap":18.0,"includeAttrs":true}'
```

### 3. CLI Workflows (Synthetic & Example Datasets)

```bash
# Inspect header, embedded schema, and verify parallel CRC32C / FNV-1a checksums & structure
./target/release/rgraph inspect demo.rgraph --verify

# Search nodes by key/name substring or list highest-degree hubs
./target/release/rgraph find demo.rgraph "Organization" --limit 10
./target/release/rgraph find demo.rgraph --top-degree --limit 10

# Inspect a single node and its columnar attributes
./target/release/rgraph node demo.rgraph "#5" --attrs

# Weighted shortest path, Yen's k-shortest, and induced neighbourhood (text, json, dot, mermaid)
./target/release/rgraph path demo.rgraph "#5" "#120" --max-hops 6 --cost-cap 18.0 --attrs
./target/release/rgraph yens demo.rgraph "#5" "#120" -k 5 --format mermaid
./target/release/rgraph expand demo.rgraph "#5" --depth 2 --limit 40 --format dot > sub.dot

# Enumerate all minimum-hop paths or hop-range patterns
./target/release/rgraph shortest demo.rgraph "#5" "#120" --max-hops 6 --limit 10
./target/release/rgraph pattern demo.rgraph "#5" "#120" --min-hops 2 --max-hops 4 --limit 10

# Fraud / AML / Security analytics on the same CSR snapshot
./target/release/rgraph reach demo.rgraph "#5" --max-hops 3 --cost-cap 12.0 --limit 30
./target/release/rgraph meet demo.rgraph --seeds "#5,#120,#42" --min-seeds 2 --max-hops 4
./target/release/rgraph cycles demo.rgraph "#5" --min-hops 2 --max-hops 5 --format mermaid
./target/release/rgraph ppr demo.rgraph --seeds "#5" --alpha 0.15 --eps 1e-4 --limit 20

# Multi-threaded left x right cross-product (inline refs, @file, file path, or `-` stdin)
./target/release/rgraph cross demo.rgraph --left "#1,#2,#3" --right "#50,#60" --max-hops 6 --threads 4

# Parallel weakly connected components & built-in benchmark
./target/release/rgraph components demo.rgraph --top 5
./target/release/rgraph bench demo.rgraph --queries 200 -k 3
```

### 4. Import Your Own Graph (CSV / TSV / JSONL / Parquet) & Temporal Pushdown

Ready-to-run sample files with timestamps, amounts, and risk scores live in [`examples/`](examples/README.md):

```bash
# Edge-list-only import (auto-creates nodes & infers schema from edges.csv)
./target/release/rgraph import --edges examples/edges.csv --out quick.rgraph

# Full nodes + edges CSV/TSV/JSONL import with declarative schema.toml
# Use --string-cols to preserve string columns / leading-zero IDs (e.g. account IDs, tax IDs, phone, dates).
./target/release/rgraph import \
  --nodes examples/nodes.csv \
  --edges examples/edges.csv \
  --schema examples/schema.toml \
  --string-cols country,currency \
  --skip-dangling \
  --dedup-nodes \
  --out mygraph.rgraph

# Live-verified chronological + amount pushdown + hop-typed template query on mygraph.rgraph:
# Returns: Person:p_alice -[HAS_ACCOUNT]-> Account:acc_1001 -[TRANSFERS_TO]-> Account:acc_2002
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

# Incrementally replace selected edge types while preserving node IDs & attributes
./target/release/rgraph refresh mygraph.rgraph \
  --edges examples/edges.csv \
  --types TRANSFERS_TO \
  --out mygraph-v2.rgraph
```

#### Hot CSR Column Auto-Detection

During CSV, JSONL, and Parquet imports, standard column names are automatically packed into 64-byte-aligned CSR hot sections for zero-cold-lookup predicate pushdown:

| Input Column Names (case-insensitive) | RGRAPH01 Section | Storage Type | Missing Sentinel | Footprint |
|---|---|---|---|---:|
| `timestamp`, `ts` | `CsrArcTimestamps` (`29`) | `i64` (Unix seconds) | `i64::MIN` | `16 * M` B |
| `amount` | `CsrArcAmounts` (`30`) | `f64` | `f64::NAN` | `16 * M` B |
| `category_code`, `jurisdiction_code` | `NodeHotCodes` (`31`) | `u32` | `0` | `4 * N` B |
| `risk_score`, `score` | `NodeHotScores` (`32`) | `f32` | `f32::NAN` | `4 * N` B |

Column conventions:
- `nodes.csv` (optional): `key` (required), `label` (optional), `name` (optional), plus any extra attribute columns (auto-typed as `bool`, `i64`, `f64`, or deduplicated `String`; override with `--string-cols COL1,COL2`).
- `edges.csv`: `src` (`from`/`source`), `dst` (`to`/`target`), `type` (`edge_type`, defaults to `"LINK"`), optional `weight` (`> 0.0`), plus any extra edge attribute columns.

### 5. MCP / GraphRAG for LLM Agents (`rgraph-mcp` & `POST /mcp`)

Connect Claude Desktop, Cursor, or any MCP (`2025-03-26`) client over stdio (`claude_desktop_config.json` / `.mcp.json`):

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

Or invoke Streamable HTTP MCP directly against a running `rgraphd`:

```bash
curl -s http://127.0.0.1:8080/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"shortest_path","arguments":{"source":"Person:p_alice","target":"Account:acc_2002","temporal":{"monotonic":true}}}}'
```

| MCP Tool | Purpose |
|---|---|
| `graph_schema` | Inspect labels, edge types, weights, profiles, and active dataset metadata |
| `find_entities` | Substring entity search or top-degree hub discovery (bounded by `max_nodes`) |
| `shortest_path` | Weighted shortest path with hot predicates, `temporal`, and `hopTemplate` (+ Mermaid) |
| `k_shortest_paths` | Yen's *k*-shortest simple paths bounded by `max_paths` (+ Mermaid) |
| `common_bridges` | Multi-seed meeting-point / bridge discovery (`meet`) with per-seed leg summaries |
| `find_cycles` | Bounded round-trip / wash-trading simple cycle detection (`cycles`) (+ Mermaid) |
| `expand_neighbourhood` | Deterministic *k*-hop induced neighbourhood subgraph (+ Mermaid) |
| `ppr_neighborhood` | Local Push Personalized PageRank proximity ranking around seed entities |

### 6. Multi-Dataset Queries & Live CDC `DeltaOverlay`

```bash
# Query a named dataset on a multi-dataset rgraphd instance
curl -s http://127.0.0.1:8080/v1/graphs/icij/paths/pair \
  -H 'Authorization: Bearer <client-token>' \
  -H 'Content-Type: application/json' \
  -d '{"source":"Entity:82007599","target":"Entity:82005612","maxHops":6,"includeAttrs":true}'

# Apply real-time CDC edge additions, base-CSR tombstones, and node patches (requires admin token)
curl -s -X POST http://127.0.0.1:8080/admin/delta \
  -H 'Authorization: Bearer <admin-token>' \
  -H 'Content-Type: application/json' \
  -d '{
    "addEdges": [{"from":"Account:acc_2002","to":"Person:p_bob","type":"TRANSFERS_TO","weight":1.5,"timestamp":1700004000,"amount":9500.0}],
    "deleteEdges": [{"from":"Person:p_alice","to":"Person:p_bob","type":"KNOWS"}],
    "patchNodeAttrs": [{"node":"Account:acc_2002","attrs":{"sanctioned":true}}]
  }'
```

### 7. Open Datasets & Cloudflare R2 Distribution (`data.unbatch.dev`)

Prebuilt `RGRAPH01` snapshots and zero-pip-dependency Python 3 ETL pipelines live in [`scripts/datasets/`](scripts/datasets/README.md):

- **Common Crawl 2026 Web Hostgraph (`cc-2026-domain`)** *(hosted on Cloudflare R2)*: **145,593,231 domain nodes / 1,664,605,536 directed edges / 3,329,211,072 CSR arcs** (`21.60 GiB` `.rgraph`, **`10.95 GiB` `.rgraph.gz`**, `16.72 GiB` hot CSR, `51 KiB` compressed Roaring `LabelIndex`).
- **ICIJ Offshore Leaks Database** (`build_icij.py` + `icij_schema.toml`): ~2.02M nodes, ~2.90M collapsed edges, dual-role deduplication, `HAS_INTERMEDIARY` orientation flip, curated corporate queries, and ODbL / CC BY-SA `NOTICE.txt`.
- **EU TED 2023 Contract Award Notices** (`build_eu_ted.py` + `eu_ted_schema.toml`): EUR-value-weighted public procurement graph (`AWARDED_TO`, `CO_AWARDED`, CPV sectors, NUTS regions) with EC Reuse Notice (`2011/833/EU`).

```bash
# Fetch & verify the prebuilt 145.6M-node Common Crawl Web Hostgraph from Cloudflare R2
./scripts/fetch-dataset.sh \
  --url "https://data.unbatch.dev/rgraph/cc-2026-domain/latest/cc-2026-domain.rgraph.gz" \
  --sha256 "1c75f4556fcd6e46178326be32e6ecb64ae83c321b23230050b3293d626f6b51" \
  --out ./data/cc-2026-domain.rgraph

# Or boot Docker Compose directly against the hosted R2 snapshot
RGRAPH_SNAPSHOT_URL="https://data.unbatch.dev/rgraph/cc-2026-domain/latest/cc-2026-domain.rgraph.gz" \
RGRAPH_SNAPSHOT_SHA256="1c75f4556fcd6e46178326be32e6ecb64ae83c321b23230050b3293d626f6b51" \
docker compose up --build
```

---

## Embedded Rust Library Usage

Add `rgraph-core` to your `Cargo.toml` (only `memmap2` by default; `default-features = false` for zero dependencies):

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
let acc2 = snap.resolve_ref("Account:acc_2002").expect("acc_2002");

// Optional live CDC delta overlay (zero overhead when empty)
let mut delta = DeltaOverlay::with_limits(DeltaLimits::default());
let wire_type = snap.schema.edge_type_by_name("TRANSFERS_TO").unwrap();
delta.add_edge(
    DeltaEdge::new(alice, acc2, wire_type)
        .with_timestamp(1_700_002_000)
        .with_amount(5000.0),
)?;

// Push numeric predicates + chronological bounds + hop template directly into the hot loop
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

Custom domain rules plug directly into the search kernel via `HopFilter` and `PathFilter` without modifying core code — see [`crates/rgraph-core/examples/custom_filter.rs`](crates/rgraph-core/examples/custom_filter.rs) (`cargo run -p rgraph-core --example custom_filter`).

---

## Comparison

| Engine | Primary Model | RAM (100M nodes / 250M edges) | Startup / Open | Exact Hop-Constrained Weighted + Yen's | Embeddable Rust Lib |
|---|---|---:|---:|---|---|
| **`rgraph`** | Immutable mmap CSR + optional CDC `DeltaOverlay` | **~3.2 GiB** (`9*N + 10*M`) | **< 1 ms** mmap | Native kernel + A* + temporal + hub/mass rules | Yes (`memmap2` only) |
| **`petgraph`** | In-memory Rust graph structs | ~18–30 GiB + build time | Rebuild per process | DIY | Yes |
| **Neo4j / Memgraph** | General OLTP property graph DB | ~40–100+ GiB | Minutes (load/recover) | Post-hoc / Cypher overhead | No (server) |
| **Kuzu** | Embedded columnar graph DB | Disk + buffer pool | Fast open | Cypher-focused | Yes (C++/bindings) |

### Non-Goals

`rgraph` is intentionally **not**:
- A general OLTP transactional graph database with concurrent multi-writer ACID mutations — use immutable snapshots paired with incremental `rgraph refresh`, atomic `POST /admin/reload` / `/admin/sync`, and bounded in-memory CDC `DeltaOverlay` for near-real-time edge/attribute updates;
- A general Cypher / Gremlin / SPARQL query engine;
- A distributed multi-machine graph store (100M–500M node CSR snapshots fit comfortably in a single machine's RAM).

---

## Documentation

- [Architecture & `RGRAPH01` Binary Format](docs/architecture.md)
- [Benchmarks & Memory Footprint](docs/benchmarks.md)
- [HTTP Service (`rgraphd`), MCP Server & Web Explorer Guide](docs/service.md)
- [Open Dataset ETL & R2 Bundles](scripts/datasets/README.md)
- [Architectural Roadmap](docs/roadmap.md)
- [Examples Guide](examples/README.md) & [Fuzzing Guide](fuzz/README.md)
- Crate & Binding Guides: [`rgraph-core`](crates/rgraph-core/README.md), [`rgraph-cli`](crates/rgraph-cli/README.md), [`rgraph-service`](crates/rgraph-service/README.md), [`rgraph-ffi`](crates/rgraph-ffi/README.md), [`bindings/go`](bindings/go/README.md), [`rgraph-py`](crates/rgraph-py/README.md), [`rgraph-wasm`](crates/rgraph-wasm/README.md)
- [Changelog](CHANGELOG.md)
- [Security Policy](SECURITY.md)
- [Contributing](CONTRIBUTING.md)

## License

Licensed under the Apache License, Version 2.0 ([LICENSE](LICENSE)).
