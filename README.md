<p align="center"><img src="docs/assets/banner.png" alt="rgraph"></p>

<p align="center">
  <a href="https://github.com/unbatch/rgraph/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/unbatch/rgraph/ci.yml?branch=main&label=ci&style=flat-square&labelColor=101418" alt="CI"></a>
  <a href="CHANGELOG.md"><img src="https://img.shields.io/badge/release-v0.1.3-ff5a1f?style=flat-square&labelColor=101418" alt="Release v0.1.3"></a>
  <a href="Cargo.toml"><img src="https://img.shields.io/badge/rust-1.100%2B-ff5a1f?style=flat-square&labelColor=101418" alt="Rust 1.100+"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-ff5a1f?style=flat-square&labelColor=101418" alt="Apache-2.0"></a>
</p>

`rgraph` is a memory-mapped CSR graph engine for exact hop-constrained weighted shortest paths, Yen's *k*-shortest simple paths, chronological AML queries, and local graph analytics on 100M+ node graphs.

It compiles a graph into a single read-only `RGRAPH01` file mapped directly via `mmap` (`9 * N + 10 * M` bytes of hot RAM, `< 1 ms` open), while demand-paging keys, display names, and attributes on access. `rgraph-core` depends only on optional `memmap2` (zero external crates on `wasm32`).

## Key Capabilities

- **Compact `RGRAPH01` snapshots**: dual-arc `(etype, target)`-sorted CSR with adaptive `u32`/`u64` offsets, optional StreamVByte-4 compressed CSR (`--compress-csr` / `rgraph compress`, `-36%` hot RAM on billion-arc web graphs), header and parallel CRC32C (`12.00 GiB/s`) integrity checks, `< 1 ms` `--trusted-open`, 1-I/O `KeyRadixIndex`, typed hot columns (`timestamp`, `amount`, `code`, `score`, and named columns), and a zero-copy Roaring `LabelIndex`.
- **Exact pathfinding and analytics**: hop-constrained Bellman-Ford with reverse A* pruning, 2-level paged dense `Searcher` arenas (`PAGE_SHIFT = 8`, `2.25 KiB`/page), Yen's *k*-shortest simple paths, bidirectional enumeration, induced `expand`, `reach`, `meet`, `cycles`, Local Push `ppr`, parallel `4 * N` in-place Afforest `components`, chronological `TemporalBounds`, and `HopTemplate` filters.
- **Bounded-RAM ingest and live CDC**: import CSV, TSV, JSONL, Parquet, Arrow, or sharded multi-member `.gz` files in memory or via parallel `--external` disk-spilling merge-sort (`ExternalNodeBuilder` + 2-pass hash-join: builds `250.6M` nodes / `4.39B` CSR arcs in **`1.51 GiB` peak RSS**); apply real-time edge additions, tombstones, and node patches through an in-memory `DeltaOverlay`.
- **Service, Explorer, MCP, and bindings**: multi-dataset `rgraphd` HTTP/1.1 daemon with split sparse/dense arena pools (`dense_permits = 0` for 8 GiB hosts), `hybrid` NVMe mode, `evict_then_warm` 1×-RAM hot reload, per-client ACLs, R2/S3 `manifest.json` sync, embedded Web Graph Explorer, native MCP (`POST /mcp` and `rgraph-mcp`), plus C-ABI (39 symbols), Go, Python, and WebAssembly bindings.

---

## Quickstart

Requires Rust `1.100+`.

```bash
# 1. Build the CLI and HTTP service
cargo build --release -p rgraph-cli -p rgraph-service

# 2. Import the bundled sample graph and verify checksums
./target/release/rgraph import \
  --nodes examples/nodes.csv \
  --edges examples/edges.csv \
  --schema examples/schema.toml \
  --string-cols country,currency \
  --out mygraph.rgraph
./target/release/rgraph inspect mygraph.rgraph --verify

# 3. Run a chronological + amount-filtered + hop-typed path query
./target/release/rgraph path mygraph.rgraph Person:p_alice Account:acc_2002 \
  --min-ts 1700000000 --min-amount 1000 --monotonic --max-gap 86400 \
  --hop-template "HAS_ACCOUNT:Account,TRANSFERS_TO:Account" --attrs
```

Serve the snapshot locally with the embedded **Web Graph Explorer** (or boot a 5,000-node demo with `docker compose up --build`):

```bash
./target/release/rgraphd --snapshot mygraph.rgraph --bind 127.0.0.1:8080 --allow-anonymous --cors "*"
# Open http://127.0.0.1:8080/ or POST JSON to http://127.0.0.1:8080/paths/pair
```

For Parquet imports, `--external` builds, `rgraph-mcp` setup, multi-dataset routing, and open datasets (`Common Crawl 2026`, `ICIJ`, `EU TED`), see the [Getting Started](https://docs.unbatch.dev/rgraph/getting-started/) and [CLI Reference](https://docs.unbatch.dev/rgraph/ingestion-and-cli-reference/) documentation.

---

## Embedded Rust API

```toml
[dependencies]
rgraph-core = "0.1.3"
```

```rust
use rgraph_core::hot_cols::EdgePredicate;
use rgraph_core::pack::open_snapshot_verified;
use rgraph_core::query::PairQuery;
use rgraph_core::search::Searcher;
use rgraph_core::temporal::{HopTemplate, TemporalBounds};

let snap = open_snapshot_verified("mygraph.rgraph", true)?;
snap.warm();

let alice = snap.resolve_ref("Person:p_alice").expect("alice");
let acc2 = snap.resolve_ref("Account:acc_2002").expect("acc_2002");

let pred = EdgePredicate::new().with_min_ts(1_700_000_000).with_min_amount(1000.0);
let temporal = TemporalBounds::monotonic().with_max_gap(86_400);
let template = HopTemplate::parse(&snap.schema, "HAS_ACCOUNT:Account,TRANSFERS_TO:Account")?;

let view = snap.view_profile("default").unwrap().with_filter(pred);
let mut searcher = Searcher::new(snap.graph.node_count());
let (best, _stats) = PairQuery::new(alice, acc2)
    .max_hops(4)
    .cost_cap(20.0)
    .temporal(temporal)
    .hop_template(&template)
    .run(&mut searcher, view);

assert!(best.is_some());
```

See [`crates/rgraph-core/README.md`](crates/rgraph-core/README.md) for `DeltaOverlay` usage and [`crates/rgraph-core/examples/custom_filter.rs`](crates/rgraph-core/examples/custom_filter.rs) for custom `HopFilter` and `PathFilter` rules.

---

## Benchmarks & Memory

All measurements run on a single host (`Intel Core i9-14900KF`, 256 GiB DDR5, NVMe SSD, `--release` with `lto = true`, `codegen-units = 1`). Full methodology, arena pool sizing, and reproducible commands live in [docs/benchmarks.md](docs/benchmarks.md).

### Latency Scaling (10k to 5M Nodes)

![Query Latency vs. Graph Size (10k to 5M Nodes)](docs/assets/chart-bench-scaling.png)

### Common Crawl 2026 Hostgraph (250.6M Nodes / 4.39B CSR Arcs, Compressed `RGRAPH01`)

Verified inside OS-enforced **8 GiB**, **16 GiB**, and **64 GiB** RAM caps (`cc-2026-host`: **250,557,393 nodes, 2,195,482,268 directed edges, 4,390,964,536 CSR arcs** — crossing `u32::MAX`, `15.14 GiB` hot CSR vs `23.48 GiB` flat):

| Workload / RAM Cap | Configuration | Result | Notes |
|---|---|---:|---|
| External build (`8 GiB` cap) | `--external --compress-csr --id-mode dense-u32 --memory-budget-mb 2048` | **`1.51 GiB` peak RSS** | Built directly from 240 `.gz` shards (`24.49 GiB` `.rgraph`, `CRC32C --verify` in `20.7 s`) |
| `rgraphd` @ **8 GiB** RAM | `hybrid` NVMe, `dense_permits=0`, `--trusted-open` | **`63.4 ms` boot** / **`4.22 ms` `pair` p50** | `51 MiB` private heap, `ppr` `1.02 ms`, `4 * N` `/components` `4.10 s` |
| `rgraphd` @ **16 GiB** RAM | `hybrid` NVMe, `dense=1` (`256 MiB`), `--trusted-open` | **`59.0 ms` boot** / **`1.17 ms` `pair` p50** | `52 MiB` private heap, `ppr` `0.50 ms` |
| `rgraphd` @ **64 GiB** RAM | `ram` resident (`16.09 GiB` WS), `dense=4`, `evict_then_warm` | **`1.60 s` ready** / **`2.57 ms` `pair` p50** | `ppr` `0.66 ms`, `4 * N` `/components` `4.13 s` (`5,415,456` components) |

### Common Crawl 2026 Domain Hostgraph (145.6M Nodes / 3.33B CSR Arcs)

| Workload | Parameters | Result | Notes |
|---|---|---:|---|
| Hot CSR RAM | Adaptive `u32` offsets, implicit `deg` | **16.72 GiB** | Exact `9 * N + 10 * M` B (`21.60 GiB` `.rgraph`, `10.95 GiB` `.rgraph.gz`) |
| `open` / `warm` | `mmap` open / 4-thread parallel prefault | **0.164 ms** / **1.24 s** | Verified header checksum; `13.5 GiB/s` prefault |
| `pair` (`hub=5k`, `hops=5`, A*) | 100 random active pairs | **8.42 ms** p50 | Admissible reverse A* pruning |
| `pair` (`hub=50k`, `hops=5`, A*) | 100 random active pairs | **79.39 ms** p50 | 3.03× faster than unassisted Bellman-Ford (`240.7 ms`) |
| `ppr` (Local Push) | 20 seeds, `alpha=0.15`, `eps=1e-4` | **0.083 ms** p50 | Sub-millisecond on 145.6M nodes / 3.33B arcs |
| `cross` (`100 × 100`) | 10,000 directed pairs, `hops=4`, 16 threads | **0.96 s** | `10,389 pairs/sec` |
| `components` (Afforest WCC) | Full 145.6M nodes / 3.33B arcs | **1.39 s** | `2.40B arcs/sec` (`2,856,670` components) |

### Memory Footprint Comparison

![Hot RAM Footprint vs. Graph Size (10M to 500M Nodes)](docs/assets/chart-memory-scaling.png)

| Engine | Model | RAM (100M nodes / 250M edges) | Startup / Open | Hop-Constrained Weighted + Yen's | Embeddable Rust Lib |
|---|---|---:|---:|---|---|
| **`rgraph`** | Immutable mmap CSR + optional `DeltaOverlay` | **~3.2 GiB** (`9*N + 10*M`) | **< 1 ms** mmap | Native kernel, A*, temporal, hub rules | Yes (`memmap2` only) |
| **`petgraph`** | In-memory Rust structs | ~18 to 30 GiB | Rebuild per process | Custom | Yes |
| **Neo4j / Memgraph** | OLTP property graph DB | ~40 to 100+ GiB | Minutes | Post-hoc / Cypher | No (server) |
| **Kuzu** | Embedded columnar graph DB | Disk + buffer pool | Fast open | Cypher-focused | Yes (C++/bindings) |

---

## Workspace & Bindings

| Package | Role | Key Dependencies |
|---|---|---|
| [`crates/rgraph-core`](crates/rgraph-core/README.md) | CSR kernel, `RGRAPH01` codec, `QueryEngine`, search, analytics, temporal, delta, ingest | Optional `memmap2` (`0` deps with `--no-default-features`) |
| [`crates/rgraph-cli`](crates/rgraph-cli/README.md) | Standalone `rgraph` CLI (20 subcommands incl. `compress`/`decompress`, optional `--features parquet`) | `rgraph-core`, `flate2` (optional `parquet`, `arrow-array`, `arrow-schema`) |
| [`crates/rgraph-service`](crates/rgraph-service/README.md) | `rgraphd` HTTP/1.1 daemon (`ram`/`hybrid` NVMe, `evict_then_warm`), Web Explorer, R2/S3 sync, MCP (`POST /mcp` + `rgraph-mcp`) | `rgraph-core`, `axum`, `tokio`, `serde`, `serde_json`, `toml`, `reqwest`, `rustls`, `flate2`, `sha2` |
| [`crates/rgraph-ffi`](crates/rgraph-ffi/README.md) | 39-symbol flat C-ABI (`cdylib` + [`include/rgraph.h`](crates/rgraph-ffi/include/rgraph.h)) | `rgraph-core` |
| [`crates/rgraph-wasm`](crates/rgraph-wasm/README.md) | `wasm-bindgen` browser engine and static R2 demo | `rgraph-core` (`default-features = false`), `wasm-bindgen` |
| [`crates/rgraph-py`](crates/rgraph-py/README.md) | PyO3 (`abi3-py39`) Python bindings (`from_arrow`, `to_numpy`, `to_networkx`, `to_mermaid`) | `rgraph-core`, `pyo3` |
| [`bindings/go`](bindings/go/README.md) | Go SDK (bounded channel arena pool + `release()`, `context.Context` cancel; `CGO_ENABLED=0` on Windows, `cgo` on Unix) | Go stdlib |
| [`examples/`](examples/README.md) & [`fuzz/`](fuzz/README.md) | Sample entity/transaction CSVs, `schema.toml`, `rgraphd.toml`, and `cargo-fuzz` targets | None |

---

## Non-Goals

`rgraph` does not target:
- Concurrent multi-writer OLTP ACID transactions. Pair immutable snapshots with `rgraph refresh`, atomic `POST /admin/reload` or `/admin/sync`, and bounded `DeltaOverlay` mutations.
- General Cypher, Gremlin, or SPARQL query planning.
- Distributed multi-machine graph sharding (100M to 500M+ node CSR snapshots fit in single-host RAM).

---

## Documentation

- **Docs ([docs.unbatch.dev](https://docs.unbatch.dev/rgraph/))**: [Home](https://docs.unbatch.dev/rgraph/) · [Why rgraph](https://docs.unbatch.dev/rgraph/why-rgraph/) · [Getting Started](https://docs.unbatch.dev/rgraph/getting-started/) · [Architecture](https://docs.unbatch.dev/rgraph/architecture/) · [RGRAPH01 Format](https://docs.unbatch.dev/rgraph/rgraph01-binary-format/) · [CLI Reference](https://docs.unbatch.dev/rgraph/ingestion-and-cli-reference/) · [HTTP & MCP](https://docs.unbatch.dev/rgraph/http-service-and-mcp/) · [Language Bindings](https://docs.unbatch.dev/rgraph/language-bindings/) · [Benchmarks](https://docs.unbatch.dev/rgraph/benchmarks-and-memory/) · [Open Datasets](https://docs.unbatch.dev/rgraph/open-datasets-and-r2/) · [Security & Fuzzing](https://docs.unbatch.dev/rgraph/security-and-fuzzing/) · [Roadmap](https://docs.unbatch.dev/rgraph/roadmap/)
- **Repository docs**: [Docs Index](docs/index.md) · [Architecture](docs/architecture.md) · [Benchmarks](docs/benchmarks.md) · [HTTP Service & MCP](docs/service.md) · [Roadmap](docs/roadmap.md) · [Open Datasets ETL](scripts/datasets/README.md)
- **Project**: [Changelog](CHANGELOG.md) · [Contributing](CONTRIBUTING.md) · [Security Policy](SECURITY.md)

## License

Licensed under the Apache License, Version 2.0 ([LICENSE](LICENSE)).
