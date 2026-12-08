# `rgraph` Benchmarks and Memory Footprint

## Memory Footprint

![Hot RAM Footprint vs. Graph Size (10M to 500M Nodes)](assets/chart-memory-scaling.png)

An `RGRAPH01` snapshot with `N` nodes and `M` undirected/directed edges (`2M` stored CSR half-arcs) uses adaptive CSR offsets and omits `node.deg` whenever node degrees match `off[u+1] - off[u]`.

| Section | Type | Footprint | Notes |
|---|---|---:|---|
| `csr.off` | `u32` (or `u64` if `2M > 4.29B`) | `(N + 1) * 4` B | Adaptive offsets (`8 B/node` above 4.29B arcs) |
| `csr.adj` | `u32` | `2M * 4` B (`8 * M` B) | Target node IDs |
| `csr.etype` | `u8` | `2M * 1` B (`2 * M` B) | Edge type (`0..63`) + `FORWARD` bit |
| `node.label` | `u8` | `N * 1` B | Label ID (`0..=255`) |
| `node.penalty` | `f32` | `N * 4` B | Precomputed logarithmic degree penalty |
| Optional `node.deg` | `u32` | `N * 4` B | Stored only when explicit degree overrides exist |
| Optional `csr.arc_weights` | `f32` | `2M * 4` B (`8 * M` B) | Stored only when explicit per-edge weights exist |
| Optional `CsrArcTimestamps` (`29`) | `i64` | `2M * 8` B (`16 * M` B) | Hot CSR timestamps (`i64::MIN` sentinel) |
| Optional `CsrArcAmounts` (`30`) | `f64` | `2M * 8` B (`16 * M` B) | Hot CSR amounts (`f64::NAN` sentinel) |
| Optional `NodeHotCodes` (`31`) | `u32` | `N * 4` B | Hot category / jurisdiction codes (`0` = unset) |
| Optional `NodeHotScores` (`32`) | `f32` | `N * 4` B | Hot node risk scores (`f32::NAN` sentinel) |

Base hot CSR footprint (up to 4.29B CSR arcs, without optional explicit weights or hot columns):
- **`9 * N + 10 * M` bytes** with implicit CSR degrees (`node.deg` omitted).
- **`13 * N + 10 * M` bytes** when explicit `node.deg` overrides are stored.

On the **145.6M-node, 1.66B-edge** Common Crawl web hostgraph (`3.33B` CSR arcs), the hot CSR uses **16.72 GiB** (`9 * N + 10 * M`), while cold UTF-8 keys, display names, and attributes remain demand-paged on disk via `mmap` (`MADV_RANDOM`).

### Split Sparse / Dense Arena Pool Sizing

![Peak Arena RAM vs. Concurrency](assets/chart-arena-ram.png)

`Searcher::new(n)` allocates `0` dense bytes at creation. Queries settling strictly fewer than `32,768` distinct nodes run inside an open-addressing sparse table (`SPARSE_MAX_CAP = 65,536` × `16 B/slot` across `sparse` and `rehash_buf`, at most `2 MiB` per arena). In `rgraphd`, the sparse pool disables dense spilling (`allow_dense_spill = false`), so `9 * N`-byte dense arrays (`dist: f64` + `level: u8`) are allocated only inside the bounded dense spill pool when a query reaches 32,768 settled nodes:

```text
Service Peak Arena RAM ≈ sparse_permits * 2 MiB + dense_permits * (9 * N bytes)
```

On the 145.6M-node Common Crawl hostgraph (`9 * N ≈ 1.22 GiB`), running 32 sparse permits and 4 dense spill permits caps arena RAM at **~4.9 GiB**, compared to **~39.0 GiB** for 32 uniform dense arenas.

---

## Common Crawl 2026 Web Hostgraph (145.6M Nodes / 1.66B Edges)

Measured on the public Common Crawl `cc-main-2026-sep-oct-nov` domain-level hyperlink graph (**145,593,231 nodes, 1,664,605,536 directed edges, 3,329,211,072 CSR arcs**) on `Intel Core i9-14900KF`, 256 GiB DDR5, NVMe SSD, built with `--release` (`lto = true`, `codegen-units = 1`):

| Benchmark | Parameters | Result | Notes |
|---|---|---:|---|
| Snapshot build | Stream `.gz` + CSR + index + CRC32C write | **~5 min** | `21.60 GiB` `.rgraph` via `Snapshot::from_blobs` |
| Hot CSR RAM | Adaptive `u32` offsets, implicit `deg` | **16.72 GiB** | Exact `9 * N + 10 * M` B for 3.33B arcs |
| `open` (`mmap`) | Zero-copy file map (`21.60 GiB` file) | **0.164 ms** | Includes unconditional header/directory checksum |
| `warm` (prefault) | 4-thread parallel hot CSR page fault | **1.24 s** | `13.5 GiB/s` sustained prefault throughput |
| `pair` (directed, `hub=5k`, `hops=5`, A*) | 100 random active pairs | **8.42 ms** p50 | Admissible reverse A* pruning |
| `pair` (directed, `hub=50k`, `hops=5`, A*) | 100 random active pairs | **79.39 ms** p50 (`240.7 ms` no A*) | 3.03× faster p50, 2.54× fewer settled nodes |
| `ppr` (Local Push) | 20 seeds, `alpha=0.15`, `eps=1e-4` | **0.083 ms** p50 | Sub-millisecond on 145.6M nodes / 3.33B arcs |
| `cross` (`100 × 100`) | 10,000 directed pairs, `hops=4`, 16 threads | **0.96 s** | `10,389 pairs/sec` |
| `components` (Afforest WCC) | Full 145.6M nodes / 3.33B CSR arcs | **1.39 s** | `2.40B arcs/sec` (`2,856,670` components, giant = `142.67M`) |

---

## Reproducible Scaling Benchmarks (10k to 5M Nodes)

![Query Latency vs. Graph Size (10k to 5M Nodes)](assets/chart-bench-scaling.png)

Measured on the same `Intel Core i9-14900KF` host (`cargo build --release --locked -p rgraph-cli`) using `rgraph generate --nodes N --avg-degree 10 --seed 42`, `rgraph bench --queries 100 --max-hops 5 --cost-cap 18 -k 3 --seed 7`, and `rgraph components --top 3 --json` (median of 3 runs):

| Nodes | Edges (CSR Arcs) | `open + warm` | `pair` p50 | `pair` p95 | `yen` (k=3) p50 | `components` (WCC) |
|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 50k (100k) | 0.6 ms | 0.41 ms | 0.79 ms | 0.51 ms | 4.91 ms |
| 25,000 | 125k (250k) | 0.9 ms | 0.64 ms | 1.29 ms | 0.70 ms | 6.85 ms |
| 50,000 | 250k (500k) | 2.1 ms | 0.63 ms | 1.26 ms | 0.63 ms | 8.09 ms |
| 100,000 | 500k (1M) | 2.4 ms | 0.90 ms | 1.70 ms | 0.84 ms | 10.84 ms |
| 250,000 | 1.25M (2.5M) | 5.4 ms | 0.87 ms | 1.60 ms | 0.91 ms | 15.75 ms |
| 500,000 | 2.5M (5M) | 9.5 ms | 0.83 ms | 2.03 ms | 0.80 ms | 22.63 ms |
| 1,000,000 | 5M (10M) | 19.4 ms | 1.09 ms | 2.12 ms | 1.00 ms | 42.58 ms |
| 2,000,000 | 10M (20M) | 38.8 ms | 1.09 ms | 2.43 ms | 1.01 ms | 73.56 ms |
| 5,000,000 | 25M (50M) | 99.1 ms | 1.16 ms | 2.68 ms | 1.18 ms | 173.37 ms |

Across a 500× increase in graph size (`10k` to `5M` nodes), full-graph `components` and `open + warm` scale linearly, while local hop-bounded `pair` p50 rises only from `0.41 ms` to `1.16 ms` because the search settles ~1,180 nodes on average inside the sparse arena.

---

## Kernel Microbenchmarks and 50k-Node Suite

Run the built-in zero-extra-dependency benchmark suite:

```bash
cargo bench --locked -p rgraph-core --bench engine_bench
```

Measured on `Intel Core i9-14900KF` against the deterministic synthetic heterogeneous graph (**50,000 nodes, 250,000 edges, 10 hubs, hot CSR = 2.81 MiB**):

| Workload | Samples | Mean | p50 | p95 | p99 |
|---|---:|---:|---:|---:|---:|
| `pair` (no potential, `max_hops=6`, `cost_cap=18`) | 100 | 1.72 ms | 1.51 ms | 3.36 ms | 4.47 ms |
| `pair` (reverse A* potential, `max_hops=6`) | 100 | 2.57 ms | 2.13 ms | 6.29 ms | 7.49 ms |
| `yen` (`k=5`, `max_hops=6`, `max_candidates=50`) | 40 | 4.05 ms | 3.66 ms | 7.78 ms | 10.91 ms |
| `enumerate` (`shortest_only=true`, `max_hops=5`, `limit=20`) | 40 | 31.8 µs | 24.1 µs | 67.9 µs | 139.4 µs |
| `expand` (`depth=2`, `node_limit=200`) | 50 | 14.6 µs | 12.9 µs | 31.7 µs | 45.5 µs |
| `expand` sorted-CSR (single edge type) | 50 | 1.7 µs | 0.8 µs | 2.9 µs | 39.0 µs |
| `expand` with `EdgePredicate` pushdown | 50 | 4.1 µs | 0.5 µs | 19.4 µs | 25.2 µs |
| `components` (full 50k-node scan) | 5 | 1.92 ms | 1.89 ms | 2.02 ms | 2.02 ms |

Additional microbenchmarks on the same host:
- **Hardware SSE4.2 CRC32C**: **11.93 to 12.00 GiB/s** (`9.1×` faster than `FNV-1a-64` at `1.31 to 1.32 GiB/s`).
- **Sorted-CSR `expand::neighbourhood` (500k-deg hub)**: **2.9 µs** p50 via `O(log deg)` Chiba-Nishizeki binary search.
- **Empty `DeltaOverlay` fast path**: **0 ns** overhead (single `Option::is_some()` branch).

On a 50k-node graph that fits inside L3 cache, reverse A* setup overhead outweighs pruning savings. On 10M to 150M+ node graphs or high-hop hub queries, reverse A* pruning, sorted-CSR binary search, and split sparse/dense pools yield multi-fold latency and RAM reductions.
