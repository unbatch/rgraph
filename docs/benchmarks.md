# `rgraph` Benchmarks & Memory Footprint

## Memory Footprint

The hot CSR memory of an `RGRAPH01` snapshot with `N` nodes and `M` edges (`2M` stored CSR arcs) uses **adaptive CSR offsets** and **implicit CSR degrees** (omitting the redundant `deg` section whenever degrees match `off[u+1] - off[u]`):

| Section | Type | Footprint | Notes |
|---|---|---:|---|
| `csr.off` | `u32` (or `u64` if `2M > 4.29B`) | `(N + 1) * 4` B | Adaptive offsets (`8` B/node above 4.29B arcs) |
| `csr.adj` | `u32` | `2M * 4` B (`8 * M` B) | Target node IDs |
| `csr.etype` | `u8` | `2M * 1` B (`2 * M` B) | Packed edge type + `FORWARD` bit |
| `node.label` | `u8` | `N * 1` B | Label ID (`0..=255`) |
| `node.penalty` | `f32` | `N * 4` B | Precomputed logarithmic degree penalty |
| Optional `node.deg` | `u32` | `N * 4` B | Stored only when explicit degree overrides exist |
| Optional `csr.arc_weights` | `f32` | `2M * 4` B (`8 * M` B) | Stored only when explicit per-edge weights exist |
| Optional `CsrArcTimestamps` (`29`) | `i64` | `2M * 8` B (`16 * M` B) | Hot CSR timestamps (`i64::MIN` sentinel) |
| Optional `CsrArcAmounts` (`30`) | `f64` | `2M * 8` B (`16 * M` B) | Hot CSR amounts (`f64::NAN` sentinel) |
| Optional `NodeHotCodes` (`31`) | `u32` | `N * 4` B | Hot category / jurisdiction codes (`0` = unset) |
| Optional `NodeHotScores` (`32`) | `f32` | `N * 4` B | Hot node risk scores (`f32::NAN` sentinel) |

Total base hot footprint (standard graph up to 4.29B arcs, without optional explicit weights or hot columns):
- **`9 * N + 10 * M` bytes** with implicit CSR degrees (`deg` omitted)
- **`13 * N + 10 * M` bytes** when explicit `deg` overrides are stored

For example, on the public **145.6M-node, 1.66B-edge** Common Crawl web hostgraph (`3.33B` CSR arcs), the hot CSR occupies **16.72 GiB** (`9 * N + 10 * M` with implicit CSR degrees) — comfortably inside a single host's RAM — while cold UTF-8 keys, display names, and `NodeAttrs`/`EdgeAttrs` stay page-cached on disk via `mmap` (`MADV_RANDOM`).

### Split Sparse / Dense Arena Pool RAM Budgeting

Each reusable `Searcher` arena allocates **`0` dense bytes** on creation (`Searcher::new(n)`), running small queries (`<= 32,768` settled nodes) entirely inside a bounded L2-resident open-addressing sparse table (up to `~2 MiB` worst-case across both round buffers at `SPARSE_MAX_CAP = 65,536` × `16 B/slot`, with `allow_dense_spill = false` in `rgraphd`'s sparse pool). Dense `9 * N`-byte arrays (`dist: f64` + `level: u8`) are allocated only inside `rgraphd`'s bounded dense spill pool when a query spills past `32,768` settled nodes:

```text
Service Peak Arena RAM ≈ sparse_permits * 2 MiB + dense_permits * (9 * N bytes)
```

For example, on the **145.6M-node** Common Crawl hostgraph (`9 * N ≈ 1.22 GiB`), serving **32 concurrent interactive sparse queries + 4 dense spill permits** budgets only **~4.9 GiB** of arena RAM instead of ~39 GiB for a uniform dense pool.

---

## Billion-Arc Public Benchmark: Common Crawl 2026 Web Hostgraph (145.6M Nodes / 1.66B Edges)

Measured on the public **Common Crawl `cc-main-2026-sep-oct-nov` domain-level hyperlink graph** (**145,593,231 domain nodes, 1,664,605,536 directed edges, 3,329,211,072 stored CSR arcs**) on `Intel Core i9-14900KF` (256 GiB DDR5, NVMe SSD, `--release` with `lto = true`):

| Benchmark | Parameters | Result | Notes |
|---|---|---:|---|
| Snapshot build | stream `.gz` + CSR + index + CRC32C write | **~5 min** | `21.60 GiB` `.rgraph` via `Snapshot::from_blobs` |
| Hot CSR RAM | adaptive `u32` offsets + implicit `deg` | **16.72 GiB** | Exact `9*N + 10*M` bytes for 3.33B arcs |
| `open` (`mmap`) | zero-copy file map (`21.60 GiB` file) | **0.164 ms** | Instant open |
| `warm` (prefault) | parallel hot CSR page fault | **1.24 s** | **13.5 GiB/s** sustained prefault |
| `pair` (directed, `hub=5k`, `hops=5`, + A*) | 100 random active pairs | **8.42 ms** p50 | Admissible reverse A* pruning |
| `pair` (directed, `hub=50k`, `hops=5`, + A*) | 100 random active pairs | **79.39 ms** p50 (`240.7 ms` no A*) | **3.03× faster p50**, `2.54×` fewer settled |
| `ppr` (Local Push) | 20 seeds, `alpha=0.15`, `eps=1e-4` | **0.083 ms** p50 | Sub-millisecond on 145.6M nodes / 3.33B arcs |
| `cross` (100 × 100) | 10,000 directed pairs, `hops=4`, 16 threads | **0.96 s** | **10,389 pairs/sec** |
| `components` (Afforest WCC) | full **145.6M nodes / 3.33B CSR arcs** | **1.39 s** | **2.40B arcs/sec** (`2,856,670` components, giant=`142.67M`) |

---

## Kernel Micro-Architecture Benchmarks

| Kernel Primitive | Measurement | Baseline / Comparison |
|---|---|---|
| Hardware SSE4.2 **CRC32C** section checksum | **12.00 GiB/s** | **9.1× faster** than `FNV-1a-64` (`1.32 GiB/s`) |
| Sorted-CSR `expand::neighbourhood` (500k-deg hub) | **2.9 µs** p50 | `O(log deg)` Chiba–Nishizeki binary-search probing eliminates hub row scans |
| `DeltaOverlay` empty fast path | **0 ns** overhead | Single `Option::is_some()` branch when no CDC mutations are active |

---

## Reproducible Microbenchmarks

Run the built-in zero-extra-dependency benchmark suite:

```bash
cargo bench -p rgraph-core --bench engine_bench
```

Or benchmark any real or synthetic snapshot with the CLI:

```bash
rgraph generate --nodes 50000 --avg-degree 10 --out bench.rgraph
rgraph bench bench.rgraph --queries 200 -k 5
```

### Synthetic 50k-Node Reference (`cargo bench -p rgraph-core --bench engine_bench`)

Measured on a deterministic synthetic heterogeneous graph (**50,000 nodes, 250,000 edges, 10 hubs, hot CSR = 2.81 MiB**):

| Workload | Samples | Mean | p50 | p95 | p99 |
|---|---:|---:|---:|---:|---:|
| `pair` (no potential, `max_hops=6`, `cost_cap=18`) | 100 | ~1.6 ms | ~1.4 ms | ~2.8 ms | ~4.0 ms |
| `pair` (with reverse A* potential, `max_hops=6`) | 100 | ~2.7 ms | ~2.2 ms | ~6.9 ms | ~8.3 ms |
| `yen` (`k=5`, `max_hops=6`, `max_candidates=50`) | 40 | ~4.2 ms | ~3.7 ms | ~8.4 ms | ~9.0 ms |
| `enumerate` (`shortest_only=true`, `max_hops=5`, `limit=20`) | 40 | ~33 µs | ~27 µs | ~77 µs | ~82 µs |
| `expand` (`depth=2`, `node_limit=200`) | 50 | ~25 µs | ~21 µs | ~78 µs | ~84 µs |
| `components` (full 50k-node graph scan) | 5 | ~1.9 ms | ~1.8 ms | ~1.9 ms | ~1.9 ms |

> **Note:** On larger graphs (10M–150M nodes) or denser high-hop queries, reverse A* potentials (`Potential::build`), sorted-CSR binary search, and split sparse/dense arenas provide orders-of-magnitude larger speedups than on a 50k-node graph that already fits entirely in L3 cache.
