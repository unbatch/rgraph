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
| Optional `node.penalty` | `f32` | `N * 4` B (or `0` B) | Precomputed logarithmic degree penalty; omitted when `alpha == 0.0` |
| Optional `node.deg` | `u32` | `N * 4` B | Stored for explicit degree overrides or large compressed snapshots omitting `csr.off` |
| Compressed `csr.comp_off` + `csr.comp_data` | `u32`/`u64` + StreamVByte-4 | `~2.6–2.8 B/arc` | Replaces `csr.adj + csr.etype` (`5.0 B/arc`) when `--compress-csr` / `rgraph compress` is used (`-36%` hot RAM on web graphs) |
| Optional `csr.arc_weights` | `f32` | `2M * 4` B (`8 * M` B) | Stored only when explicit per-edge weights exist |
| Optional `CsrArcTimestamps` (`29`) | `i64` | `2M * 8` B (`16 * M` B) | Hot CSR timestamps (`i64::MIN` sentinel) |
| Optional `CsrArcAmounts` (`30`) | `f64` | `2M * 8` B (`16 * M` B) | Hot CSR amounts (`f64::NAN` sentinel) |
| Optional `NodeHotCodes` (`31`) | `u32` | `N * 4` B | Hot category / jurisdiction codes (`0` = unset) |
| Optional `NodeHotScores` (`32`) | `f32` | `N * 4` B | Hot node risk scores (`f32::NAN` sentinel) |
| Opt-in Tier 2 `ProfileAccelerator` | `u32` + `f32` + bitset | `8 * arcs_in_profile + N / 8` B | Pre-checkable via `ProfileAccelerator::estimate_bytes` and bounded by `accelerate_max_mb` |

Base hot CSR footprint (up to 4.29B CSR arcs, without optional explicit weights or hot columns):
- **`9 * N + 10 * M` bytes** with implicit CSR degrees (`node.deg` omitted).
- **`13 * N + 10 * M` bytes** when explicit `node.deg` overrides are stored.

On the **145.6M-node, 1.66B-edge** Common Crawl web hostgraph (`3.33B` CSR arcs), the hot CSR uses **16.72 GiB** (`9 * N + 10 * M`), while cold UTF-8 keys, display names, and attributes remain demand-paged on disk via `mmap` (`MADV_RANDOM`).

### Split Sparse / Dense Arena Pool Sizing

![Peak Arena RAM vs. Concurrency](assets/chart-arena-ram.png)

`Searcher::new(n)` allocates `0` dense bytes at creation. Queries settling fewer than `sparse_max_cap / 2` (default `32,768`) distinct nodes stay inside an open-addressing sparse table (`<= 1 MiB` steady-state; `rehash_buf` is freed immediately after growth). In `rgraphd`, the sparse pool disables dense spilling (`allow_dense_spill = false`); larger queries promote to a bounded **2-level paged dense arena** (`PAGE_SHIFT = 8`, 256 nodes = `2.25 KiB`/page, capped by `dense_arena_max_mb`) — or return `422 dense_disabled` when `dense_permits = 0` on tight `8 GiB` hosts:

```text
Service Peak Arena RAM ≈ sparse_permits * 1 MiB + dense_permits * min(9 * N, dense_arena_max_bytes)
```

On the 250.6M-node Common Crawl hostgraph (`9 * N ≈ 2.10 GiB`), capping `dense_arena_max_mb = 256` with `16` sparse permits and `1` dense permit bounds arena RAM to **`~272 MiB`** (and `dense_permits = 0` bounds it to `~16 MiB`), compared to `~67 GiB` for 32 uniform dense arenas.

---

## Billion-Arc Web Graphs: 8 GiB, 16 GiB, and 64 GiB RAM Verification

All measurements below were collected on `Intel Core i9-14900KF`, NVMe SSD (`--release`, `lto = true`, `codegen-units = 1`) with `rgraph` / `rgraphd` executed inside **OS-enforced hard memory commit limits** (`8 GiB`, `16 GiB`, `64 GiB` via Windows Job Objects `JOB_OBJECT_LIMIT_JOB_MEMORY` + `--memory-limit-mb`).

### 1. Common Crawl 2026 Hostgraph (`cc-2026-host`: 250.6M Nodes / 2.20B Edges / 4.39B CSR Arcs)

Crosses the `u32::MAX = 4.29B` CSR arc boundary (omitting `u64 csr.off` in favor of `u32 node.deg`, saving `0.93 GiB` / `1.00 GB`, while `csr.comp_off` widens to `u64` because `csr.comp_data > 4 GiB`):

- **Bounded-RAM external build** (`rgraph import --external --compress-csr --id-mode dense-u32 --no-header --memory-budget-mb 2048 --partitions 1024 --threads 16` directly from 240 `.gz` shards, `12.17 GiB`): completed inside an **`8 GiB` OS RAM cap** at **`1.51 GiB` peak RSS / `2.26 GiB` peak commit**, producing a **`24.49 GiB`** compressed `RGRAPH01` snapshot (**`15.14 GiB` hot CSR** vs `23.48 GiB` uncompressed — **`-8.34 GiB` / `-35.5%` saved**).
- **Full parallel verification** (`rgraph inspect --verify`, all 29 sections): **`20.74 s`**, **`50.2 MiB` peak commit** (`CRC32C OK`).
- **Live `rgraphd` HTTP serving under OS memory caps**:

| Host RAM Cap | `rgraphd` Mode | `/readyz` Startup | Peak Commit / Private Heap | `pair` p50 | `ppr` p50 | `4 * N` `/components` |
|---|---|---:|---:|---:|---:|---:|
| **8 GiB** | `hybrid`, `dense_permits=0`, `--trusted-open` | **63.4 ms** | `1,010 MiB` / `51 MiB` | **4.22 ms** | **1.02 ms** | **4.10 s** (`5,415,456` WCC) |
| **16 GiB** | `hybrid`, `dense_permits=1` (`256 MiB`), `--trusted-open` | **59.0 ms** | `1,010 MiB` / `52 MiB` | **1.17 ms** | **0.50 ms** | **4.34 s** |
| **64 GiB** | `ram` (100% resident, `16.09 GiB` WS), `dense=4` (`1024 MiB`) | **1.60 s** | `1,010 MiB` / `52 MiB` | **2.57 ms** | **0.66 ms** | **4.13 s** |

*(Real multi-hop check on `cc-2026-host`: `Node:com.github` (`deg=1,331,003`) → `Node:org.rust-lang` (`deg=1,427`) resolves via `KeyRadixIndex` and returns shortest path in **19.9 ms**.)*

### 2. Flat vs. Compressed CSR on `cc-2026-domain` (145.6M Nodes / 3.33B CSR Arcs)

Streaming compression (`rgraph compress`) locally converted the `21.60 GiB` flat `cc-2026-domain` snapshot to `15.50 GiB` (`10.62 GiB` hot CSR) in **175.7 s** using **`234 MiB` peak RSS / `357 MiB` peak commit**. Both formats produce **bit-identical paths and settled node counts**:

| Metric (`--trusted-open`) | Flat CSR (`21.60 GiB`) | Compressed CSR (`15.50 GiB`) | Delta |
|---|---:|---:|---|
| Hot CSR RAM | `16.72 GiB` | **`10.62 GiB`** | **`-36.5%` (`-6.10 GiB`) — fits 100% in `16 GiB` RAM** |
| `open + warm` (`rgraph bench`) | `1,299 ms` | **`829–899 ms`** | **`-31%` faster warmup** |
| `pair` p50 (`strict`, `hops=5`, 30 queries) | `2.70 ms` | **`2.74 ms`** | `+1.5%` (exact `found=2/30`, `avg_settled=165,650.1`) |
| `yen` (`k=3`) p50 (`strict`, `hops=5`) | `1.94 ms` | **`2.24 ms`** | `+0.30 ms` (exact `total_paths=6`) |
| `pair` p50 (`default`, `hub=50k`, `hops=4`) | `87.83 ms` | **`105.37 ms`** | `+20%` (exact `found=6/20`, `avg_settled=754,810.9`) |
| `rgraphd` `@ 16 GiB` `ram` mode + reload (`evict_then_warm`) | Cannot fit in `ram` mode (`16.72 GiB`) | **`200 OK`** (`double_buffer` rejected in `1.5 ms`) | Resident + `1×`-RAM hot reload inside `16 GiB` |
| `rgraphd` `@ 8 GiB` (`hybrid`, `dense_permits=0`) | Requires `hybrid` NVMe (cannot fit `ram`) | **`58.2 ms` boot**, `pair p50 = 1.60 ms`, `34 MiB` private heap | Runs in `hybrid` NVMe on `8 GiB` VM / laptop |

### Where Compressed CSR & Hybrid Mode Pay Off (and Where They Don't)

- **Big win**: building `100M–250M+` node / `2B–4B+` arc graphs on `8–16 GiB` machines (`1.5 GiB` RSS vs OOM), fitting `3B+`-arc snapshots resident inside `16 GiB` RAM, hot-reloading within `1×` RAM (`evict_then_warm`), `< 1 ms` `--trusted-open` startup, and preventing dense-arena / `/components` OOMs on `8–64 GiB` hosts.
- **No need to turn on**: graphs under `~50M` nodes on hosts with ample RAM (`64–256 GiB`) — flat CSR is already fast and avoids the `+1.5%..+20%` varint decode cost.

---

## Common Crawl 2026 Domain Hostgraph (145.6M Nodes / 1.66B Edges)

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

Run the built-in zero-extra-dependency benchmark suite or benchmark any synthetic or production snapshot via the CLI:

```bash
# Built-in 50k-node / 250k-edge microbenchmark suite (no extra crates)
cargo bench --locked -p rgraph-core --bench engine_bench

# Benchmark any synthetic or production snapshot via CLI
rgraph generate --nodes 50000 --avg-degree 10 --out bench.rgraph
rgraph bench bench.rgraph --queries 200 -k 5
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
