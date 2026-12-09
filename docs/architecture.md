# `rgraph` Architecture

## 1. Dual-Arc CSR Representation

Every edge `(u, v)` with edge type `t` in `0..64` is stored as two CSR half-arcs:

- **Forward arc** in `u`'s adjacency slice: `adj[a] = v`, `etype[a] = t | 0x80` (`FORWARD` bit set).
- **Reverse arc** in `v`'s adjacency slice: `adj[b] = u`, `etype[b] = t` (`FORWARD` bit clear).

When `COMPAT_FLAG_SORTED_CSR` (`1 << 16`) is set, `build_csr` and `build_csr_with_hot_cols` sort each node's slice `(etype, adj, optional arc_weight, optional arc_timestamp, optional arc_amount, optional named arc cols)` by `(etype, adj)`. Sorted rows allow `O(log deg)` edge-type slicing (`Graph::arcs_of_code`), exact arc lookup (`Graph::find_arc_exact`), and binary-search induced-edge probing in `expand::neighbourhood`, while readers still accept legacy unsorted snapshots.

Storing both directions in one CSR supports five traversal modes without maintaining a separate transposed graph:

- `Direction::Undirected`: accepts both forward and reverse arcs.
- `Direction::Outgoing`: accepts only arcs with the `FORWARD` bit set.
- `Direction::Incoming`: accepts only arcs with the `FORWARD` bit clear.
- `Direction::Schema`: checks each edge type's `directed` flag (directed types follow forward arcs; undirected types follow both). `Direction::SchemaReverse` is its exact transpose for reverse A* and bidirectional BFS.

### Capacity and Types

| Field / Type | Width / Limit | Details |
|---|---|---|
| `NodeId` | `u32` | Up to ~4.29 billion nodes (`u32::MAX` reserved as sentinel) |
| `CsrOff` | `u32` or `u64` | Adaptive: `Region<u32>` (`4 B/node`) up to `2M <= u32::MAX` (~4.29B arcs), widening to `Region<u64>` (`8 B/node`) above; on compressed CSR with `> 4.29B` arcs and no per-arc hot columns, `csr.off` is omitted in favor of `node.deg` (`4 B/node`) |
| `node.deg` | Omitted or `u32` | Omitted (`0 B/node`) when node degrees equal `off[u+1] - off[u]`; stored as `Region<u32>` for explicit degree overrides or large compressed snapshots omitting `csr.off` |
| `node.penalty` | Optional `f32` | Precomputed `4 B/node` logarithmic penalty; omitted (`elem_len == 0`, `0 B/node`) when `degree_penalty_alpha == 0.0` (or computed on the fly via `penalty_lut` when absent) |
| `EdgeTypeId` | `u8` (max `64`) | Filtered in hot loops with a `u64` bitmask |
| `LabelId` | `u8` (max `255`) | `0` is `"Unknown"`, `1..=255` are named labels filtered with a `[u64; 4]` bitmask (`View::with_allowed_labels`) |
| `arc_weights` | Optional `f32` | Explicit per-edge weights; `NaN` falls back to `schema.base_weight` |
| Hot columns | Optional typed arrays | Built-in `arc_timestamps` (`i64`), `arc_amounts` (`f64`), `node_hot_codes` (`u32`), `node_hot_scores` (`f32`), plus named columns (`HotColScope::{Node, Arc}`, `HotColType::{I64, U32, F32, F64}`) kept aligned with `sort_csr_rows` |

### Weight and Degree-Penalty Model

For an arc `a` from `u` to `v` of edge type `t` and orientation `is_fwd`:

```text
weight(u -> v) = base + hop_penalty(u, v, t) + (t + 1) * tie_break_eps
```

- `base > 0.0` comes from `arc_weights[a]` if present and finite, otherwise `schema.base_weight(t, is_fwd)` (supporting asymmetric `reverse_weight`).
- Base node penalties are precomputed per node as `alpha * ln(1 + degree(x))` for labels with `penalized = true`, and `0.0` otherwise.
- Each edge type defines an `EndpointPenalty` mode (`crates/rgraph-core/src/schema.rs`):
  - `EndpointPenalty::LabelDefault` (default): `max(node_penalty[u], node_penalty[v])`.
  - `EndpointPenalty::Target`: `max(node_penalty[u], node_penalty[v], degree_penalty(v))`, applying the logarithmic degree penalty to the destination even when its label is not marked `penalized`.
  - `EndpointPenalty::Both`: `max(degree_penalty(u), degree_penalty(v))`, applying the logarithmic degree penalty to both endpoints regardless of label.
- Whenever `degree_penalty_alpha > 0.0`, `Graph` precomputes a 4,096-entry (`16 KiB`) L1-resident `penalty_lut` for `deg < 4096` and falls back to `alpha * ln(1 + deg)` for higher degrees.
- `tie_break_eps` (default `1e-6`) breaks ties deterministically by edge type.

Because every arc weight is strictly positive, optimal walks are simple (loopless) and cumulative cost increases strictly at every hop.

![Logarithmic Degree Penalty Model](assets/chart-degree-penalty.png)

---

## 2. Single-File Binary Format (`RGRAPH01`)

`RGRAPH01` stores a complete queryable snapshot in one little-endian file mapped through `mmap` (or backed by an `Arc<[u8]>` / `Vec<u8>` buffer on `wasm32`, FFI, and Python):

```text
[0..8]      magic = b"RGRAPH01"
[8..12]     format_version = 1 (u32 LE)
[12..16]    flags (u32 LE):
              low  16 bits = INCOMPAT_FLAGS_MASK (bit 0 = COMPRESSED_CSR; unknown bits rejected)
              high 16 bits = COMPAT_FLAGS_MASK   (bit 16 = SORTED_CSR, bit 17 = CHECKSUM_CRC32C)
[16..20]    node_count (u32 LE)
[20..28]    edge_count (u64 LE)
[28..36]    created_at (i64 LE, Unix seconds)
[36..40]    section_count (u32 LE, max 256)
[40..44]    dataset_len (u32 LE)
[44..44+d]  dataset UTF-8 string
[pad to 8]
[directory] section_count * 40-byte entries:
              kind: u32, elem_size: u32, offset: u64, elem_len: u64, checksum: u64, section_flags: u64
[hdr_cksum] 8-byte u64 LE CRC32C or FNV-1a-64 over [0..directory_end], verified on every open
[pad to 64]
[sections]  payloads written at 64-byte aligned offsets
```

### Integrity, Checksums, and Optional Sections

- **Unconditional header checksum**: `parse_header` checks the trailing 8-byte header + directory checksum on every open, catching tampering with offsets, counts, flags, or dataset names before mapping sections.
- **Compressed CSR (`INCOMPAT_FLAG_COMPRESSED_CSR = 1 << 0`)**: replaces flat `csr.adj` + `csr.etype` (`5 B/arc`) with `CsrCompOff = 36` (adaptive `u32`/`u64` byte offsets) and `CsrCompData = 37` (`u8`). Each sorted row is encoded as `(code: u8, run_len: varint, payload_bytes: varint)` runs using StreamVByte-4 delta coding + LEB128 tail, with 256-arc skip tables on hubs (`run_len >= 1024`). Disallowed `(etype, dir)` runs skip in `O(1)` via `payload_bytes`; hot flat loops remain completely unbranched via hoisted `CsrStorage::{Flat, Compressed}` dispatch.
- **Forward-compatible optional sections**: `SECTION_OPTIONAL = 1 << 0` in `section_flags` marks sections that older readers can safely ignore. Sections `1..=27` are required (with `node.penalty` accepting `elem_len == 0`); sections `28..=41` cover optional extensions and compressed CSR:
  - `MetadataJson = 28` (reserved optional UTF-8 metadata slot; validated for UTF-8 on verified open if present in an external file, not currently written by `rgraph` writers),
  - `CsrArcTimestamps = 29` (`i64`, missing sentinel `i64::MIN`),
  - `CsrArcAmounts = 30` (`f64`, missing sentinel `f64::NAN`),
  - `NodeHotCodes = 31` (`u32`, unset sentinel `0`),
  - `NodeHotScores = 32` (`f32`, unset sentinel `f32::NAN`),
  - `HotColManifest = 33` + `HotColData = 34` (extensible named typed hot columns),
  - `LabelIndex = 35` (zero-copy 16-bit Roaring-style Array/Bitset/Run containers accelerating label-filtered `top_degree_nodes` and `search_nodes` with `owned_bytes() == 0` when mapped),
  - `CsrCompOff = 36` + `CsrCompData = 37` (StreamVByte-4/LEB128 compressed CSR sections when `INCOMPAT_FLAG_COMPRESSED_CSR` is set),
  - `KeyRadixIndex = 38` (optional 4 KiB page-fence table — 1 `u64` per 512 entries in `keys.hashes` — bounding cold key lookups to `<= 1` NVMe page I/O),
  - `GraphStats = 41` (optional 16-byte section persisting `min_explicit_weight` for `< 1 ms` `VerifyMode::HeaderOnly` opens).
- **Duplicate and unknown required sections**: duplicate `SectionKind` entries and unknown sections without `SECTION_OPTIONAL` are rejected.
- **Hardware CRC32C (`crates/rgraph-core/src/hash.rs`)**: writers default to Castagnoli CRC32C (`COMPAT_FLAG_CHECKSUM_CRC32C = 1 << 17`), dispatching to SSE4.2 (`_mm_crc32_u64` / `_mm_crc32_u8`) on `x86_64` (~12.00 GiB/s) and a zero-dependency slice-by-8 implementation on ARM64 and `wasm32`. Optional `FNV-1a-64` remains supported.

### Paging, Verification, and Refresh Semantics

- **Hot vs. cold paging (`Snapshot::warm()` and `Snapshot::warm_hybrid()`)**: in RAM-resident mode, `warm()` prefaults hot CSR arrays sequentially across 4 parallel threads (`>= 64 MiB` chunks) while advising `MADV_RANDOM` on cold sections. In `hybrid` NVMe mode (`warm_hybrid()`), large CSR arrays (`adj`/`etype`/`comp_data`) also receive `MADV_RANDOM` to prevent 128 KiB OS readahead amplification, prefaulting only tiny index/metadata sections (`KeyRadixIndex`, `LabelIndex` header). On Linux 64-bit, `region::evict_file_cache()` invokes `posix_fadvise(POSIX_FADV_DONTNEED)` during `evict_then_warm` reloads.
- **Zero-copy mapped cloning**: `Region<T>::clone` clones mapped regions in `O(1)` via `Arc::clone` on the underlying `Mmap`.
- **Verification modes (`OpenOptions` / `VerifyMode`)**:
  - `VerifyMode::Full` (`open_snapshot_verified(..., true)`): checks magic, version, incompatible flags, alignment, parallel CRC32C / FNV-1a-64 section checksums, and all structural invariants.
  - `VerifyMode::Structural` (default `open_snapshot` / `verify = false`): checks header/directory checksum and structural safety invariants without hashing section payloads.
  - `VerifyMode::HeaderOnly` (`--trusted-open` / `trusted_open = true`): verifies header/directory checksum, section bounds/alignment, schema, `KeyRadixIndex` length, and `LabelIndex` directory in `O(1)` (`< 1 ms`, zero data pages faulted) for pre-verified snapshots.
- **Atomic writes and `refresh_snapshot_edges`**: writers flush and `sync_all()` a sibling `.tmp` file before atomic rename, cleaning up `.tmp` on failure. `refresh_snapshot_edges` replaces selected edge types and their cold `EdgeAttrs` while reusing node IDs, explicit degree overrides, keys, names, hot node columns, and `NodeAttrs`. Existing hot edge columns are preserved for untouched edge types; replacement edges receive missing sentinels (`i64::MIN`, `f64::NAN`) in built-in hot edge columns (their values remain in cold `EdgeAttrs` if provided).

---

## 3. Traversal, Analytics, and Execution Kernels

### Hop-Constrained Shortest Path (`crates/rgraph-core/src/search.rs`)

- **Synchronous-round Bellman-Ford**: runs `1..=max_hops` rounds, reading only the frontier settled in round `r - 1` so hop limits are exact.
- **Lazy 2-level paged dense and sparse-only arenas**: `Searcher::new(n)` allocates `0` dense bytes. Queries settling strictly fewer than `sparse_max_cap / 2` (default `32,768`) distinct nodes stay inside an open-addressing sparse table (`<= 1 MiB` steady-state; `rehash_buf` is released immediately after table growth). When `set_allow_dense_spill(false)` is set, hitting the threshold aborts cleanly with `SearchStats::spilled_blocked = true`. When dense spill is allowed, `Searcher` uses a **2-level paged dense table** (`PAGE_SHIFT = 8`, 256 nodes = `2.25 KiB`/page, lazy `page_dir`, `O(dirty_pages)` reset) bounded by `set_max_dense_bytes(...)` — avoiding contiguous `9 * N`-byte spikes on 250M+ node graphs and freeing pooled pages on `release()`.
- **Superseded-label history**: if a later round improves an already settled node, the prior `(node, round, dist)` entry is logged. Backward path reconstruction checks final labels first and falls back to the `superseded` log when needed, preventing stale-parent reconstruction errors.
- **Reverse A* `Potential`**: bounded reverse Dijkstra from the target(s) using `reversed_direction()` and `reverse_arc_weight()`, storing compact 8-byte `PotSlot` entries (`NodeId` + `f32::next_down` lower bound). Admissible on directed, undirected, and asymmetric graphs.
- **Last-round pull-back**: when scanning incoming arcs on the target set is cheaper than scanning the `(max_hops - 1)` frontier, the last round pulls directly from target neighbors.

### Yen's *k*-Shortest Simple Paths (`crates/rgraph-core/src/yen.rs`)

Implements Yen's algorithm with Lawler's spur-node restriction (`dev_index`), dynamic cost-cap tightening from pool candidates, and reuse of the shared reverse A* potential. Swaps `source` and `target` by degree only when `view.is_reversible() && path_filter.is_symmetric()`.

### Enumeration and Expansion (`enumerate.rs`, `expand.rs`)

- **Minimum-hop enumeration (`shortest_only = true`)**: balanced bidirectional BFS locates the minimum valid hop length `l` (stepping up `l, l + 1, ...` if `PathFilter` rejects all paths at `l`), builds a layered acyclic DAG, computes bottom-up suffix costs, and extracts simple paths in non-decreasing cost order.
- **Hop-range pattern enumeration (`shortest_only = false`)**: computes a reverse BFS table up to `floor(max_hops / 2)`, pre-indexes incoming target arcs (`target_adj`) for `O(1)` final-hop checks, and runs guided simple-path DFS bounded by a relaxation budget and result cap.
- **Induced neighbourhood (`expand::neighbourhood`)**: hop-by-hop BFS capped by `node_limit` with hub holding (`hubs_held`) and Chiba-Nishizeki `(deg(u), u)` orientation for induced edges. When `sorted_csr` is set and `deg(u) > 4 * nodes.len()`, it probes allowed `(etype_code, v)` pairs via `O(log deg)` binary search instead of scanning the hub's row.

### Analytics and Weakly Connected Components (`analytics.rs`, `components.rs`)

- **`reach`**: bounded single-source shortest-path reachability tree (`ReachQuery`).
- **`meet`**: multi-seed common bridge discovery (`MeetQuery`) returning aggregate rankings with per-seed `(seed, cost, hops)` legs (`MeetNode.legs`).
- **`cycles`**: bounded simple cycles returning to `seed` (`CyclesQuery`), rejecting 2-hop single-edge mirror backtracks even on non-reversible views while keeping minimum-cost parallel-edge cycles.
- **`ppr`**: Local Push Personalized PageRank (`PprQuery`) with a filtered outgoing degree cache (`deg_cache`) to avoid probability mass stalling on masked edges or blocked hubs.
- **`components`**: lock-free parallel **Afforest** union-find (`components.rs`) using sampled neighbor hooking, largest-component skipping, remaining-edge linking, and full path compression with cooperative cancellation. `compute_summary` eliminates the `4 * N` size array for `N < 2^31` via a reverse in-place MSB-tagged sweep (`4 * N` total RAM instead of `8 * N`).

### Chronological Paths and Hop Templates (`temporal.rs`)

- **`TemporalBounds`**: enforces monotonic timestamps `t(e_i) <= t(e_{i+1})`, absolute `[min_ts, max_ts]` windows, and inter-hop `[min_gap, max_gap]` gaps inside the search loop. Without a `hop_template` and with `max_gap = None` and `min_gap >= 0`, it runs synchronous-round Pareto-minimal `(cost, last_ts)` Bellman-Ford and chronological Yen's *k*-shortest (keeping costlier labels that arrive earlier and unlock later hops). When `max_gap`, negative gaps, or a `HopTemplate` are active, it builds a forward/backward stage-DAG lower bound and runs best-first A* simple-path extraction.
- **`HopTemplate`**: restricts hop `r` to stage-specific `(allowed_types, target_labels)` bitmasks (`HopStage`), parsed from strings like `"HAS_ACCOUNT:Account,TRANSFERS_TO:Account"` or JSON stage arrays.

### Live CDC `DeltaOverlay` (`delta.rs`)

`DeltaOverlay` stores bounded in-memory edge additions (`DeltaArc` lists indexed by endpoint), canonical `(from, to, edge_type)` base-CSR tombstones, and per-node `AttrValue` patches under `DeltaLimits` (`max_added_edges`, `max_deleted_edges`, `max_patched_nodes`, `max_node_attr_bytes` defaulting to `64 MiB`, plus a monotonic `revision`). Passing `View::with_delta(&delta)` composes mutations across `Searcher`, `Potential`, `yen`, `enumerate`, `expand`, `analytics`, `temporal`, and `components`, reducing to a single `Option::is_some()` branch when no topology mutations are active.

### Tier 2 `ProfileAccelerator` (`accel.rs`)

Opt-in per-profile acceleration (`--accelerate-profiles`, `accelerate_profiles = [...]`) pre-materializes a compact `8 B/arc` (`target: u32`, `weight: f32`) weight-sorted sequential CSR projection alongside an L3-resident `hub_bits` bitset (`N / 8` bytes) for a fixed `(profile, direction, hub_threshold)` view. `ProfileAccelerator::estimate_bytes` predicts exact RAM cost with a zero-allocation counting pass before allocating, and `try_build_with_budget` aborts cleanly if projected memory exceeds `accelerate_max_mb`.

Accelerated `pair` and parallel `cross` queries run hybrid meet-in-the-middle / A* over the projected rows using reusable `AccelScratch`, then reconstruct exact `Path` values (`nodes`, `hops`, `f64` `cost`) against the base `Graph` so outputs match Tier 0 Bellman-Ford. Dynamic overrides (`DeltaOverlay`, `EdgePredicate`, `TemporalBounds`, `HopTemplate`, or non-profile masks) fall back automatically to Tier 0.

### Unified `QueryEngine` Facade (`engine.rs`)

`rgraph_core::engine::QueryEngine` consolidates profile resolution, `View` construction, predicate/temporal/template/delta composition, Tier 2 eligibility (`ResolvedQuery::can_use_accelerator`), `CancelToken` checking, and delta-aware hydration (`HydratedNode`, `HydratedPath`, `HydratedNeighbourhood`, suppressing tombstoned base-edge attributes). Every binary and language binding delegates query execution through this facade.

### Disk-Spilling External Builder (`external_build.rs`)

`ExternalCsrBuilder`, `ChunkedStringDictBuilder`, and `StagedNodeAttrs` build 500M+ node / 5B+ edge snapshots on 32 to 64 GiB build hosts across CSV, TSV, JSONL, and Parquet (`rgraph-cli --features parquet`). Forward and reverse half-arcs spill into node-range-partitioned sorted runs under `--memory-budget-mb`, string dictionaries merge via k-way external sort with per-run ID remapping, and finalized sections stream into `pack::write_streaming_snapshot`.

### Cooperative Cancellation (`CancelToken`)

Every inner loop (`Searcher`, `Potential::build`, `yen`, `enumerate`, `expand`, `analytics`, `components`, `search_nodes`) polls `CancelToken` (wrapping an `&AtomicBool` and/or an `Instant` deadline) so timed-out requests and cancelled batch jobs exit cleanly without leaking arenas.

---

## 4. Service Runtime (`crates/rgraph-service`)

- **Split sparse/dense arena pools (`pool.rs`)**: `rgraphd` separates high-concurrency sparse arenas (`sparse_permits`, `allow_dense_spill = false`) from bounded 2-level paged dense spill arenas (`dense_permits`, `PAGE_SHIFT = 8`, capped by `dense_arena_max_mb`; set `dense_permits = 0` on tight 8 GiB hosts to return `422 dense_disabled`). Every query leases a sparse arena first; if it settles `sparse_max_cap / 2` nodes (default `32,768`), it releases the sparse lease and promotes to a dense lease.
- **Multi-dataset `GraphSlot` isolation (`lib.rs`)**: serves named snapshots under `/v1/graphs/{dataset}/...` with per-dataset generations, `DeltaOverlay`, 4-entry `/components` LRU caches, reload serialization, `max_hot_mb` quotas, aggregate `MemoryPlan` checks, and per-client `allowed_graphs` ACLs.
- **MCP server (`mcp.rs`)**: shared JSON-RPC 2.0 engine (`2025-03-26`, compatible with `2024-11-05`) powering Streamable HTTP (`POST /mcp`) and standalone stdio (`rgraph-mcp`) with bounded `McpLimits` (`max_nodes = 50`, `max_paths = 10`).
- **R2/S3 `manifest.json` sync (`sync.rs`)**: background polling and `POST /admin/sync` puller with pinned DNS SSRF filtering (`SsrfSafeDnsResolver`), SHA-256 verification, bounded gzip decompression, `RGRAPH01` verification, and atomic hot-swap.

See [RGRAPH01 Binary Format](rgraph01-binary-format.md) for the section-by-section on-disk layout and [HTTP Service & MCP](service.md) for `rgraphd`'s deployment, arena pool sizing, and operational details.
