# `rgraph` Architecture

## 1. CSR Graph Representation

Every undirected or directed edge `(u, v)` with edge type `t ∈ 0..64` is stored as two CSR arcs:

- **Forward arc** in `u`'s adjacency slice: `adj[a] = v`, `etype[a] = t | 0x80` (`FORWARD` bit set).
- **Reverse arc** in `v`'s adjacency slice: `adj[b] = u`, `etype[b] = t` (`FORWARD` bit clear).
- **Sorted CSR rows (`COMPAT_FLAG_SORTED_CSR = 1 << 16`)**: `build_csr` / `build_csr_with_hot_cols` sorts each node's slice `(etype, adj, optional arc_weight, optional arc_timestamp, optional arc_amount)` by `(etype, adj)`, enabling `O(log deg)` edge-type slicing (`Graph::arcs_of_code`), exact arc lookup (`Graph::find_arc_exact`), and binary-search induced-edge probing in `expand::neighbourhood` while remaining backward-compatible with legacy unsorted snapshots.

This unified dual-arc layout enables:
- `Direction::Undirected` traversal (both bits accepted),
- `Direction::Outgoing` traversal (only `FORWARD` bit set),
- `Direction::Incoming` traversal (only `FORWARD` bit clear),
- `Direction::Schema` traversal (respects each edge type's `directed` flag: directed types follow `FORWARD` arcs, undirected types traverse both ways; `Direction::SchemaReverse` provides its exact transpose for reverse A* and bidirectional BFS),
- Reverse A* potentials and verified backward path reconstruction in `O(deg(v))` without storing a separate transposed CSR.

### Capacity & Sizing

- `NodeId = u32` — up to 4.29 billion nodes.
- `CsrOff` — adaptive CSR arc offsets: `Region<u32>` (`4 B/node`) when total arcs `2M <= u32::MAX` (~4.29B arcs), transparently widening to `Region<u64>` (`8 B/node`) for larger graphs.
- Implicit CSR degrees — `deg` is omitted (`0 B/node`) whenever node degrees equal `off[u+1] - off[u]`, and stored as `Region<u32>` (`4 B/node`) only when explicit degree overrides exist.
- `EdgeTypeId = u8` — up to **64 edge types** indexed via a `u64` bitmask.
- `LabelId = u8` — up to **255 named node labels** (`0` reserved for `Unknown`), filterable in hot loops via a zero-memory `[u64; 4]` bitmask (`View::with_allowed_labels`).
- Optional `arc_weights: Region<f32>` stores explicit per-edge weights (`NaN` falls back to the schema's base weight).
- Optional CSR-aligned and node-aligned **hot columns** (`arc_timestamps: Region<i64>`, `arc_amounts: Region<f64>`, `node_hot_codes: Region<u32>`, `node_hot_scores: Region<f32>`) are kept strictly aligned with `sort_csr_rows` and enable zero-cold-lookup numeric/categorical predicate pushdown via `EdgePredicate` (`HopFilter`) in [`crates/rgraph-core/src/hot_cols.rs`](../crates/rgraph-core/src/hot_cols.rs).

### Weight Model

For an arc `a` from `u` to `v` of edge type `t` and direction `is_fwd`:

```text
weight(u -> v) = base + max(penalty(u), penalty(v)) + (t + 1) * tie_break_eps
```

where:
- `base > 0.0` is the explicit per-arc weight if present, otherwise `schema.base_weight(t, is_fwd)` (supporting asymmetric `reverse_weight`).
- `penalty(x) = alpha * ln(1 + degree(x))` for node labels marked `penalized = true`, and `0.0` otherwise. When `Schema` uses uniform `EndpointPenalty::Max` / `EndpointPenalty::Sum` or `EndpointPenalty::None`, the kernel can precompute an L1-resident `penalty_lut` for zero-branch endpoint penalty evaluation.
- `tie_break_eps` (default `1e-6`) deterministically orders equal-cost paths by edge type.

All weights are strictly positive (`> 0.0`), so minimum-cost walks are guaranteed to be simple (loopless) and costs strictly increase along every path.

---

## 2. Single-File Binary Snapshot Format (`RGRAPH01`)

`RGRAPH01` packs the entire queryable snapshot into one immutable file mapped via `mmap` (or loaded from an `Arc<[u8]>` buffer on `wasm32` / FFI):

```text
[0..8]      magic = b"RGRAPH01"
[8..12]     format_version = 1 (u32 LE)
[12..16]    flags (u32 LE):
              low  16 bits = INCOMPAT_FLAGS_MASK (non-zero rejected by older readers)
              high 16 bits = COMPAT_FLAGS_MASK   (bit 16 = SORTED_CSR, bit 17 = CHECKSUM_CRC32C)
[16..20]    node_count (u32 LE)
[20..28]    edge_count (u64 LE)
[28..36]    created_at (i64 LE, Unix seconds)
[36..40]    section_count (u32 LE)
[40..44]    dataset_len (u32 LE)
[44..44+d]  dataset UTF-8 string
[pad to 8]
[directory] section_count * 40-byte entries:
              kind: u32, elem_size: u32, offset: u64, elem_len: u64, checksum: u64 (CRC32C or FNV-1a-64), section_flags: u64
[hdr_cksum] 8-byte u64 LE CRC32C / FNV-1a-64 integrity checksum over [0..directory_end], unconditionally verified on every open
[sections]  each section payload starts at a 64-byte aligned offset
```

- **Header + section directory integrity (`RGRAPH01`)**: every `RGRAPH01` open unconditionally verifies the trailing 8-byte header + directory checksum, preventing metadata tampering (modified offsets, element counts, flags, section kinds, or provenance).
- **Forward-compatible section flags & optional sections**: `SECTION_OPTIONAL = 1 << 0` in directory `section_flags` allows newer writers to append optional sections — `MetadataJson = 28`, built-in hot columns `CsrArcTimestamps = 29` (`i64`, `i64::MIN`), `CsrArcAmounts = 30` (`f64`, `f64::NAN`), `NodeHotCodes = 31` (`u32`, `0`), `NodeHotScores = 32` (`f32`, `f32::NAN`), extensible named typed hot columns `HotColManifest = 33` + `HotColData = 34` (`HotColScope::{Node, Arc}`, `HotColType::{I64, U32, F32, F64}`), and compressed zero-copy Roaring/bitpacked `LabelIndex = 35` (16-bit Array/Bitset/Run containers accelerating label-filtered `top_degree_nodes` and `search_nodes` with `owned_bytes() == 0`). Duplicate `SectionKind` entries and unknown required sections are rejected.
- **Hardware-accelerated CRC32C checksums (`crates/rgraph-core/src/hash.rs`)**: writers default to Castagnoli CRC32C (`COMPAT_FLAG_CHECKSUM_CRC32C = 1 << 17`) with runtime SSE4.2 (`_mm_crc32_u64` / `_mm_crc32_u8`) dispatch on `x86_64` (~12.00 GiB/s) and a zero-dependency slice-by-8 fallback elsewhere (`arm64`, `wasm32`), with optional `FNV-1a-64` checksum support.
- **Hot sections** (adaptive `u32`/`u64` `CsrOff`, adjacency, edge types, optional weights, optional hot edge/node columns, optional explicit degrees, labels, penalties) are prefaulted sequentially on startup (`Snapshot::warm()`).
- **Cold sections** (UTF-8 key blob + sorted `(fnv1a_64(key), node_id)` index, display names, deduplicated string-dictionary `NodeAttrs` and orientation-aware `EdgeAttrs`, optional `MetadataJson`) are advised `MADV_RANDOM` on Unix and faulted only when resolving/hydrating results.
- **Zero-copy mapped cloning (`Region<T>::clone`)**: `Owner::Map` clones in `O(1)` via `Arc::clone` on the underlying `Mmap`, letting `refresh_snapshot_edges` reuse untouched cold sections (keys, names, node attributes, explicit degrees) without copying.
- **Verification**: `open_snapshot_verified(..., true)` and `rgraph inspect --verify` share `load_snapshot_from_backing(..., true)`, verifying magic/version, incompatible flags, 64-byte alignment, checked section byte lengths, parallel CRC32C / FNV-1a-64 checksums (spawning threads for sections `>= 1 MiB`), and full structural integrity (CSR monotonicity, sorted-CSR row ordering when flagged, endpoint bounds, key/name offsets, `NodeAttrs`/`EdgeAttrs` key sortedness, value tags, string-dictionary indices, and `MetadataJson` UTF-8).
- **Atomic writes & incremental refresh**: snapshots are written atomically (`write` to sibling `.tmp` + `fsync` + `rename`); `refresh_snapshot_edges` rebuilds edges, hot edge columns, and edge attributes while preserving existing node IDs, explicit degree overrides, keys, names, hot node columns, and node attributes.

---

## 3. Search, Enumeration, Analytics & Components

### Hop-Constrained Shortest Path (`crates/rgraph-core/src/search.rs`)
- **Synchronous-round Bellman-Ford**: runs `1..=max_hops` rounds, reading only the frontier published by the previous round so hop limits are exact.
- **Lazy dense & sparse-only arenas**: `Searcher::new(n)` allocates **0 bytes** for dense arrays (`dist: f64`, `level: u8`). Small queries (`<= 32,768` settled nodes) stay entirely inside a 16-byte/slot L1/L2-resident open-addressing hash table. Setting `set_allow_dense_spill(false)` aborts cleanly with `SearchStats::spilled_blocked = true` before allocating `9 * N` bytes, powering `rgraphd`'s split sparse/dense arena pools. Only when a dense-enabled arena spills past `32,768` settled nodes does `ensure_dense()` allocate the `9 * N`-byte backing arrays, which then reset in `O(|ball|)` per query.
- **Overwritten-label history (`superseded`)**: when a later round improves an already settled node, its previous `(node, round, dist)` is logged. Backward path reconstruction first verifies against final labels and falls back to `superseded` history if needed — making stale-parent bugs impossible.
- **Reverse A* `Potential`**: bounded reverse Dijkstra from target(s) using `reversed_direction()` and `reverse_arc_weight()`. Admissible on directed, undirected, and asymmetric graphs.
- **Last-round pull-back**: when scanning target arcs is cheaper than scanning the `(max_hops - 1)` frontier, pulls labels directly into target(s).

### Yen's *k*-Shortest Simple Paths (`crates/rgraph-core/src/yen.rs`)
- Lawler's restriction (`dev_index`), dynamic cost-cap tightening from valid pool candidates, and shared reverse A* potential reuse.
- Swaps `source` and `target` by degree **only** when `view.is_reversible() && path_filter.is_symmetric()`.

### Hop-Bounded Enumeration (`crates/rgraph-core/src/enumerate.rs`)
- **`shortest_only = true` (`allShortestPaths`)**: balanced bidirectional BFS finds the minimum hop length `l` with valid paths (stepping up `l, l+1, ...` if `PathFilter` rejects all paths at `l`), builds an acyclic layered state DAG, computes bottom-up suffix costs, and extracts simple paths via best-first search in non-decreasing cost order.
- **`shortest_only = false` (`pattern`)**: reverse BFS distance table up to `floor(max_hops / 2)` + guided simple-path DFS bounded by relaxation budget and recorded-path cap.

### Induced Neighbourhood Expansion (`crates/rgraph-core/src/expand.rs`)
- Deterministic hop-by-hop BFS capped by `node_limit` with hub holding (`hubs_held`) and Chiba–Nishizeki `(deg(u), u)` orientation for induced edge collection; when `sorted_csr` is enabled and `deg(u) > 4 * nodes.len()`, probes only allowed `(etype_code, v)` pairs via `O(log deg)` binary search instead of scanning hub rows.

### Fraud / AML / Security Analytics (`crates/rgraph-core/src/analytics.rs`)
- **`reach`**: bounded single-source shortest-path reachability tree (`ReachQuery`).
- **`meet`**: multi-seed common bridge discovery returning aggregate bridge rankings (`MeetNode`) with per-seed cost/hop summary legs (`MeetNode.legs: Vec<(NodeId, f64, u8)>`, `MeetQuery`).
- **`cycles`**: bounded simple cycles returning to `seed`, rejecting 2-hop single-edge mirror backtracks even on non-reversible views and retaining minimum-cost parallel-edge cycles (`CyclesQuery`).
- **`ppr`**: Local Push Personalized PageRank with cached filtered outgoing degrees (`deg_cache`) to prevent mass stalling on high-in-degree sinks, blocked hubs, or masked edge types (`PprQuery`).

### Parallel Weakly Connected Components (`crates/rgraph-core/src/components.rs`)
- Lock-free parallel **Afforest** union-find (sampled neighbour hooking -> largest-component skip -> remaining edge linking -> full path compression) across `N` nodes with `CancelToken` cooperative cancellation.

### Entity Search (`crates/rgraph-core/src/snapshot.rs`)
- `Snapshot::search_nodes` and `Snapshot::search_nodes_by_degree`: bounded `O(limit)` heap scans with a zero-allocation ASCII case-insensitive fast path and Unicode `to_lowercase()` fallback, supporting exact/prefix/substring relevance ranking or global degree ranking with cooperative cancellation.

### Chronological & Hop-Typed Path Queries (`crates/rgraph-core/src/temporal.rs`)
- **Chronological traversal (`TemporalBounds`)**: enforces monotonic edge timestamps `t(e_i) <= t(e_{i+1})`, absolute `[min_ts, max_ts]` windows, and inter-hop `[min_gap, max_gap]` transfer gaps directly inside the search kernel. When `hop_template` is absent, `max_gap` is unbounded, and `min_gap >= 0`, runs exact synchronous-round Pareto-minimal `(cost, last_ts)` Bellman-Ford and chronological Yen's *k*-shortest (retaining earlier-arriving costlier labels that unlock later hops). For `max_gap` windows, negative gaps, or hop templates, runs an admissible forward/backward stage-DAG lower-bound DP + best-first A* simple-path extractor.
- **Hop-typed path templates (`HopTemplate`)**: constrains hop `r` to stage-specific `(allowed_types, target_labels)` bitmasks (`HopStage`), parsed from CLI strings (`"HAS_ACCOUNT:Account,TRANSFERS_TO:Account"`) or JSON stage arrays.

### Hybrid CDC `DeltaOverlay` (`crates/rgraph-core/src/delta.rs`)
- Bounded in-memory overlay (`max_added_edges`, `max_deleted_edges`, `max_patched_nodes`, monotonic `revision`) storing endpoint-indexed forward/reverse `DeltaArc` lists, canonical `(from, to, edge_type)` base-CSR tombstones, and per-node `AttrValue` patches.
- Composited transparently via `View::with_delta(&delta)` across `Searcher`, `Potential`, `yen`, `enumerate`, `expand`, `analytics` (`reach`/`meet`/`cycles`/`ppr`), `temporal`, and `components`, compiling down to a single `Option::is_some()` branch (zero overhead when no topology changes are present).

### Tier 2 `ProfileAccelerator` (`crates/rgraph-core/src/accel.rs`)
- Opt-in per-profile accelerator (`--accelerate-profiles` / `accelerate_profiles = [...]`) that pre-materializes a compact `8 B/arc` (`target: u32` + `weight: f32`) weight-sorted sequential CSR projection alongside an L3-resident `hub_bits` bitset for a fixed `(profile, direction, hub_threshold)` view.
- Executes hybrid meet-in-the-middle / A* `pair` and parallel `cross` queries directly over the projected rows using reusable `AccelScratch`, verifying `matches_profile` and reconstructing exact `Path` instances (with `f64` costs and `arc_index` metadata) against the base `Graph` so results match Tier 0 Bellman-Ford bit-for-bit. Automatically bypassed whenever dynamic overrides (`DeltaOverlay`, `EdgePredicate`, `TemporalBounds`, `HopTemplate`, or non-profile masks) are active.

### Unified `QueryEngine` Facade (`crates/rgraph-core/src/engine.rs`)
- Single shared execution facade consolidating profile resolution, `View` construction, `EdgePredicate` / `TemporalBounds` / `HopTemplate` / `DeltaOverlay` composition, Tier 2 `ProfileAccelerator` eligibility (`ResolvedQuery::can_use_accelerator`), cooperative cancellation, and delta-aware hydration (`HydratedNode`, `HydratedPath`, `HydratedNeighbourhood`, suppressing tombstoned base-edge attributes). Used uniformly across `rgraph-cli`, `rgraph-service` (HTTP + MCP), `rgraph-ffi`, `bindings/go`, `rgraph-py`, and `rgraph-wasm`.

### Disk-Spilling External Merge-Sort CSR Builder (`crates/rgraph-core/src/external_build.rs`)
- Zero-dependency external builder (`ExternalCsrBuilder`, `ChunkedStringDictBuilder`, `StagedNodeAttrs`, `external_import_csv`, `external_import_jsonl`, and `rgraph-cli` Parquet external import) for constructing 500M+ node / 5B+ edge snapshots on 32–64 GiB build machines.
- Routes forward/reverse half-arcs into node-range-partitioned sorted spill runs on disk under `--memory-budget-mb`, builds globally deduplicated attribute string dictionaries via bounded chunk sorting + k-way external merge + per-run ID remapping, and streams finalized sections directly into `pack::write_streaming_snapshot` without holding full intermediate edge arrays in RAM.

### Cooperative Cancellation (`CancelToken`)
- Every hot loop (`Searcher`, `Potential::build`, `yen`, `enumerate`, `expand`, `analytics`, `components`, `search_nodes`) checks `CancelToken` (wrapping an `&AtomicBool` and/or `Instant` deadline) periodically so timed-out requests and cancelled batch jobs exit immediately without leaking arenas.

---

## 4. Multi-Snapshot Service Platform, MCP & R2 Sync (`crates/rgraph-service`)

- **Split Sparse / Dense Arena Pools (`crates/rgraph-service/src/pool.rs`)**: `rgraphd` separates high-concurrency L2-resident sparse arenas (`sparse_permits`, `allow_dense_spill = false`) from bounded dense spill arenas (`dense_permits`, `9 * N` bytes). Queries run on a sparse lease first; only if a search exceeds 32,768 settled nodes does it release the sparse lease and promote to a dense lease (eliminating deadlocks and cutting peak RAM by 4–8×).
- **Multi-Snapshot `GraphSlot` Platform (`crates/rgraph-service/src/lib.rs`)**: serves multiple named `RGRAPH01` datasets concurrently under `/v1/graphs/{dataset}/...` with isolated per-dataset snapshot generations, `DeltaOverlay`, `/components` LRU caches, reload guards, per-dataset `max_hot_mb` quotas, aggregate `MemoryPlan` enforcement, and per-client `allowed_graphs` ACLs.
- **Native GraphRAG MCP Server (`crates/rgraph-service/src/mcp.rs`)**: shared JSON-RPC 2.0 protocol engine (`2025-03-26`) powering both Streamable HTTP (`POST /mcp` in `rgraphd`) and standalone stdio (`rgraph-mcp`), enforcing bounded `McpLimits` (`max_nodes = 50`, `max_paths = 10`), Bearer auth, and dataset ACLs.
- **R2 / S3 `manifest.json` Sync Puller (`crates/rgraph-service/src/sync.rs`)**: background polling watcher and `/admin/sync` handler that fetches `manifest.json`, validates URLs and SHA-256 digests, streams `.rgraph` / `.rgraph.gz` artifacts into temporary files off Tokio worker threads, verifies `RGRAPH01` checksums and memory plans, persists `<dataset>-<sha256_12>.rgraph`, hot-swaps atomically, and cleans up superseded snapshots.
