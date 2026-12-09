# Why `rgraph` (and When Not to Use It)

`rgraph` is built for one specific class of workloads: **read-heavy analytical pathfinding, link discovery, and local graph queries on large heterogeneous graphs (10M to 500M+ nodes) running on a single host**.

This page explains what separates `rgraph` architecturally from general-purpose graph databases and libraries, where it fits well, and where you should pick a different tool.

---

## Why Existing Graph Engines Struggle on Analytical Pathfinding

When teams run fraud/AML investigations, corporate ownership tracing, procurement link analysis, or GraphRAG retrieval over 10M to 150M+ node graphs with supernode hubs, general-purpose graph engines hit three structural bottlenecks:

1. **Memory amplification**: mutable OLTP property graphs store object headers, lock metadata, write-ahead structures, and pointer-based adjacency lists or B-trees, commonly using 50 to 150+ bytes per edge. `rgraph` compiles topology into flat, contiguous dual-arc CSR arrays (`csr.adj: u32`, `csr.etype: u8`) with adaptive `u32` offsets, requiring **`9 * N + 10 * M` bytes** of hot RAM (~10 bytes per edge). Cold keys, display names, and string-dictionary attributes stay demand-paged on disk (`MADV_RANDOM`).
2. **Post-hoc hop filtering**: running unbounded Dijkstra and discarding paths longer than `max_hops` either misses a valid shorter path that costs slightly more, or explodes through high-degree hubs. `rgraph` executes synchronous-round `f64` Bellman-Ford bounded natively by `max_hops`, paired with admissible reverse A* potentials, degree-based hub caps, logarithmic `EndpointPenalty`, and per-edge-type `mass_limits`.
3. **Startup time and heap/GC churn**: loading a 150M-node graph into a managed database or rebuilding an in-memory Rust `petgraph` takes minutes and tens of gigabytes of heap allocations. `rgraph` maps a single verified `RGRAPH01` file via `mmap` in `< 1 ms` (`0.164 ms` on the 21.6 GiB Common Crawl 2026 hostgraph) and runs queries using reusable sparse/dense search arenas.

---

## Comparison Against Other Graph Engines

![Hot RAM Footprint vs. Graph Size (10M to 500M Nodes)](assets/chart-memory-scaling.png)

| System | Storage & Memory Model | RAM (100M nodes / 250M edges) | Cold Open | Write Model | Query Model |
|---|---|---:|---|---|---|
| **`rgraph`** | Single-file `mmap` CSR + cold `MADV_RANDOM` attrs | **~3.2 GiB** (`9N + 10M`) | **< 1 ms** (`mmap`) | Immutable snapshots + `refresh` + bounded in-memory `DeltaOverlay` | Native Rust kernels: hop-bounded weighted paths, Yen's *k*-shortest, temporal, `meet`/`cycles`/`ppr`/WCC |
| **Neo4j / Memgraph** | Mutable OLTP property graph store + caches | ~40 to 100+ GiB | Minutes (load/recover) | Concurrent multi-writer ACID transactions | Full Cypher planner, ad-hoc pattern matching |
| **Kuzu** | Embedded columnar property graph DB | Disk + buffer pool | Fast file open | Embedded transactional tables | Cypher, analytical joins and aggregations |
| **`petgraph`** | In-memory Rust `Vec` / adjacency structs | ~18 to 30 GiB | Rebuild per process | Mutable in-memory Rust structs | Library primitives (Dijkstra, BFS, A*); custom Yen/hub/temporal logic |
| **PostgreSQL / DuckDB (Recursive CTEs)** | Relational tables + hash/merge joins | Table/index size + join spill | Fast DB open | Full SQL ACID / OLAP append | Declarative SQL; 5 to 7 hop cycles and weighted *k*-shortest are slow on hubs |

### Concrete Architectural Differences

- **vs. Neo4j / Memgraph**: OLTP graph servers optimize for concurrent point mutations and open-ended Cypher queries. That flexibility requires mutable record layouts, page caches, transaction logs, and query planners. `rgraph` drops multi-writer ACID transactions and general Cypher planning to get an order-of-magnitude smaller RAM footprint, zero GC pauses, and deterministic sub-10 ms to sub-100 ms weighted path queries on billion-arc graphs.
- **vs. Kuzu**: Kuzu is an embedded analytical property graph database focused on Cypher execution over disk-backed columnar tables. `rgraph` does not run Cypher; it focuses on low-latency imperative graph traversal primitives (weighted shortest path, Yen's *k*-shortest, chronological `TemporalBounds`, `HopTemplate`, Local Push PPR, multi-seed `meet` bridges) with a single optional core dependency (`memmap2`, zero dependencies on `wasm32`).
- **vs. `petgraph`**: `petgraph` is a general-purpose Rust graph data-structure crate whose graphs live on the Rust heap and must be parsed/built in memory at startup. `rgraph` adds a verified on-disk `RGRAPH01` mmap format, disk-spilling external construction (`--external`), sparse/dense search arenas, reverse A* pruning, Yen's algorithm, temporal pathfinding, CDC overlays, an HTTP/MCP daemon, and C/Go/Python/WASM bindings.
- **vs. SQL Recursive CTEs**: Relational engines handle 1 to 3 hop lookups well when indexed, but 4 to 7 hop weighted shortest paths, simple-path cycle avoidance, and Yen's *k*-shortest paths generate large intermediate join tables on power-law hubs. `rgraph` evaluates hub thresholds, edge-type bitmasks, hot numeric predicates, and monotonicity directly inside tight CSR loops.

---

## Where `rgraph` Fits Well

- **AML, fraud, and sanctions investigations**: chronological money-flow queries (`TemporalBounds` with `monotonic` and `max_gap`), stage-typed routes (`HopTemplate`), hot `timestamp`/`amount` pushdown, round-trip `cycles`, and multi-seed `meet` bridge discovery.
- **Corporate ownership, procurement, and entity resolution**: suppressing virtual offices and registered agents via `mass_limits` and logarithmic `EndpointPenalty`, ranking top alternative links with Yen's *k*-shortest simple paths.
- **GraphRAG for LLM agents**: bounded sub-millisecond to millisecond graph lookups over `POST /mcp` or `rgraph-mcp` stdio with hard `max_nodes` and `max_paths` output budgets.
- **High-throughput batch screening**: running thousands of `left x right` path checks concurrently (`rgraph cross` or async `/jobs/cross`).
- **Zero-server client-side exploration**: loading verified `.rgraph.gz` snapshots from Cloudflare R2 straight into the browser via `rgraph-wasm`.

---

## When Not to Use `rgraph` (What It Is Not)

Pick another tool if your primary requirement falls into any of these categories:

- **Concurrent multi-writer OLTP database**: `rgraph` does not support transactional `INSERT`/`UPDATE`/`DELETE` with concurrent writers, row/edge locks, or durable per-write WALs. If your application writes continuously to the graph as its primary system of record, use Neo4j, Memgraph, or PostgreSQL.
- **Ad-hoc Cypher, Gremlin, or SPARQL query engine**: `rgraph` exposes fixed high-performance query primitives (`pair`, `yens`, `shortest`, `pattern`, `expand`, `reach`, `meet`, `cycles`, `ppr`, `components`), not a general declarative graph query language or arbitrary subgraph isomorphism planner. If analysts write custom multi-pattern queries with arbitrary groupings and joins, use Kuzu, Neo4j, or DuckDB.
- **Distributed multi-machine graph store**: `rgraph` is single-host by design. While 100M to 500M+ node CSR snapshots fit cleanly on one modern server (for example 16.72 GiB hot CSR for 145.6M nodes / 3.33B arcs), graphs whose hot topology exceeds a single machine's RAM require a partitioned distributed engine.
- **Full-graph ML or bulk iterative analytics framework**: `rgraph` includes Local Push PPR and parallel Afforest WCC, but it is not a Pregel/GraphX engine for global PageRank, Louvain/Leiden clustering, or distributed GNN training over dense feature tensors.
- **Full-text or vector search engine**: `rgraph find` runs bounded substring and prefix matching on node keys and display names. For fuzzy text matching, BM25 ranking, or vector similarity search, resolve candidate entity IDs in a dedicated search/vector index first, then hand those IDs to `rgraph`.

---

## Typical Production Pattern

Most production deployments treat `rgraph` as a **compiled read-side serving index** paired with an existing system of record:

1. Keep authoritative entities and events in PostgreSQL, Snowflake, BigQuery, or Parquet/Iceberg.
2. Build `RGRAPH01` snapshots periodically (`rgraph import`, or `--external` for 500M+ node graphs) and publish versioned bundles + `manifest.json` to Cloudflare R2 or Amazon S3.
3. Run `rgraphd` with `--manifest-url` auto-sync (atomic hot-swap on new builds) and stream intra-day CDC events into `POST /admin/delta` (`DeltaOverlay`) between snapshot rebuilds.
