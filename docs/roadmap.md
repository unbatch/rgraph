# `rgraph` Architectural Roadmap

This document outlines the architecture delivered in `v0.1.0` and the path toward `v1.0`. Every milestone preserves the core invariant: **a minimal-dependency, zero-copy memory-mapped CSR kernel capable of sub-millisecond analytical queries on 100M+ node graphs on a single host**.

---

## v0.1 — Initial Open-Source Release *(Shipped)*

- [x] **Minimal-Dependency Core Engine (`rgraph-core`)**: depends only on optional `memmap2` (zero external dependencies under `--no-default-features` / `wasm32`), with unified `QueryEngine` facade, hop-constrained Bellman-Ford + reverse A* `Potential`, Yen's *k*-shortest simple paths, bidirectional shortest/pattern enumeration, Chiba–Nishizeki induced `expand`, `reach`, `meet`, `cycles`, Local Push `ppr`, parallel lock-free Afforest `components`, and `EndpointPenalty` + L1 `penalty_lut`.
- [x] **Two-Tier Progressive Acceleration**: Tier 0 (`+0 GiB RAM`) turbo core + opt-in Tier 2 `ProfileAccelerator` (`8 B/arc` weight-sorted sequential projections + L3 `hub_bits`) delivering accelerated `pair` and parallel `cross` execution with 100% exact `Path` parity.
- [x] **Single-File Zero-Copy `RGRAPH01` Format**: unconditional header + section directory integrity checksum, adaptive `u32`/`u64` CSR offsets, `(etype, target)`-sorted CSR rows, SSE4.2 / slice-by-8 CRC32C checksums (`12.00 GiB/s`), built-in & extensible named typed hot columns (`i64`/`u32`/`f32`/`f64`), zero-copy compressed Roaring/bitpacked `LabelIndex`, and string-dictionary cold attributes.
- [x] **Hot Predicates, Temporal Paths, Hop Templates & Hybrid CDC**: `EdgePredicate`, chronological `TemporalBounds` (Pareto-minimal `(cost, last_ts)`), `HopTemplate` stage-DAG A*, and bounded in-memory `DeltaOverlay` (edge additions, base tombstones, node attribute patches).
- [x] **In-Memory & Disk-Spilling Ingestion**: CSV, TSV, JSONL, streaming Apache Parquet (`--features parquet`), Arrow, and `--external` range-partitioned external merge-sort CSR + chunked string-dictionary builder for 500M+ node / 5B+ edge graphs.
- [x] **Multi-Dataset Service, Native MCP & Web Explorer (`rgraph-service`)**: `rgraphd` HTTP/1.1 daemon with split sparse/dense arena pools, `/v1/graphs/{dataset}/...`, per-client ACLs, OpenAPI 3.1, Prometheus metrics, R2/S3 `manifest.json` sync puller, embedded zero-CDN Web Graph Explorer, and native MCP server (`POST /mcp` + `rgraph-mcp` stdio).
- [x] **Full Cross-Language Bindings**: `rgraph-ffi` (32 flat C-ABI symbols), `bindings/go` (`CGO_ENABLED=0` on Windows + Unix `dlopen`), `crates/rgraph-py` (PyO3 `abi3-py39` + Arrow/NumPy/NetworkX/Mermaid), and `crates/rgraph-wasm` (zero-server browser engine).
- [x] **Fuzzing & Automated CI/Releases**: `fuzz/` (`libfuzzer-sys`) targets, deterministic CI `fuzz_smoke` tests, and automated GitHub Actions & GitLab CI build/release pipelines.

---

## v0.2 – v1.0 — Ecosystem Packaging & Long-Term Stability

- [ ] **Prebuilt Multi-OS Packages**: publish `rgraph-core` / `rgraph-cli` to crates.io, prebuilt `rgraph-py` wheels on PyPI (`manylinux` / macOS / Windows), Homebrew formula, and signed multi-arch OCI images.
- [ ] **v1.0 Stability Freeze**: SemVer stability guarantees across `rgraph-core`, `rgraph-ffi` C-ABI, `RGRAPH01`, and `rgraphd` `/v1/` HTTP & MCP contracts.

---

## Explicit Non-Goals

To keep `rgraph` fast, predictable, and easy to operate, the following remain intentionally **out of scope**:

- **General OLTP ACID graph mutations** (`INSERT`/`UPDATE`/`DELETE` with distributed locking) — use immutable snapshots, incremental `rgraph refresh`, atomic reload/sync, and bounded in-memory CDC `DeltaOverlay`.
- **Full Cypher / Gremlin / SPARQL query planners** — use general-purpose graph databases when arbitrary ad-hoc pattern matching is required.
- **Distributed multi-machine graph sharding** — modern single-host RAM comfortably holds 100M–500M+ node CSR snapshots (~3.5–18 GiB) with zero network-hop latency.
