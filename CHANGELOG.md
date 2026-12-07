# Changelog

All notable changes to `rgraph` are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-08

### Added
- **Minimal-Dependency Graph Engine (`rgraph-core`)**:
  - Zero-copy memory-mapped CSR kernel depending only on optional `memmap2` (zero external dependencies under `--no-default-features` and `wasm32-unknown-unknown`).
  - Unified `QueryEngine` facade consolidating profile resolution, `View` construction, predicate/temporal/template/delta dispatch, cooperative cancellation (`CancelToken`), and delta-aware hydration across every surface.
  - Synchronous-round `f64` hop-constrained Bellman-Ford with split sparse/dense arenas, direct `PotSlot` reverse A* potentials (`HopRules`-aware), `EndpointPenalty` + L1 `penalty_lut`, Yen's *k*-shortest simple paths, bidirectional shortest & `[min_hops..=max_hops]` pattern enumeration, sorted-CSR Chiba–Nishizeki induced `expand`, `reach`, `meet`, `cycles`, Local Push `ppr`, and parallel lock-free Afforest `components`.
  - Opt-in Tier 2 `ProfileAccelerator` (`rgraph_core::accel`) packing `8 B/arc` weight-sorted sequential CSR projections + L3 `hub_bits` with hybrid meet-in-the-middle/A* `pair` and parallel `cross` execution and 100% exact `Path` parity.
- **Single-File Zero-Copy `RGRAPH01` Binary Format (`rgraph_core::pack`, `rgraph_core::label_index`, `rgraph_core::hot_cols`)**:
  - Unconditional header + section directory integrity checksum (preventing metadata tampering on offsets, counts, flags, and provenance).
  - Adaptive `u32`/`u64` CSR arc offsets, `(etype, target)`-sorted CSR rows, hardware SSE4.2 / slice-by-8 CRC32C checksums (`12.00 GiB/s`, plus optional `FNV-1a-64`), built-in and extensible named typed hot columns (`i64`/`u32`/`f32`/`f64`, node- or arc-aligned), zero-copy compressed Roaring/bitpacked `LabelIndex`, and deduplicated string-dictionary cold attributes.
- **Hot-Column Predicates, Temporal Paths, Hop Templates & Hybrid CDC**:
  - `EdgePredicate` (timestamps, amounts, node codes/scores, and extensible `NamedHotPredicate`), exact Pareto-minimal chronological `TemporalBounds`, `HopTemplate` stage-DAG A*, and bounded in-memory `DeltaOverlay` (edge additions, base-CSR tombstones, node attribute patches).
- **In-Memory & Disk-Spilling Ingestion (`rgraph-cli`, `rgraph_core::external_build`)**:
  - CLI (`rgraph`) supporting synthetic generation, CSV/TSV/JSONL/Parquet (`--features parquet`) ingestion, incremental `refresh`, `inspect --verify`, `find`, `node`, `path`, `yens`, `shortest`, `pattern`, `expand`, `reach`, `meet`, `cycles`, `ppr`, `components`, `cross`, and DOT/Mermaid/JSON export.
  - External merge-sort CSR builder (`--external`, `--spill-dir`, `--memory-budget-mb`, `--partitions`) and chunked string-dictionary builder for building 500M+ node / 5B+ edge snapshots under bounded RAM.
- **Multi-Dataset HTTP Service, Native MCP Server & Web Explorer (`rgraph-service`)**:
  - `rgraphd` HTTP/1.1 daemon with split sparse/dense arena pools, multi-dataset `/v1/graphs/{dataset}/...`, per-client ACLs, async persisted `/jobs/cross`, `/admin/delta`, `/admin/reload`, SSRF-hardened R2/S3 `manifest.json` sync (`/admin/sync`), OpenAPI 3.1, Prometheus `/metrics`, and embedded zero-CDN Web Graph Explorer (`GET /`).
  - Native GraphRAG MCP server (`POST /mcp` and standalone `rgraph-mcp` stdio binary, JSON-RPC 2.0 `2025-03-26`).
- **Multi-Language Bindings (`rgraph-ffi`, `bindings/go`, `rgraph-py`, `rgraph-wasm`)**:
  - `rgraph-ffi`: 32 flat C-ABI v1 symbols (`include/rgraph.h`).
  - `bindings/go` (`github.com/unbatch/rgraph/bindings/go`): Windows `CGO_ENABLED=0` + Unix `dlopen`, goroutine-safe arena pooling, `context.Context` cancellation, and full `QueryEngine` + `DeltaOverlay` parity.
  - `crates/rgraph-py`: PyO3 (`abi3-py39`) Python bindings with GIL release, `from_arrow`, `to_numpy`, `to_networkx`, `to_mermaid`, `EdgePredicate`, `TemporalBounds`, `HopTemplate`, and `DeltaOverlay`.
  - `crates/rgraph-wasm`: zero-server WebAssembly browser engine with full `QueryEngine` and `DeltaOverlay` support.
- **Automated CI & Releases**:
  - GitHub Actions CI & Releases (`.github/workflows/ci.yml`, `.github/workflows/release.yml`), GitLab CI/Releases (`.gitlab-ci.yml`), `Dockerfile`, and `cargo-deny` supply-chain checks on Rust `1.100+`.
