# `rgraph` Roadmap

This document tracks what shipped in `v0.1.x` and what remains before `v1.0`. Every milestone keeps the same core constraint: a memory-mapped CSR kernel with minimal dependencies (`memmap2` only, zero external crates on `wasm32`) capable of interactive analytical queries on 100M+ node graphs on a single host.

## v0.1 (Shipped)

- [x] **Core CSR kernel (`rgraph-core`)**: unified `QueryEngine` facade, hop-constrained Bellman-Ford with reverse A* `Potential`, Yen's *k*-shortest simple paths, bidirectional shortest and pattern enumeration, Chiba-Nishizeki `expand`, `reach`, `meet`, `cycles`, Local Push `ppr`, parallel Afforest `components`, and `EndpointPenalty` lookup tables.
- [x] **Two-tier acceleration**: Tier 0 (`+0 GiB` extra RAM) Bellman-Ford / A* core plus opt-in budget-bounded Tier 2 `ProfileAccelerator` (`8 B/arc` weight-sorted sequential CSR projections + L3 `hub_bits`) for `pair` and parallel `cross`.
- [x] **`RGRAPH01` snapshot format**: unconditional header and section directory checksum, adaptive `u32`/`u64` CSR offsets, sorted `(etype, target)` rows, SSE4.2 / slice-by-8 CRC32C checksums (`12.00 GiB/s`), built-in and named typed hot columns, zero-copy Roaring `LabelIndex`, and string-dictionary cold attributes.
- [x] **Predicates, temporal paths & cycles, templates, and CDC**: `EdgePredicate`, chronological `TemporalBounds` (across `pair`, `yens`, and `cycles` / `cycles_temporal` AML round-trips), `HopTemplate` stage constraints, and bounded in-memory `DeltaOverlay`.
- [x] **In-memory and disk-spilling ingest**: CSV, TSV, JSONL, streaming Apache Parquet (`--features parquet`), PyArrow / Polars, and `--external` range-partitioned external merge-sort builder.
- [x] **HTTP service, MCP, and Web Explorer (`rgraph-service`)**: multi-dataset `rgraphd`, split sparse/dense arena pools, per-client ACLs, OpenAPI 3.1, Prometheus `/metrics`, SSRF-hardened R2/S3 `manifest.json` sync, embedded Web Graph Explorer, and MCP server (`POST /mcp` + `rgraph-mcp` stdio).
- [x] **Language bindings**: 39-symbol C-ABI (`rgraph-ffi`), Go SDK (`bindings/go`), Python package (`rgraph-py`, PyO3 `abi3-py39` + Arrow/NumPy/NetworkX), and WebAssembly (`rgraph-wasm`).
- [x] **Fuzzing and CI**: `libfuzzer-sys` targets in `fuzz/`, deterministic stable-Rust `fuzz_smoke` tests, and multi-OS GitHub Actions CI and release pipelines.

## v0.2 to v1.0 (In Progress)

- [x] **v1.0 compatibility freeze**: SemVer guarantees across `rgraph-core`, `rgraph-ffi` 39-symbol C-ABI, `RGRAPH01`, and `rgraphd` `/v1/` HTTP and MCP contracts ([v1.0 Compatibility](compatibility-v1.md)), enforced by `v1_contract_freeze` and `abi_v1_freeze` integration tests.
- [x] **Packaging pipeline readiness**: `abi3-py39` wheel & sdist builds, Homebrew formula template (`packaging/homebrew/rgraph.rb.tmpl`), multi-arch OCI build dry-run, and CycloneDX/SPDX SBOM release assets wired in `.github/workflows/release.yml`.
- [ ] **Live registry publishing**: publish `rgraph-core` and `rgraph-cli` to crates.io, `rgraph-py` wheels to PyPI, Homebrew tap formula, and signed multi-arch OCI images to GHCR once registry organizations are provisioned.

## Out of Scope

- **Multi-writer OLTP ACID transactions**: pair immutable snapshots with `rgraph refresh`, atomic `POST /admin/reload` or `/admin/sync`, and bounded `DeltaOverlay` patches.
- **Full Cypher, Gremlin, or SPARQL planners**: use a general-purpose property graph database when ad-hoc declarative graph pattern languages are required.
- **Multi-machine distributed sharding**: a single host holds 100M to 500M+ node CSR snapshots in local RAM (~3.2 to 18 GiB) without cross-node network hops.
