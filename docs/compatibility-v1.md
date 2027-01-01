# v1.0 Compatibility & SemVer Freeze Policy

**Status:** Frozen as of **`v1.0.0`** (2026-12-30).

This document defines the stability and Semantic Versioning (SemVer 2.0.0) freeze contract for `rgraph` `v1.x` across the binary snapshot format (`RGRAPH01`), Rust core crate (`rgraph-core`), C-ABI shared library (`rgraph-ffi`), HTTP/MCP service (`rgraphd` / `rgraph-mcp`), Python bindings (`rgraph-py`), and WebAssembly bindings (`rgraph-wasm`).

## Versioning Policy

- **Patch releases (`1.x.Y`)**: bug fixes, security hardening, performance improvements, and internal optimizations only. No breaking API, ABI, wire-format, or MSRV changes.
- **Minor releases (`1.X.0`)**: strictly additive capabilities (new optional `RGRAPH01` sections with `SECTION_OPTIONAL`, new compatible header flags, new `opts_json` keys, new HTTP/MCP optional fields, new additive FFI symbols, or new public Rust APIs). Existing `1.0` snapshots, callers, and clients continue to work without modification.
- **Major releases (`2.0.0`)**: required for any breaking change to frozen binary layouts, required Rust signatures, C-ABI symbol signatures, or `/v1/` HTTP/MCP response contracts.

---

## 1. `RGRAPH01` Binary Snapshot Format

Snapshots written by any `v1.x` release remain readable by all later `v1.y` (`y >= x`) releases, and snapshots using only `v1.0` required sections and `SECTION_OPTIONAL` extensions remain readable by `v1.0` readers.

| Invariant | Frozen v1.0 Contract |
|---|---|
| File magic | `b"RGRAPH01"` at bytes `[0..8]` |
| Format version | `1u32` (little-endian) at bytes `[8..12]` |
| Fixed header prefix | `44` bytes (`magic`, `format_version`, `flags`, `node_count`, `edge_count`, `created_at`, `section_count`, `dataset_len`), followed by UTF-8 `dataset` padded to 8-byte boundary |
| Section directory | `section_count` entries × `40` bytes (`kind: u32`, `elem_size: u32`, `offset: u64`, `elem_len: u64`, `checksum: u64`, `section_flags: u64`), capped at `256` entries |
| Header integrity checksum | Trailing `8`-byte little-endian checksum over `[0..dir_end]`, verified unconditionally on every open (`VerifyMode::{Full, Structural, HeaderOnly}`) |
| Payload alignment | Every non-empty section starts at a `64`-byte aligned file offset |
| Checksum algorithms | `CRC32C` (Castagnoli, default via `COMPAT_FLAG_CHECKSUM_CRC32C = 1 << 17`) and legacy `FNV-1a-64` |
| Flag masks | Low 16 bits (`0x0000_FFFF`) = incompatible flags (unknown bits rejected; bit `0` = `INCOMPAT_FLAG_COMPRESSED_CSR`); high 16 bits (`0xFFFF_0000`) = compatible flags (unknown bits safely ignored; bit `16` = `COMPAT_FLAG_SORTED_CSR`, bit `17` = `COMPAT_FLAG_CHECKSUM_CRC32C`) |
| Section IDs | Discriminants `1..=38` and `41` (`SectionKind`) are permanently assigned and never reused for different layouts; `SECTION_OPTIONAL = 1 << 0` marks skippable optional sections |

Automated enforcement: [`crates/rgraph-core/tests/v1_contract_freeze.rs`](https://github.com/unbatch/rgraph/blob/main/crates/rgraph-core/tests/v1_contract_freeze.rs).

---

## 2. `rgraph-core` Rust Crate API

- **Minimal-dependency guarantee**: `rgraph-core` with `--no-default-features` (including `wasm32-unknown-unknown`) MUST remain zero external dependencies (`std` only). Default features depend solely on optional `memmap2`.
- **Frozen core surfaces**: `Snapshot`, `Graph`, `View`, `Schema`, `Profile`, `Searcher`, `ProfileAccelerator`, `QueryEngine`, `QuerySpec`, `DeltaOverlay`, `EdgePredicate`, `TemporalBounds`, `HopTemplate`, and typed query builders (`PairQuery`, `YenQuery`, `EnumerateQuery`, `ExpandQuery`, `ReachQuery`, `MeetQuery`, `CyclesQuery` with `.temporal(...)`, `PprQuery`).
- **Additive extensibility**: `SectionKind`, `SectionEntry`, and other `#[non_exhaustive]` types may gain variants or fields in minor releases.
- **MSRV**: Rust `1.100` (edition 2024). MSRV increases happen only in minor releases and are documented in `CHANGELOG.md`.

---

## 3. `rgraph-ffi` C-ABI v1 (39 Frozen Symbols)

`rgraph-ffi` exposes a flat, callback-free C-ABI declared in [`crates/rgraph-ffi/include/rgraph.h`](https://github.com/unbatch/rgraph/blob/main/crates/rgraph-ffi/include/rgraph.h) with `RGRAPH_ABI_VERSION == 1` (`rgraph_abi_version() == 1`).

- **Memory & error contract**:
  - Every non-NULL `char *` returned by `rgraph_*_json` is Rust-allocated UTF-8 JSON and MUST be freed via `rgraph_free_string()`.
  - `rgraph_last_error()` returns a borrowed thread-local `const char *` valid until the next `rgraph_*` call on the same OS thread; callers MUST NOT free it.
  - `RgraphVerifyMode` discriminants (`0 = Structural`, `1 = Full`, `2 = HeaderOnly`) are frozen.
- **Frozen 39 symbols**:
  - **ABI & errors (3)**: `rgraph_abi_version`, `rgraph_last_error`, `rgraph_free_string`.
  - **Snapshot lifecycle (8)**: `rgraph_snapshot_open`, `rgraph_snapshot_open_with_mode`, `rgraph_snapshot_open_bytes`, `rgraph_snapshot_warm`, `rgraph_snapshot_warm_hybrid`, `rgraph_snapshot_close`, `rgraph_snapshot_node_count`, `rgraph_snapshot_edge_count`.
  - **Metadata & lookup (5)**: `rgraph_snapshot_info_json`, `rgraph_snapshot_schema_json`, `rgraph_snapshot_resolve_ref`, `rgraph_snapshot_node_json`, `rgraph_snapshot_search_nodes_json`.
  - **CDC delta overlay (3)**: `rgraph_snapshot_delta_apply_json`, `rgraph_snapshot_delta_stats_json`, `rgraph_snapshot_delta_clear`.
  - **Searcher arena (7)**: `rgraph_searcher_new`, `rgraph_searcher_free`, `rgraph_searcher_set_allow_dense_spill`, `rgraph_searcher_set_sparse_max_cap`, `rgraph_searcher_set_max_dense_bytes`, `rgraph_searcher_release`, `rgraph_searcher_resident_bytes`.
  - **Cancellation (3)**: `rgraph_cancel_new`, `rgraph_cancel_trigger`, `rgraph_cancel_free`.
  - **Graph queries (10)**: `rgraph_pair_json`, `rgraph_yens_json`, `rgraph_shortest_json`, `rgraph_pattern_json`, `rgraph_expand_json`, `rgraph_reach_json`, `rgraph_meet_json`, `rgraph_cycles_json`, `rgraph_ppr_json`, `rgraph_components_json`.
- **Evolution rule**: Existing symbol names, parameter lists, and return types never change in `v1.x`. New query parameters are added as optional keys in `opts_json` (such as `temporal` on `rgraph_cycles_json`) or via additive new C symbols.

Automated enforcement: [`crates/rgraph-ffi/tests/abi_v1_freeze.rs`](https://github.com/unbatch/rgraph/blob/main/crates/rgraph-ffi/tests/abi_v1_freeze.rs).

---

## 4. `rgraphd` `/v1/` HTTP & MCP Contracts

- **HTTP routes**:
  - Multi-dataset namespace: `GET /v1/graphs` and `/v1/graphs/{dataset}/...` (with root aliases serving `default_graph`).
  - Query endpoints: `GET /schema`, `GET /nodes/search`, `GET /nodes`, `GET /nodes/{ref}`, `GET /components`, `POST /paths/{pair,yens,shortest,pattern,expand,reach,meet,cycles,ppr}`, `POST /jobs/cross`, `GET /jobs`, `GET /jobs/{id}`, `DELETE /jobs/{id}`.
  - Operations & administration: `GET /healthz`, `GET /readyz`, `GET /metrics`, `GET /openapi.json`, `POST /admin/reload`, `{GET,POST,DELETE} /admin/delta`, `{GET,POST} /admin/sync`.
  - Additive JSON policy: clients SHOULD ignore unknown fields in JSON responses; `v1.x` releases never remove or change the type of existing response fields or documented status codes (`400`, `401`, `403`, `404`, `409`, `413`, `422`, `503`, `504`, `507`).
- **MCP JSON-RPC 2.0 (`POST /mcp` and `rgraph-mcp` stdio)**:
  - Protocol `2025-03-26` (backward-compatible with `2024-11-05`) supporting `initialize`, `notifications/initialized`, `ping`, `tools/list`, and `tools/call`.
  - Frozen tool names: `graph_schema`, `find_entities`, `shortest_path`, `k_shortest_paths`, `common_bridges`, `find_cycles`, `expand_neighbourhood` (and alias `expand_neighborhood`), `ppr_neighborhood`.
  - Existing tool argument names and `structuredContent` fields remain backward-compatible across `v1.x`.

Automated enforcement: [`crates/rgraph-service/tests/contract_v1_freeze.rs`](https://github.com/unbatch/rgraph/blob/main/crates/rgraph-service/tests/contract_v1_freeze.rs).

---

## 5. Language Bindings (`rgraph-py` & `rgraph-wasm`)

- **`rgraph-py` (`abi3-py39`, PEP 561 typed)**:
  - Core `Snapshot`, `from_arrow`, `EdgePredicate`, `TemporalBounds`, `HopTemplate`, `DeltaOverlay`, `to_numpy`, `to_networkx`, and `to_mermaid` surfaces remain backward-compatible across `v1.x`.
  - Optional ecosystem integrations `rgraph.polars` and `rgraph.duckdb` import lazily without requiring `polars` or `duckdb` at package import time, preserve strongly-typed empty/non-empty output schemas, and enforce strict SQL identifier allowlisting (`quote_identifier`) on table/column names.
- **`rgraph-wasm` (`wasm32-unknown-unknown`, zero-bloat)**:
  - `WasmSnapshot` JSON query contracts and TypeScript declarations (`TS_TYPES`) remain backward-compatible across `v1.x`.
  - `WasmRangeReader` provides bounded HTTP `Range` (`206 Partial Content`) inspection of uncompressed `RGRAPH01` snapshots with unconditional header integrity checks, `Content-Range` validation, and `MAX_RANGE_BYTES` / `MAX_HEADER_META_BYTES` anti-DoS limits.
