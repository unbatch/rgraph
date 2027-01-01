# Changelog

All notable changes to `rgraph` are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0] - 2026-12-30

### Added
- **Native `rgraph.polars` & `rgraph.duckdb` Python integrations (`rgraph-py`)**:
  - `rgraph.polars`: build snapshots directly from Polars `DataFrame` / `LazyFrame` edge (and optional node) tables (`from_edges`, `from_polars`, `df.rgraph.to_snapshot()` via `register_polars_namespace()`), plus typed Polars DataFrame query helpers (`shortest_path`, `yens`, `ppr`, `components`, `expand`, `reach`, `meet`, `cycles`, and `*_to_polars` converters) with lazy imports and zero-copy PyArrow transfer.
  - `rgraph.duckdb`: SQL-safe table/relation/query extraction (`from_table`, `from_relation`, `from_query`) and DuckDB relation/table materialization (`shortest_path`, `yens`, `ppr`, `components`, `expand`, `reach`, `meet`, `cycles`, `materialize`) with strict identifier allowlisting and double-quoting (`quote_identifier`) plus read-only query validation to prevent SQL injection.
- **Streaming HTTP `Range` partial reader for uncompressed `RGRAPH01` (`rgraph-wasm`)**:
  - Added `range_client` (`ByteRange`, `ContentRange`, `parse_content_range`, `validate_range_response`, `RemoteRgraphHeader`, `RangeReaderState`, `RangeClient`) and browser-facing `WasmRangeReader` (`#[wasm_bindgen]` + TypeScript definitions).
  - Supports inspecting remote R2/S3 `RGRAPH01` headers, verifying header+directory and section checksums, decoding schemas, reading node keys/names, and paginating per-node CSR neighbor slices via HTTP `Range: bytes=start-end` without downloading full `.rgraph.gz` archives.
  - Enforces strict `206 Partial Content` validation, rejects `200 OK` / non-identity `Content-Encoding` / gzip magic bytes (`0x1f 0x8b`), guards against mid-session `total_size` drift, caps responses at `MAX_RANGE_BYTES` (`16 MiB` default, `64 MiB` hard ceiling) and headers at `MAX_HEADER_META_BYTES` (`1 MiB`), and uses checked 64-bit arithmetic to prevent integer overflows and out-of-bounds reads.

### Changed
- **`v1.0.0` SemVer stability freeze**: froze the `RGRAPH01` binary snapshot wire format, minimal-dependency `rgraph-core` Rust API, 39-symbol `rgraph-ffi` C-ABI v1, and `rgraphd` `/v1/` HTTP OpenAPI 3.1 + MCP tool contracts (enforced by `v1_contract_freeze`, `abi_v1_freeze`, and `contract_v1_freeze`).
- **Auth dependency sync (`rgraph-service --features auth`)**: updated `unbatch-auth` compatibility to `v0.3.0`.
- **Packaging & docs**: bumped workspace, `rgraph-py`, `pyproject.toml`, `README.md`, and `docs/compatibility-v1.md` to `1.0.0`, and added optional `[polars]` / `[duckdb]` extras to `crates/rgraph-py/pyproject.toml`.

## [0.2.2] - 2026-12-24

### Security
- **Upgraded `unbatch-auth` to `v0.2.1` (`rgraph-service --features auth`)**: resolves `jsonwebtoken 10.4.0` (eliminating `jsonwebtoken 9.3.1`) to remediate `CVE-2026-25537` (GitHub Dependabot Alert #1).

### Changed
- **Documentation (`README.md`)**: refreshed the release badge and embedded `rgraph-core` Cargo snippet to `v0.2.2` / `0.2.2`.

## [0.2.1] - 2026-12-22

### Added
- **Temporal cycle bounds in CLI (`rgraph-cli`)**: added `--monotonic`, `--min-gap`, and `--max-gap` flags to `rgraph cycles`, matching `rgraphd` HTTP `/paths/cycles` and `QueryEngine::cycles`.

### Fixed
- **Web Graph Explorer v2 (`rgraph-service`)**: fixed sidebar 2-column `Profile`/`Direction` `<select>` overflow using `minmax(0, 1fr)` and added an inline SVG `data:image/svg+xml` favicon to eliminate `/favicon.ico` 404 console errors under the strict zero-external-URL CSP.

## [0.2.0] - 2026-12-22

### Added
- **Temporal AML Cycles (`rgraph-core`, `rgraph-service`)**: added `analytics::cycles_temporal`, `CyclesQuery::temporal`, `QueryEngine::cycles` chronological `TemporalBounds` support (`monotonic`, `min_ts`, `max_ts`, `min_gap`, `max_gap`), and `CyclesRequest.temporal` in HTTP `/v1/graphs/{dataset}/paths/cycles`, OpenAPI 3.1, and MCP `find_cycles`.
- **Web Graph Explorer v2 (`rgraph-service`)**: zero-CDN, zero-`innerHTML` Explorer upgrades — PNG (2x DPR, capped), standalone SVG, formula-injection-safe CSV, and JSON subgraph downloads; client-side Visual Filter Bar with dual-thumb Temporal Range Slider and "Apply to Query"; temporal cycles form inputs; Inspector v2 (filtered degree/amount breakdown, pin/hide/restore, Add to Meet, Run PPR); and graceful `/auth/me` session indicator.
- **Enterprise Auth in `rgraphd` (`rgraph-service --features auth`)**: opt-in `unbatch-auth v0.2.0` integration supporting local accounts, OIDC, LDAP/AD, scoped API tokens (`rg_`), single-file pure-Rust `redb` persistence, fail-closed `Principal`/group -> dataset ACL mapping, CSRF protection, and CEF SIEM audit logging while preserving 100% backward compatibility with static `[clients.*]` Bearer tokens.
- **`v1.0` Compatibility Freeze Prep & Packaging (`rgraph-core`, `rgraph-ffi`, `rgraph-service`, `packaging/`, `.github/workflows/release.yml`)**: `docs/compatibility-v1.md`, automated `RGRAPH01` / 39-symbol C-ABI / `/v1/` OpenAPI & MCP contract freeze tests, Homebrew formula template, `rgraph-py` `abi3-py39` wheel matrix, and multi-arch OCI + SPDX/CycloneDX SBOM release artifacts (`# TODO` stubs for future crates.io/PyPI/GHCR orgs).

## [0.1.3] - 2026-12-09

### Added
- **Static type annotations across Python, WASM, Go, C-ABI, OpenAPI, and Rust (`rgraph-py`, `rgraph-wasm`, `bindings/go`, `rgraph-ffi`, `rgraph-service`, `rgraph-core`)**:
  - **Python (`rgraph-py`)**: added `_types.py` with Python 3.9+ `TypedDict`, `Literal`, `Protocol`, and `@overload` definitions across every public query, option, delta, and interop API (`0` `Any` in public signatures), updated `_rgraph.pyi` stubs, and annotated repository Python scripts.
  - **WebAssembly (`rgraph-wasm`)**: added `#[wasm_bindgen(typescript_custom_section)]` TypeScript interfaces, branded `JsonString<T>` payload types, and `unchecked_optional_param_type` annotations for all `WasmSnapshot` exports.
  - **Go (`bindings/go`)**: added `Direction`, `HotColScope`, `HotColType`, and `Attrs` aliases, `VerifyMode.String()`, typed `Named*` hot-column predicate constructors (`NamedI64Range`, `NamedU32Range`, `NamedU32In`, `NamedF32Range`, `NamedF64Range`), and `Node`/`Edge` `Attr*` helpers (`AttrString`, `AttrInt`, `AttrFloat`, `AttrBool`).
  - **C-ABI (`rgraph-ffi`)**: added `RGRAPH_WARN_UNUSED` return-value macros, `RgraphVerifyMode` enum, and explicit nullability/ownership contracts in `include/rgraph.h`.
  - **OpenAPI 3.1 (`rgraph-service`)**: added typed `AttrValue`, `AttrMap`, `ScalarAttrMap`, and `JsonRpc*` (`JsonRpcError`, `JsonRpcRequest`, `JsonRpcResponse`) schemas.
  - **Rust (`rgraph-core`, `rgraph-py`)**: marked query builders `#[must_use]` and enabled strict clippy lints in `rgraph-py`.
- **Single-source-of-truth in-repo versioned documentation (`docs/`, `.github/workflows/`)**:
  - Consolidated all 12 documentation pages into `docs/` with `docs/nav.json` navigation metadata, clean relative intra-doc links, and canonical `https://docs.unbatch.dev/rgraph/...` links across repository READMEs.
  - Replaced legacy GitHub Wiki dispatch (`wiki-docs.yml`) with `docs-next.yml` (`docs/**` push dispatch) and a post-release `docs-updated` dispatch step in `release.yml`.

### Changed
- **Python tooling & CI (`crates/rgraph-py`, `.github/workflows/ci.yml`)**: migrated Python environment setup, linting, and static type checking from `pip` + `mypy` to `uv` + `ruff` + `ty`.
- **Dependencies (`Cargo.lock`)**: updated `serde`, `serde_core`, and `serde_derive` from yanked `1.0.229` to `1.0.230`.

## [0.1.2] - 2026-12-08

### Added
- **Billion-arc compressed CSR & fast open (`rgraph-core`, `rgraph-cli`)**:
  - `INCOMPAT_FLAG_COMPRESSED_CSR` (`CsrCompOff = 36`, `CsrCompData = 37`) with RLE `(etype, dir)` runs, StreamVByte-4 + LEB128 delta coding, 256-arc hub skip tables, and `O(1)` disallowed-run skipping (`for_each_arc_matching_codes`), reducing hot CSR RAM by ~36% (`16.72 -> 10.62 GiB` on 3.33B arcs; `23.48 -> 15.14 GiB` on 4.39B arcs) with bit-identical query parity.
  - `VerifyMode::{Full, Structural, HeaderOnly}`, `OpenOptions`, `SectionKind::GraphStats` (`41`), `SectionKind::KeyRadixIndex` (`38`, 4 KiB page-fence cold lookup index), optional empty `node.penalty` (`alpha == 0`), `Snapshot::warm_hybrid()`, and `region::evict_file_cache()` (Linux `posix_fadvise`).
  - 2-level paged dense `Searcher` arenas (`PAGE_SHIFT = 8`, `2.25 KiB`/page, `set_max_dense_bytes`, `resident_bytes`) and exact `4 * N` in-place `components::compute_summary`.
  - Bounded-RAM parallel external ingestion: `ExternalNodeBuilder` + 2-pass partitioned hash-join + `keep_bitmap` dedup, adaptive `9 B` `SpillArc`, append-only partition containers (up to `4096`), parallel MSB radix sort + pipelined ordered-drain merge with single-pass `seek(0)` header backfill, `--compress-csr`, `rgraph compress` / `decompress`, `--trusted-open`, `--id-mode dense-u32`, `--no-header`, and multi-member `.gz` shard streaming (`MultiGzDecoder` in `rgraph-cli`). Built Common Crawl 2026 Hostgraph (`250.6M` nodes / `4.39B` CSR arcs) inside an `8 GiB` OS RAM cap at `1.51 GiB` peak RSS.
- **Hybrid NVMe serving, `evict_then_warm` reload & binding pool controls (`rgraph-service`, `rgraph-ffi`, `bindings/go`, `rgraph-py`)**:
  - `storage_mode = "ram" | "hybrid"`, `reload_strategy = "double_buffer" | "evict_then_warm"`, `trusted_open`, `sparse_max_cap`, `dense_arena_max_mb`, `dense_permits = 0`, global `/components` `4 * N` memory guard, `O(1)` pre-open `inspect_snapshot` checks, cross-platform `detect_limit()`, and `MultiGzDecoder` in R2 sync.
  - 7 additive ABI-v1 FFI exports (39 total), bounded channel searcher pool + `defer release()` in Go, and `release()` + `verify_mode` / `max_dense_bytes` in Python.

### Security
- **SSRF & DNS-rebinding hardening (`rgraph-service`)**: added `SsrfSafeDnsResolver` pinning validated IPs directly inside `reqwest` connections, blocked NAT64 (`64:ff9b::/96`, `64:ff9b:1::/48`), IPv4-translated (`::ffff:0:0:0/96`), and discard (`100::/64`) IPv6 ranges, matched URL schemes case-insensitively, and redacted URLs from `reqwest::Error` logs/responses via `without_url()`.
- **HTTP & MCP auth/ACL hardening (`rgraph-service`)**: fixed non-UTF-8 `Authorization` header bypass of anonymous-mode fallback, added `WWW-Authenticate: Bearer` on `401` and audit logging on `/metrics` `401`, stripped snapshot metadata from unauthenticated `/readyz` responses, hid `default_graph` names on root-route `403` errors, validated all `Origin` headers on `POST /mcp`, and added `Vary: Origin` + MCP headers to CORS responses.
- **Snapshot validation (`rgraph-core`)**: validated label bounds (`label <= max_lbl`) and finite non-negative penalties unconditionally on snapshot open, verified `HotColData` `elem_size == 1`, replaced unverified `inspect_snapshot` mmap reads with bounded header + `Seek`/`read_exact` I/O, and enforced strict RFC 8259 JSON control-character and number grammar in `QueryEngine`.

### Fixed
- **Core engine (`rgraph-core`)**: auto-grew reused `Searcher` buffers when queried against larger graphs, validated `ProfileAccelerator::matches_profile` and `node_count` before accelerated `pair`/reconstruction, checked `cost_cap` and `CancelToken` before `source == target` short-circuits, enforced symmetric node hot-column predicates and direction-agnostic traversal in `components`, cleaned up `.tmp` files on rename failures, guarded `u32`/`usize` conversions for 32-bit/WASM targets, added `ExternalCsrBuilder` overflow bounds checks, and rejected `min_hops > max_hops` in `enumerate`/`cycles`.
- **CLI (`rgraph-cli`)**: added `rgraph help <subcommand>` dispatch, `--` end-of-options parsing in `inspect`/`find`, Windows in-place mmap overwrite guard in `refresh`, consistent `--limit 0` and exit code `2` handling in `find`, and Parquet `Decimal128`, `Date32`, `Date64`, `Float16`, and `Null` type support.
- **Service & MCP (`rgraph-service`)**: fixed `POST /paths/yens` `k=51..=100` candidate clamping, fixed `Arenas::total()` accounting across split sparse/dense pools, stopped acquiring `ClientSlot` before JSON-RPC notifications/control methods in `POST /mcp`, persisted cancelled queued jobs and joined the jobs I/O thread on shutdown, checked shutdown state in admin endpoints, moved `snap.warm()` after accelerator `MemoryPlan` checks, handled `\r\n` framing in `rgraph-mcp`, and updated OpenAPI 3.1 / TOML validation.
- **Language bindings (`rgraph-ffi`, `bindings/go`, `rgraph-py`, `rgraph-wasm`)**:
  - Wrapped FFI constructors/destructors in `catch_unwind` and fixed Windows GNU clippy lints.
  - Preserved non-nil empty slice allowlists (`[]uint32{}`, `[]string{}`) in Go JSON encoding, rejected simultaneous `HopTemplate` + `HopTemplateSpec`, mapped cancelled `Components` errors to `ctx.Err()`, and added `loader_unsupported.go`.
  - Eliminated 32× memory blowup in Python `Snapshot.to_bytes()`, avoided extra copies in `from_bytes()` via `open_snapshot_from_vec`, rejected duplicate node keys / invalid weights in `from_arrow`, added `datetime`/`date`/`NaN` coercion, released the GIL in `clear_delta`/`node`, added `Snapshot.schema()`, `temporal=` on analytics, `to_networkx(..., multi=True)`, and PEP 561 `py.typed` + `_rgraph.pyi` stubs.
  - Changed WASM `resolveRef` from `BigInt` (`i64`) to `Option<u32>` (`number | undefined`), raised structured `JsError` exceptions, avoided double allocation in `fromBytes`, and exported `version()`.
- **Web Explorer & WASM demo**: aligned `#fHopTemplate` parser with canonical `TYPE:Label` syntax, fixed URL hash state sync and cancellable `fitView`, improved WCAG 2.2 focus/contrast/responsive layout, and fixed R2 CORS double-gunzip detection via gzip magic bytes in the WASM demo.

### Changed
- **Packaging & CI**: upgraded GitHub Actions CI with multi-OS (`ubuntu`/`macos`/`windows`) core/service/Go matrices, Python `maturin` + `pytest` job, `cargo-deny` for `rgraph-py`, `shellcheck`, `cargo doc -D warnings`, `cargo package --no-verify`, Docker smoke builds, and `linux-arm64` release artifacts. Added OCI labels, `LICENSE` copies in every crate/module, `strip = "symbols"`, docs.rs metadata, issue/PR templates, and Dependabot config.
- **Scripts & Docker**: hardened `Dockerfile`, `docker-compose.yml` (localhost bind + named data volume for non-root UID `10001`), `docker-entrypoint.sh`, `fetch-dataset.sh`/`.ps1` (HTTPS downgrade & flag-injection guards), and dataset ETL cleanup; added GitHub-native `scripts/release_meta.py`.

### Removed
- Removed legacy `.gitlab-ci.yml` and `scripts/gitlab_release.py` in favor of GitHub Actions workflows and `scripts/release_meta.py`.

## [0.1.1] - 2026-12-08

### Added
- **Zero-copy external CSR construction (`rgraph_core::Graph::from_u32_regions`)**: Validated public constructor allowing embedders to mount externally memory-mapped `u32`-offset CSR `Region`s directly into `rgraph-core` without copying.
- **Symmetric `HopFilter` fast path (`HopFilter::is_symmetric`)**: Custom symmetric hop filters now preserve degree-based source/target flipping in bidirectional/Yen queries and evaluate `View::hop_allowed_reverse` in `O(1)` without searching `u`'s CSR row.
- **Filter-aware & budget-bounded optional `ProfileAccelerator` (`rgraph_core::accel`, `rgraph-service`)**:
  - `ProfileAccelerator::estimate_bytes` and `estimate_bytes_with_filter` perform a zero-allocation parallel counting pass to predict exact resident RAM footprint before allocating CSR arrays.
  - `ProfileAccelerator::build_with_filter`, `try_build_with_budget`, `pair_with_filter_and_cancel`, and `cross_with_filter_and_cancel` embed static `HopFilter` predicates directly into Tier 2 projections and path reconstruction, aborting cleanly before CSR allocation when projected memory exceeds a caller's budget.
  - Automatic `left`/`right` side-flipping in `ProfileAccelerator::cross_with_filter_and_cancel` when `|right| < |left|` on bidirectional-eligible profiles.
  - Optional `accelerate_max_mb` (`--accelerate-max-mb` / `RGRAPHD_ACCELERATE_MAX_MB`) in `rgraphd` and `rgraph-mcp`: defaults to `0` extra RAM when `accelerate_profiles` is unset, or caps total Tier 2 RAM with graceful Tier 0/1 fallback (setting `0` disables accelerators completely).

### Changed
- **Faster `[min_hops..=max_hops]` pattern enumeration (`rgraph_core::enumerate`)**: Pre-indexes incoming target arcs (`target_adj`) for `O(1)` final-hop lookup and swaps mega-hub sources with smaller targets on symmetric queries.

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
