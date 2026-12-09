# Security & Fuzzing

## Reporting Security Issues

Do not open public GitHub issues for suspected vulnerabilities. Report them privately through [GitHub Private Vulnerability Reporting](https://github.com/unbatch/rgraph/security/advisories/new) with affected component, minimal reproduction steps, and impact details. Reports are acknowledged within 72 hours.

## Untrusted `RGRAPH01` Snapshots

Always enable verification when opening files or byte buffers from external or untrusted sources:

| Surface | Verified Call |
|---|---|
| Rust (`rgraph-core`) | `open_snapshot_verified(path, true)` / `open_snapshot_from_bytes(buf, true)` |
| CLI (`rgraph`) | `rgraph inspect file.rgraph --verify` |
| C-ABI (`rgraph-ffi`) | `rgraph_snapshot_open(path, 1)` / `rgraph_snapshot_open_bytes(data, len, 1)` |
| Go (`bindings/go`) | `rgraph.OpenSnapshot(path, true)` / `rgraph.OpenSnapshotBytes(buf, true)` |
| Python (`rgraph-py`) | `Snapshot.open(path, verify=True)` / `Snapshot.from_bytes(buf, verify=True)` |
| WASM (`rgraph-wasm`) | `WasmSnapshot.fromBytes(bytes, true)` |

Verified open validates:
- Magic bytes, format version, and incompatible flag bits.
- Unconditional 8-byte header + directory integrity checksum (checked even when `verify = false`).
- Typed element alignment (`align_of::<T>()`) and checked section byte lengths.
- Parallel CRC32C or FNV-1a-64 checksums across every section.
- Structural invariants: monotonic CSR offsets, sorted-CSR row ordering when flagged, endpoint and label bounds, positive finite weights, non-negative finite penalties, sorted key and attribute indices, valid string-dictionary indices, and valid UTF-8.

## Service Hardening Controls (`rgraphd` and `rgraph-mcp`)

- **Authentication**: `allow_anonymous` defaults to `false`. Bearer tokens require `>= 16` non-whitespace ASCII characters, uniqueness across clients, rejection of `replace-with-` placeholders, and constant-time comparison. `/metrics` requires authentication when `allow_anonymous = false`; unauthenticated `/readyz` probes receive only `{"ready":true,"version":"0.1.3"}`.
- **Dataset ACLs**: `clients.<name>.allowed_graphs` isolates datasets across `/v1/graphs/{dataset}/...`, `/v1/graphs`, `/jobs`, and `POST /mcp` (`403` HTTP / `-32003` JSON-RPC).
- **Path containment (`/admin/reload`)**: target paths canonicalize strictly within `snapshot_dir`.
- **SSRF and sync controls (`/admin/sync`)**:
  - `file://` URLs are blocked by default (`allow_file_sync = false`).
  - `allow_private_sync_urls = false` (default) pins validated IPs inside `SsrfSafeDnsResolver` (preventing DNS-rebinding TOCTOU), blocks loopback, RFC-1918, link-local, cloud-metadata, CGNAT (`100.64.0.0/10`), ULA (`fc00::/7`), NAT64 (`64:ff9b::/96`, `64:ff9b:1::/48`), IPv4-translated (`::ffff:0:0:0/96`), and discard (`100::/64`) ranges, and rejects HTTP redirects. Setting `allow_private_sync_urls = true` allows private targets and up to 5 redirects.
  - Request URLs are redacted from `reqwest` errors; manifest bodies cap at `4 MiB`; download and gzip decompression streams enforce `max_sync_download_mb`; SHA-256 failures never echo expected hashes.
- **CDC `DeltaOverlay` bounds**: enforces `max_added_edges`, `max_deleted_edges`, `max_patched_nodes`, and `max_node_attr_bytes` (default `64 MiB`), validating finite weights/amounts and endpoint IDs transactionally.
- **MCP bounds**: Streamable HTTP checks all `Origin` headers, caps body size to `min(1 MiB, max_body_mb)`, applies QoS permits, and enforces `McpLimits` (`max_nodes = 50`, `max_paths = 10` default).

## Fuzzing Harness (`fuzz/`)

Three `libfuzzer-sys` targets exercise snapshot decoding, ingestion, and search exactness:

| Target | Coverage |
|---|---|
| `fuzz_pack_decode` | Mutated/arbitrary bytes into `inspect_snapshot_bytes` and `open_snapshot_from_bytes(..., true)` |
| `fuzz_ingest_csv_jsonl` | Malformed RFC-4180 CSV and JSONL inputs into edge-list importers |
| `fuzz_search_oracle` | Randomized topologies checking `Searcher`, `Potential`, `yen`, and `expand` against brute-force oracles |

Run with nightly Rust on Linux/macOS:

```bash
cargo install cargo-fuzz
cargo +nightly fuzz run --fuzz-dir fuzz fuzz_pack_decode -- -max_total_time=60
cargo +nightly fuzz run --fuzz-dir fuzz fuzz_ingest_csv_jsonl -- -max_total_time=60
cargo +nightly fuzz run --fuzz-dir fuzz fuzz_search_oracle -- -max_total_time=60
```

Run the deterministic stable-Rust smoke suite (executed in CI on all OSes):

```bash
cargo test --locked -p rgraph-core --test fuzz_smoke
```
