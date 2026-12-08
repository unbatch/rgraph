# Security Policy

## Supported Versions

Security fixes are applied to the latest `0.1.x` release on `main`.

## Reporting a Vulnerability

If you discover a security vulnerability in `rgraph`, `rgraphd`, `rgraph-mcp`, or any language binding (for example: out-of-bounds memory access when mapping untrusted `RGRAPH01` snapshots, authentication/ACL bypass, directory traversal in `/admin/reload`, SSRF in `/admin/sync`, or denial-of-service via unbounded allocations), please **do not** open a public issue.

Instead, report it privately via [GitHub Private Vulnerability Reporting](https://github.com/unbatch/rgraph/security/advisories/new) with:
1. A clear description of the vulnerability and affected component (`rgraph-core`, `rgraph-cli`, `rgraph-service`, `rgraph-ffi`, `rgraph-py`, `rgraph-wasm`, or `bindings/go`).
2. Minimal reproduction steps or a proof-of-concept snapshot/request.
3. Any suggested remediation or impact assessment.

We aim to acknowledge reports within 72 hours and coordinate a fix before public disclosure.

## Security Model & Hardening Controls

- **Untrusted `RGRAPH01` snapshots (`rgraph-core`, FFI, Python, WASM)**:
  - `open_snapshot_verified(..., true)` (and `verify = true` in `rgraph_snapshot_open` / `rgraph_snapshot_open_bytes`, Python `Snapshot.open(..., verify=True)` / `Snapshot.from_bytes(..., verify=True)`, and WASM `WasmSnapshot.fromBytes(bytes, true)`) validates header magic/version, unconditional header/directory integrity checksum, incompatible flags, 64-byte alignment, checked section byte lengths, structural invariants (monotonic CSR offsets, sorted-CSR row ordering when flagged, endpoint bounds, positive finite weights, sorted key/attribute indices, valid UTF-8), and parallel CRC32C / FNV-1a checksums across every section.
  - Always pass `verify = true` when loading snapshots from external or untrusted storage.
- **Authentication & Dataset ACLs (`rgraphd`)**:
  - `allow_anonymous` defaults to `false`; client Bearer tokens must be at least 16 non-whitespace ASCII characters, must be unique, and are compared in constant time.
  - Per-client `allowed_graphs` ACLs restrict both root/multi-dataset query routes (`/v1/graphs/{dataset}/...`), `/v1/graphs` catalog listings, `/jobs` submission/polling/cancellation, and `POST /mcp` tool calls (`403` / JSON-RPC `-32003` on unauthorized datasets).
  - Request payloads are capped via `max_body_mb` (default `16` MiB), and search workloads are bounded by `request_timeout_ms`, split `sparse_permits`/`dense_permits`, per-client `max_searches`, and `memory_limit_mb`.
- **Snapshot Reload (`/admin/reload`)**:
  - Requires `admin = true` and canonicalizes target paths strictly inside `snapshot_dir` to prevent directory traversal.
- **Manifest Sync Puller (`/admin/sync`)**:
  - Requires `admin = true`.
  - **SSRF protection**: loopback, RFC-1918 private, link-local, cloud-metadata, NAT64, IPv4-translated, and discard IP ranges are blocked by default (`allow_private_sync_urls = false`) via a pinned DNS resolver (`SsrfSafeDnsResolver`, eliminating DNS-rebinding TOCTOU), HTTP redirects are rejected, and request URLs are redacted from `reqwest` errors.
  - **`file://` opt-in**: disabled by default (`allow_file_sync = false`) so remote admin calls cannot read arbitrary local paths unless explicitly configured.
  - **Integrity & DoS caps**: manifest JSON bodies (`4 MiB`), compressed downloads, and gzip decompression streams enforce hard byte limits; SHA-256 verification runs before swap and never echoes expected hashes in error responses (preventing hash-oracle leaks).
- **CDC Delta Overlay (`/admin/delta`)**:
  - Requires `admin = true`, enforces bounded `DeltaLimits` (`max_added_edges`, `max_deleted_edges`, `max_patched_nodes`), validates finite weights/amounts and endpoint existence transactionally, and resets cleanly on snapshot reload/sync.
- **MCP Server (`POST /mcp` & `rgraph-mcp`)**:
  - Streamable HTTP `POST /mcp` enforces Bearer auth (unless `allow_anonymous = true`), per-client `allowed_graphs` ACLs, multi-header `Origin`/CORS checks, `min(1 MiB, max_body_mb)` request size caps, QoS concurrency permits, and hard `McpLimits` output budgets (`max_nodes = 50`, `max_paths = 10` by default).
