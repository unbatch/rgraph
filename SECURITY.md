# Security Policy

## Supported Versions

Security fixes apply to the latest `0.1.x` release on `main`.

## Reporting a Vulnerability

If you find a security issue in `rgraph`, `rgraphd`, `rgraph-mcp`, or any language binding (such as out-of-bounds access on untrusted `RGRAPH01` files, authentication or ACL bypass, directory traversal in `/admin/reload`, SSRF in `/admin/sync`, or unbounded allocations), do not open a public issue.

Report it privately via [GitHub Private Vulnerability Reporting](https://github.com/unbatch/rgraph/security/advisories/new) with:

1. A description of the issue and the affected component (`rgraph-core`, `rgraph-cli`, `rgraph-service`, `rgraph-ffi`, `rgraph-py`, `rgraph-wasm`, or `bindings/go`).
2. Minimal reproduction steps or a proof-of-concept snapshot or request.
3. Impact assessment and any suggested fix.

Reports are acknowledged within 72 hours, and fixes are coordinated prior to public disclosure.

## Hardening Controls

- **Untrusted `RGRAPH01` snapshots (`rgraph-core`, FFI, Go, Python, WASM)**:
  - Pass verified open flags (`open_snapshot_verified(..., true)`, C-ABI `verify = 1` in `rgraph_snapshot_open` / `rgraph_snapshot_open_bytes`, Go `verify = true`, Python `verify=True`, WASM `WasmSnapshot.fromBytes(bytes, true)`) whenever loading snapshots from external or untrusted storage.
  - Verified open checks header magic/version, the unconditional header and section directory integrity checksum, incompatible flags, typed element alignment (`align_of::<T>()`), checked section byte lengths, parallel CRC32C or FNV-1a-64 section checksums, and structural invariants (monotonic CSR offsets, sorted-CSR row ordering when flagged, endpoint bounds, label bounds, finite positive weights, non-negative finite penalties, sorted key/attribute indices, and valid UTF-8).
- **Authentication and dataset ACLs (`rgraphd`)**:
  - `allow_anonymous` defaults to `false`. Bearer tokens must be at least 16 non-whitespace ASCII characters, unique across clients, not prefixed with `replace-with-` (case-insensitive), and verified in constant time.
  - Per-client `allowed_graphs` ACLs restrict root and `/v1/graphs/{dataset}/...` routes, `/v1/graphs` listings, `/jobs` submission/polling/cancellation, and `POST /mcp` calls (`403` HTTP / `-32003` JSON-RPC).
  - Request bodies are capped by `max_body_mb` (default `16 MiB`); execution is bounded by `request_timeout_ms`, split `sparse_permits`/`dense_permits`, per-client `max_searches`, and `memory_limit_mb`.
- **Snapshot reload (`/admin/reload`)**:
  - Requires `admin = true` and canonicalizes target paths strictly within `snapshot_dir` to block directory traversal.
- **Manifest sync (`/admin/sync`)**:
  - Requires `admin = true`.
  - **SSRF and redirect protection**: when `allow_private_sync_urls = false` (default), loopback, RFC-1918 private, link-local, cloud-metadata, CGNAT (`100.64.0.0/10`), ULA (`fc00::/7`), NAT64 (`64:ff9b::/96`, `64:ff9b:1::/48`), IPv4-translated (`::ffff:0:0:0/96`), and discard (`100::/64`) ranges are blocked through a pinned DNS resolver (`SsrfSafeDnsResolver`, eliminating DNS-rebinding TOCTOU), and HTTP redirects are rejected. Enabling `allow_private_sync_urls = true` allows private targets and up to 5 redirects. Request URLs are stripped from `reqwest` errors.
  - **`file://` opt-in**: disabled by default (`allow_file_sync = false`).
  - **Size and digest checks**: manifest bodies cap at `4 MiB`, compressed downloads and gzip decompression streams enforce `max_sync_download_mb`, and SHA-256 verification runs before swap without echoing expected digests in error bodies.
- **CDC `DeltaOverlay` (`/admin/delta`)**:
  - Requires `admin = true`, enforces `DeltaLimits` (`max_added_edges`, `max_deleted_edges`, `max_patched_nodes`, `max_node_attr_bytes` defaulting to `64 MiB`), validates finite weights/amounts and node existence transactionally, and resets on snapshot reload or sync.
- **MCP server (`POST /mcp` and `rgraph-mcp`)**:
  - Streamable HTTP enforces Bearer auth (unless `allow_anonymous = true`), `allowed_graphs` ACLs, multi-header `Origin`/CORS checks, `min(1 MiB, max_body_mb)` body caps, QoS permits, and `McpLimits` output bounds (`max_nodes = 50`, `max_paths = 10` by default).
