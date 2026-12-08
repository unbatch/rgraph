# `rgraphd` HTTP Service, MCP Server & Web Graph Explorer Guide

`rgraph-service` (`cargo build --release -p rgraph-service`) ships two binaries built over `rgraph-core`:

- **`rgraphd`**: multi-snapshot HTTP/1.1 graph daemon with an embedded zero-CDN **Web Graph Explorer**, split sparse/dense arena pools, interactive/batch QoS, cooperative timeouts, persistent async cross jobs, CDC `DeltaOverlay` mutations, built-in R2/S3 `manifest.json` sync puller, and Streamable HTTP **MCP** (`POST /mcp`).
- **`rgraph-mcp`**: standalone newline-delimited JSON-RPC 2.0 **stdio MCP server** for local LLM / GraphRAG clients (Claude Desktop, Cursor, IDE agents).

---

## Quick Startup (Zero-Config CLI, Env-Only, Multi-Dataset, or TOML)

### Zero-Config Mode (Local Dev / Demo)

```bash
# Single snapshot
rgraphd --snapshot demo.rgraph --bind 127.0.0.1:8080 --allow-anonymous --cors "*"

# Multi-dataset serving (/v1/graphs/icij/..., /v1/graphs/ted/...)
rgraphd --graph icij=icij.rgraph --graph ted=ted.rgraph --allow-anonymous

# Automatic R2 / S3 manifest.json sync (poll every 300s)
rgraphd --snapshot demo.rgraph \
  --manifest-url https://data.unbatch.dev/rgraph/cc-2026-domain/latest/manifest.json \
  --sync-interval-secs 300 \
  --allow-anonymous
```

Or **env-only startup** (no positional args required; bare filenames such as `demo.rgraph` automatically resolve `snapshot_dir = "."`):

```bash
RGRAPHD_SNAPSHOT=demo.rgraph \
RGRAPHD_BIND=0.0.0.0:8080 \
RGRAPHD_ALLOW_ANONYMOUS=true \
RGRAPHD_CORS="*" \
RGRAPHD_PERMITS=4 \
RGRAPHD_MAX_RESULTS_MB=128 \
RGRAPHD_MEMORY_LIMIT_MB=512 \
rgraphd
```

### Complete `rgraphd` CLI Flags & Environment Variables

All flags work both in zero-config mode and as overrides on top of a positional `<rgraphd.toml>`:

| CLI Flag | Environment Variable | Description |
|---|---|---|
| `--snapshot <path>` | `RGRAPHD_SNAPSHOT` | Path to default `RGRAPH01` snapshot file |
| `--graph <name=path>` | — | Register named `RGRAPH01` dataset (repeatable; `1..=64` ASCII `[A-Za-z0-9_-]`) |
| `--bind <addr:port>` | `RGRAPHD_BIND` | TCP bind address (default `127.0.0.1:8080`) |
| `--profile <name>` | — | Default query profile (default `default`) |
| `--accelerate-profiles <p1,p2>` | `RGRAPHD_ACCELERATE_PROFILES` | Opt-in Tier 2 `ProfileAccelerator` profiles to pre-materialize in RAM (`accelerate_profiles = [...]` in TOML, global or per-dataset) |
| `--accelerate-max-mb <mb>` | `RGRAPHD_ACCELERATE_MAX_MB` | Optional RAM ceiling in MiB across Tier 2 profile accelerators (`0` disables accelerators; falls back cleanly to Tier 0/1) |
| `--permits <n>` | `RGRAPHD_PERMITS` | Dense search arena permits (`>= 1`; overrides TOML `dense_permits`) |
| `--sparse-permits <n>` | `RGRAPHD_SPARSE_PERMITS` | High-concurrency L2-resident sparse arena permits (`>= 1`) |
| `--dense-permits <n>` | `RGRAPHD_DENSE_PERMITS` | Bounded dense spill arena permits (`>= 1`) |
| `--max-results-mb <mb>` | `RGRAPHD_MAX_RESULTS_MB` | Aggregate cross-job result budget in MiB (`>= 1`) |
| `--memory-limit-mb <mb>` | `RGRAPHD_MEMORY_LIMIT_MB` | Explicit process memory limit ceiling in MiB (`>= 1`) |
| `--manifest-url <url>` | `RGRAPHD_MANIFEST_URL` | `https://`, `http://`, or opt-in `file://` URL to `manifest.json` |
| `--sync-interval-secs <s>` | `RGRAPHD_SYNC_INTERVAL_SECS` | Background manifest sync polling interval in seconds (`0` disables polling) |
| `--allow-file-sync` | `RGRAPHD_ALLOW_FILE_SYNC` | Opt-in to permit `file://` manifest/artifact sync URLs (`true`/`1`) |
| `--allow-private-sync-urls` | `RGRAPHD_ALLOW_PRIVATE_SYNC_URLS` | Opt-in to permit loopback/private/link-local HTTP sync targets (`true`/`1`) |
| `--allow-anonymous` | `RGRAPHD_ALLOW_ANONYMOUS` | Allow unauthenticated non-admin requests (`true`/`1`; local dev only) |
| `--cors <origin>` | `RGRAPHD_CORS` | Set `Access-Control-Allow-Origin` header |

### Docker & Container Bootstrap

Both the `Dockerfile` entrypoint and `docker-compose.yml` support bootstrapping directly from a hosted `.rgraph` or `.rgraph.gz` snapshot:

```bash
RGRAPH_SNAPSHOT_URL="https://data.unbatch.dev/rgraph/cc-2026-domain/latest/cc-2026-domain.rgraph.gz" \
RGRAPH_SNAPSHOT_SHA256="<expected-sha256>" \
docker compose up --build
```

When `RGRAPH_SNAPSHOT_URL` is set and `/var/lib/rgraph/data/graph.rgraph` is absent (or `RGRAPH_SNAPSHOT_FORCE=1`), the container downloads, SHA-256 checks, decompresses, and verifies the snapshot via `rgraph inspect --verify` before exec'ing `rgraphd`. When unset in `docker-compose.yml`, a 5,000-node demo snapshot is generated automatically.

The container image bundles `rgraph`, `rgraphd`, and `rgraph-mcp` under `/usr/local/bin/`. Invoke the CLI or stdio MCP binary directly by overriding `--entrypoint`:

```bash
# Run rgraph CLI inside the container image
docker run --rm -v "$PWD/data:/var/lib/rgraph/data" --entrypoint rgraph rgraph inspect /var/lib/rgraph/data/graph.rgraph --verify

# Run rgraph-mcp over stdio inside the container image
docker run --rm -i -v "$PWD/data:/var/lib/rgraph/data" --entrypoint rgraph-mcp rgraph --snapshot /var/lib/rgraph/data/graph.rgraph
```

### Zero-Config Memory Scaling & Container Sizing

Default job result budgets are sized for small containers and VPS hosts:
- `max_results_mb` defaults to **`256 MiB`** and `max_job_result_mb` defaults to **`64 MiB`**.
- When `max_results_mb` is not explicitly configured, `State::load` automatically scales the default `max_results_bytes` to `clamp(memory_limit / 4, 16 MiB, 256 MiB)` (and clamps `max_job_result_bytes` accordingly) so `rgraphd` starts cleanly inside `<= 512 MiB` cgroup containers.
- Explicit `--max-results-mb`, `RGRAPHD_MAX_RESULTS_MB`, or TOML `max_results_mb` values are honored strictly and rejected at startup if they exceed `memory_limit_mb`.
- **Container RAM sizing note**: [`examples/rgraphd.toml`](../examples/rgraphd.toml) sets `max_results_mb = 1024` for multi-gigabyte production hosts. When deploying `examples/rgraphd.toml` inside a `<= 1 GiB` container, lower `max_results_mb` (or omit it to use automatic cgroup scaling).

---

## Production Configuration (`rgraphd.toml`)

See [`examples/rgraphd.toml`](../examples/rgraphd.toml) for a complete template. Unknown configuration keys are rejected at startup (`deny_unknown_fields`).

| Key | Default | Description |
|---|---|---|
| `snapshot` | *(required unless `[graphs.*]` set)* | Path to the default `RGRAPH01` binary snapshot file |
| `default_graph` | `"default"` (or first `[graphs.*]`) | Dataset name served on root routes (`/paths/...`, `/nodes/...`, etc.) |
| `max_hot_mb` | *(none)* | Optional per-dataset hot CSR memory quota in MiB for the default snapshot |
| `manifest_url` | *(none)* | Optional `https://` / `http://` (or opt-in `file://`) URL to `manifest.json` |
| `sync_interval_secs` | *(none)* | Optional background `manifest.json` sync polling interval in seconds |
| `allow_file_sync` | `false` | Opt-in to allow `file://` URLs in `manifest_url` and `POST /admin/sync` |
| `allow_private_sync_urls` | `false` | Opt-in to allow loopback/RFC-1918/link-local targets during HTTP/HTTPS sync |
| `max_sync_download_mb` | `32768` (32 GiB) | Maximum compressed download and decompressed `.rgraph` size accepted by manifest sync |
| `[graphs.<name>]` | *(none)* | Named dataset entry (`snapshot`, `snapshot_dir`, `profile`, `accelerate_profiles`, `max_hot_mb`, `manifest_url`, `sync_interval_secs`) served at `/v1/graphs/{dataset}/...` |
| `snapshot_dir` | parent of `snapshot` (or `"."`) | Allowed root directory for `POST /admin/reload` and synced snapshot files |
| `bind` | `"127.0.0.1:8080"` | TCP bind address |
| `search_permits` | `clamp(cores/2, 1, 8)` | Default dense spill arena pool size (backward-compatible alias for `dense_permits`) |
| `sparse_permits` | `max(dense_permits * 4, 16)` | High-concurrency L2-resident sparse-only arenas (`allow_dense_spill = false`) |
| `dense_permits` | `search_permits` | Bounded full `9 * N`-byte dense spill arenas acquired only on >32,768-node spill |
| `batch_permits` | `permits - 2` (min 1) | Arenas shared by non-interactive clients and cross jobs |
| `batch_workers` | `<= batch_permits` | Max concurrent arenas used by cross-product jobs |
| `max_cross_jobs` | `4` | Concurrent running `/jobs/cross` jobs |
| `max_queued_jobs` | `64` | Maximum queued jobs before returning `409 job_queue_full` |
| `max_cross_pairs` | `1_000_000` | Max `left.len() * right.len()` per job (`413` above) |
| `max_job_result_mb` | `64` | Max serialized result bytes per job (clamped to `max_results_mb`) |
| `max_results_mb` | `256` (auto-scaled) | Aggregate result budget across all stored + running jobs |
| `jobs_dir` | *(none)* | Directory for ordered atomic JSON job persistence across restarts |
| `job_ttl_secs` | `3600` | Retention duration for finished jobs |
| `memory_limit_mb` | cgroup / host RAM | Memory plan ceiling enforced on startup and reload |
| `queue_timeout_ms` | `5000` | Wait time for a free arena before `503 queue_timeout` |
| `request_timeout_ms` | `30000` | Search deadline before cooperative cancellation + `504` |
| `max_body_mb` | `16` | Maximum JSON request body size in MiB (`413` above) |
| `cors_allow_origin` | *(none)* | Optional CORS origin (enables `OPTIONS` preflight + headers on all responses including `401`) |
| `profile` | `"default"` | Default query profile name |
| `accelerate_profiles` | `[]` | Opt-in Tier 2 `ProfileAccelerator` profile names to pre-materialize in RAM for the default dataset |
| `accelerate_max_mb` | *(none)* | Optional total RAM ceiling in MiB across all Tier 2 profile accelerators (`0` disables accelerators) |
| `allow_anonymous` | `false` | Allow unauthenticated non-admin requests (local dev only) |
| `[clients.<name>]` | *(required unless anonymous)* | Bearer client (`token`: **>= 16 non-whitespace ASCII characters**, unique, constant-time verified; `admin`, `interactive`, `max_searches`, optional `allowed_graphs`) |

---

## Endpoints

### Embedded UI, Probes, Metrics & OpenAPI
- `GET /` — embedded single-file interactive **Web Graph Explorer** (zero CDN, live entity search, all 10 query modes, dataset switcher, edge-type & label filter chips, curved parallel/bidirectional edges, edge & node attribute inspectors, URL hash sharing, WCAG 2.2 AA dark & light themes, 1-click DOT/Mermaid copy).
- `GET /healthz` — unauthenticated liveness check (`status`, `version`, `gitSha`) for container healthchecks.
- `GET /openapi.json` — OpenAPI 3.1 JSON specification.
- `GET /readyz` — readiness check (`503` during graceful shutdown); includes loaded snapshot metadata when authenticated (or when `allow_anonymous = true`), and returns only `{"status":"ready"}` to unauthenticated probes when authentication is enabled.
- `GET /metrics` — Prometheus exposition format (request counters/histograms, snapshot gauges, split arena pool gauges `rgraph_sparse_arenas_*` / `rgraph_dense_arenas_*`, and `rgraph_dense_spills_total`). Requires a Bearer token (`401` with `WWW-Authenticate: Bearer`) when `allow_anonymous = false`.

### Graph Queries (RFC 6750 `Authorization: Bearer <token>` Required Unless `allow_anonymous = true`)
Node references accept `"Label:key"`, raw `"key"`, or dense `"#id"`. Direction overrides accept `"undirected"`, `"outgoing"`, `"incoming"`, `"schema"`, or `"schema_reverse"`. Both `hubDegree` and `hubThreshold` are accepted. All path, expand, analytics, and cross payloads also accept **`allowedLabels`** and **`excludeLabels`** arrays (`[u64; 4]` bitmask filtering) plus hot-column predicate pushdown bounds (**`minTs`**, **`maxTs`**, **`minAmount`**, **`maxAmount`**, and extensible **`namedPredicates`**).

- `GET /schema` — inspect embedded labels, edge types, weights, and profiles
- `GET /nodes/search?q=...&label=...&sort=relevance|degree&limit=20&includeAttrs=true` — search nodes by key/name substring (empty `q` returns top-degree hub nodes)
- `GET /nodes?ref=...&includeAttrs=true` — resolve any node reference via query parameter (safe for keys containing `/`, `?`, or `#`)
- `GET /nodes/{ref}?includeAttrs=true` — resolve a URL-path node reference (overlaying active `DeltaOverlay` node patches)
- `GET /components?profile=...&edgeTypes=...&top=10` — parallel Afforest weakly connected components summary (4-entry generation-keyed LRU cache + single-flight lock; reflects `DeltaOverlay` immediately)
- `POST /paths/pair` — cheapest hop-constrained weighted path (short-circuits `source == target` in `O(1)`); supports optional `temporal` (`monotonic`, `minTs`, `maxTs`, `minGap`, `maxGap`) and `hopTemplate` (`[{edgeTypes, targetLabels}]`)
- `POST /paths/yens` — Yen's *k*-shortest simple paths (`k <= 100`, `maxCandidates <= 500`); supports optional `temporal` and `hopTemplate`
- `POST /paths/shortest` — enumerate minimum-hop paths ordered by cost
- `POST /paths/pattern` — enumerate simple paths in `[minHops..=maxHops]` (capped at `budget <= 20_000_000`)
- `POST /paths/expand` — deterministic *k*-hop induced neighbourhood subgraph
- `POST /paths/reach` — bounded single-source shortest-path reachability tree (`seed`, `maxHops`, `costCap`, `limit`)
- `POST /paths/meet` — multi-seed common bridge discovery (`seeds` 2..=64, `minSeeds`, `maxHops`, `costCap`, `limit`); returns per-seed `MeetBridgeOut.legs`
- `POST /paths/cycles` — bounded simple cycle detection returning to `seed` (`minHops >= 2`, `maxHops`, `costCap`, `limit`)
- `POST /paths/ppr` — Local Push Personalized PageRank proximity scoring (`seeds`, `alpha`, `eps`, `maxPushes`, `limit`)

Pass `"includeAttrs": true` on any path, node, expand, or analytics request to hydrate nodes and edges inline from `NodeAttrs`, orientation-aware `EdgeAttrs`, and active `DeltaOverlay` patches.

### Async Cross-Product Jobs & Dataset ACL Enforcement
- `POST /jobs/cross` (and `POST /v1/graphs/{dataset}/jobs/cross`) — submit `left × right` weighted search (`202 Accepted`); chunks execute in parallel across up to `batch_workers` arenas.
- `GET /jobs` — list jobs owned by the authenticated client (filtered by `allowed_graphs` ACL; `admin = true` sees all).
- `GET /jobs/{id}` — poll status (`queued | running | completed | failed | cancelled`) and fetch `matches` (`403` if owned by another client or on a dataset disallowed by `allowed_graphs`).
- `DELETE /jobs/{id}` — cooperatively cancels a running job (`202 Accepted`), or cancels a queued job / deletes a finished job (`200 OK`, including its persisted file in `jobs_dir`), enforcing client ownership and dataset ACLs.

**Expiration & Budget Eviction:** A background sweeper expires finished jobs older than `job_ttl_secs` (and removes on-disk files). Aggregate `max_results_mb` eviction runs on job start and completion, evicting oldest finished jobs first. Disk writes serialize through an ordered writer thread so out-of-order writes cannot resurrect deleted jobs.

### Multi-Dataset Serving (`/v1/graphs/{dataset}/...`) & ACLs
- `GET /v1/graphs` — list configured datasets accessible to the authenticated client (filtered by `clients.<name>.allowed_graphs`), including snapshot metadata, `maxHotBytes`, and active `DeltaOverlay` stats.
- Every graph query, async job submission, and admin endpoint is mounted under `/v1/graphs/{dataset}/...`. Root routes continue serving `default_graph`.
- Clients with `allowed_graphs = [...]` receive `403 forbidden` on unauthorized datasets. The Web Graph Explorer automatically renders a Dataset selector dropdown from `GET /v1/graphs` when 2+ datasets are accessible.

---

## Native MCP Server (`POST /mcp` & `rgraph-mcp` stdio Binary)

`rgraph-service` implements Model Context Protocol (MCP) JSON-RPC 2.0 (`2025-03-26`, backward-compatible with `2024-11-05`) supporting `initialize`, `notifications/initialized` (`202`), `ping`, `tools/list`, and `tools/call`.

- **Streamable HTTP (`POST /mcp`)**: enforces Bearer auth (unless `allow_anonymous = true`), per-client `allowed_graphs` ACLs (`-32003` on forbidden dataset), multi-header `Origin` / CORS checks, request body size caps (`min(1 MiB, max_body_mb)`), QoS concurrency permits, and `McpLimits::default()` (`max_nodes = 50`, `max_paths = 10`).
- **Standalone stdio (`rgraph-mcp`)**: newline-delimited JSON-RPC over stdin/stdout (logs strictly to stderr; supports `--profile` and `--accelerate-profiles`):
  ```bash
  rgraph-mcp --snapshot mygraph.rgraph --profile default --max-nodes 50 --max-paths 10
  # Multi-dataset stdio MCP with Tier 2 profile acceleration:
  rgraph-mcp --graph icij=icij.rgraph --graph ted=ted.rgraph --accelerate-profiles default --max-nodes 50 --max-paths 10
  ```

Example MCP client config (`claude_desktop_config.json` / `.mcp.json`):

```json
{
  "mcpServers": {
    "rgraph": {
      "command": "/usr/local/bin/rgraph-mcp",
      "args": ["--snapshot", "/var/lib/rgraph/data/graph.rgraph", "--max-nodes", "50", "--max-paths", "10"]
    }
  }
}
```

Exposed bounded GraphRAG tools (all return deterministic JSON `structuredContent`, plus Mermaid diagrams for path/cycle/expand tools):
`graph_schema`, `find_entities`, `shortest_path`, `k_shortest_paths`, `common_bridges`, `find_cycles`, `expand_neighbourhood`, `ppr_neighborhood`.

---

## Administration (`admin = true` Required)

### Atomic Snapshot Reload (`POST /admin/reload`)
Atomically maps, optionally verifies parallel CRC32C / FNV-1a checksums, enforces per-dataset `max_hot_mb` and dual-snapshot peak RAM against `memory_limit_mb` (`507` if exceeded), serializes concurrent reloads (`409`), warms hot CSR pages, resizes idle search arenas off-thread, clears stale `DeltaOverlay` and `/components` caches, and hot-swaps strictly inside `snapshot_dir`.

### Hybrid CDC Delta Overlay (`/admin/delta`)
- `GET /admin/delta` — inspect `DeltaOverlay` stats (`revision`, `addedEdges`, `deletedEdges`, `patchedNodes`, and capacity caps).
- `POST /admin/delta` — transactionally apply edge additions, base-CSR tombstones, and node attribute patches (`409` on cap exceeded, `404` on unknown node); invalidates `/components` cache automatically:
  ```bash
  curl -s -X POST http://127.0.0.1:8080/admin/delta \
    -H 'Authorization: Bearer <admin-token>' \
    -H 'Content-Type: application/json' \
    -d '{
      "addEdges": [{"from":"Account:acc_2002","to":"Person:p_bob","type":"TRANSFERS_TO","weight":1.5,"timestamp":1700004000,"amount":9500.0}],
      "deleteEdges": [{"from":"Person:p_alice","to":"Person:p_bob","type":"KNOWS"}],
      "patchNodeAttrs": [{"node":"Account:acc_2002","attrs":{"risk_tier":"high"}}]
    }'
  ```
- `DELETE /admin/delta` — clear all active delta additions, tombstones, and attribute patches.

### R2 / S3 `manifest.json` Sync Puller (`/admin/sync`)
- `GET /admin/sync` (and `/v1/graphs/{dataset}/admin/sync`) — inspect sync status (`state`, `currentSha256`, `lastCheckedAt`, `lastSyncedAt`, `syncCount`, `lastError`).
- `POST /admin/sync` — trigger an immediate pull from `manifest_url` (or an optional `{"manifestUrl": "..."}` override). Skips download when SHA-256 is unchanged, streams `.rgraph` / `.rgraph.gz` to a temp file in `snapshot_dir`, verifies SHA-256 without echoing expected digests in errors (preventing hash-oracle leaks), decompresses gzip with bounded size caps, verifies `RGRAPH01` checksums + memory plan, persists `<dataset>-<sha256_12>.rgraph`, hot-swaps atomically, and cleans up superseded files.

**Sync SSRF & `file://` Security Controls:**
- **`file://` opt-in**: disabled by default (`allow_file_sync = false`) so remote admin callers cannot probe arbitrary local files unless explicitly enabled.
- **SSRF IP, DNS-rebinding & redirect protection**: private, loopback, link-local, cloud-metadata, NAT64 (`64:ff9b::/96`, `64:ff9b:1::/48`), IPv4-translated (`::ffff:0:0:0/96`), and discard (`100::/64`) IP ranges are blocked by default (`allow_private_sync_urls = false`) via a pinned DNS resolver (`SsrfSafeDnsResolver`, preventing DNS-rebinding TOCTOU), HTTP redirects are rejected, and request URLs are redacted from `reqwest` errors.
- **Resource caps**: manifest JSON bodies are capped (`4 MiB`), and compressed download / decompressed gzip streams enforce hard size limits to prevent zip-bomb / disk-fill DoS.

#### Expected `manifest.json` Schema (`schemaVersion = 1`)

Compatible with the bundles generated by `scripts/datasets/build_icij.py` and `build_eu_ted.py`:

```json
{
  "schemaVersion": 1,
  "dataset": "icij-offshore-leaks",
  "builtAt": "2026-12-07T00:00:00Z",
  "files": {
    "icij-offshore-leaks.rgraph.gz": {
      "sizeBytes": 93120418,
      "sha256": "<64-hex-sha256-of-gz-file>",
      "url": "icij-offshore-leaks.rgraph.gz"
    },
    "icij-offshore-leaks.rgraph": {
      "sizeBytes": 432013312,
      "sha256": "<64-hex-sha256-of-raw-rgraph>"
    }
  }
}
```

*(Relative `url` values — or omitted `url`, which defaults to the filename key — resolve against the directory of `manifest_url`. Path traversal segments like `..` or leading `/` are rejected.)*

---

> **Operational note (Windows):** Windows disallows replacing an actively memory-mapped file in place. Write new snapshots to versioned filenames (e.g., `graph-v2.rgraph` inside `snapshot_dir`) and pass `{"path": "graph-v2.rgraph"}` to `POST /admin/reload`.

> **Graceful shutdown:** `rgraphd` handles `Ctrl+C` (`SIGINT`) on all platforms and `SIGTERM` on Unix, cancelling in-flight jobs cleanly before exit.
