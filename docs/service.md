# `rgraphd` HTTP Service, MCP Server, and Web Explorer

`rgraph-service` (`cargo build --release -p rgraph-service`) ships two binaries built on `rgraph-core`:

- **`rgraphd`**: multi-dataset HTTP/1.1 daemon with split sparse/dense arena pools, interactive/batch QoS, cooperative timeouts, persistent async cross jobs, CDC `DeltaOverlay`, R2/S3 `manifest.json` sync, an embedded Web Graph Explorer (`GET /`), and Streamable HTTP MCP (`POST /mcp`).
- **`rgraph-mcp`**: standalone newline-delimited JSON-RPC 2.0 stdio MCP server for local LLM and GraphRAG clients (Claude Desktop, Cursor, IDE agents).

---

## Startup Modes

### Zero-Config CLI

```bash
# Single snapshot
rgraphd --snapshot demo.rgraph --bind 127.0.0.1:8080 --allow-anonymous --cors "*"

# Multi-dataset serving (/v1/graphs/icij/..., /v1/graphs/ted/...)
rgraphd --graph icij=icij.rgraph --graph ted=ted.rgraph --allow-anonymous

# Automatic R2 / S3 manifest.json polling every 300s
rgraphd --snapshot demo.rgraph \
  --manifest-url https://data.unbatch.dev/rgraph/cc-2026-domain/latest/manifest.json \
  --sync-interval-secs 300 \
  --allow-anonymous
```

### Environment-Only Startup

Bare filenames such as `demo.rgraph` resolve `snapshot_dir = "."` automatically:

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

### CLI Flags and Environment Variables

All flags work in zero-config mode and as overrides on top of a positional `<rgraphd.toml>`:

| CLI Flag | Environment Variable | Description |
|---|---|---|
| `--snapshot <path>` | `RGRAPHD_SNAPSHOT` | Path to default `RGRAPH01` snapshot file |
| `--graph <name=path>` | None | Register named dataset (repeatable; `1..=64` ASCII `[A-Za-z0-9_-]`) |
| `--bind <addr:port>` | `RGRAPHD_BIND` | TCP bind address (default `127.0.0.1:8080`) |
| `--profile <name>` | None | Default query profile (default `default`) |
| `--accelerate-profiles <p1,p2>` | `RGRAPHD_ACCELERATE_PROFILES` | Tier 2 `ProfileAccelerator` profiles to pre-materialize in RAM |
| `--accelerate-max-mb <mb>` | `RGRAPHD_ACCELERATE_MAX_MB` | RAM ceiling in MiB across Tier 2 accelerators (`0` disables accelerators, falling back to Tier 0) |
| `--permits <n>` | `RGRAPHD_PERMITS` | Dense spill arena permits (`>= 1`; overrides TOML `dense_permits`) |
| `--sparse-permits <n>` | `RGRAPHD_SPARSE_PERMITS` | L2-resident sparse arena permits (`>= 1`) |
| `--dense-permits <n>` | `RGRAPHD_DENSE_PERMITS` | Bounded paged dense spill arena permits (`0` disables dense spill for tight 8 GiB hosts) |
| `--sparse-max-cap <n>` | `RGRAPHD_SPARSE_MAX_CAP` | Override per-arena sparse table capacity (power of two, `>= 16`) |
| `--dense-arena-max-mb <mb>` | `RGRAPHD_DENSE_ARENA_MAX_MB` | Per-arena paged dense memory cap in MiB (`>= 1`) |
| `--storage-mode <ram\|hybrid>` | `RGRAPHD_STORAGE_MODE` | `ram` (resident hot CSR) or `hybrid` (NVMe demand-paged CSR with `MADV_RANDOM`) |
| `--reload-strategy <mode>` | `RGRAPHD_RELOAD_STRATEGY` | `double_buffer` (default, 2× peak hot RAM) or `evict_then_warm` (1× hot RAM reload) |
| `--trusted-open` | `RGRAPHD_TRUSTED_OPEN` | Open pre-verified snapshots with `VerifyMode::HeaderOnly` (`< 1 ms`, `true`/`1`) |
| `--max-results-mb <mb>` | `RGRAPHD_MAX_RESULTS_MB` | Aggregate cross-job result budget in MiB (`>= 1`) |
| `--memory-limit-mb <mb>` | `RGRAPHD_MEMORY_LIMIT_MB` | Explicit process memory ceiling in MiB (`>= 1`) |
| `--manifest-url <url>` | `RGRAPHD_MANIFEST_URL` | `https://`, `http://`, or opt-in `file://` URL to `manifest.json` |
| `--sync-interval-secs <s>` | `RGRAPHD_SYNC_INTERVAL_SECS` | Background sync polling interval in seconds (`0` disables polling) |
| `--allow-file-sync` | `RGRAPHD_ALLOW_FILE_SYNC` | Permit `file://` manifest and artifact URLs (`true`/`1`) |
| `--allow-private-sync-urls` | `RGRAPHD_ALLOW_PRIVATE_SYNC_URLS` | Permit private/loopback/link-local HTTP sync targets and up to 5 HTTP redirects (`true`/`1`) |
| `--allow-anonymous` | `RGRAPHD_ALLOW_ANONYMOUS` | Allow unauthenticated non-admin requests (`true`/`1`; local dev only) |
| `--cors <origin>` | `RGRAPHD_CORS` | Set `Access-Control-Allow-Origin` header |

### Docker and Container Bootstrap

`Dockerfile` and `docker-compose.yml` support booting from a hosted `.rgraph` or `.rgraph.gz` snapshot:

```bash
RGRAPH_SNAPSHOT_URL="https://data.unbatch.dev/rgraph/cc-2026-domain/latest/cc-2026-domain.rgraph.gz" \
RGRAPH_SNAPSHOT_SHA256="<expected-sha256>" \
docker compose up --build
```

When `RGRAPH_SNAPSHOT_URL` is set and `/var/lib/rgraph/data/graph.rgraph` is missing (or `RGRAPH_SNAPSHOT_FORCE=1`), the entrypoint downloads, SHA-256 checks, decompresses, and verifies the snapshot with `rgraph inspect --verify` before launching `rgraphd`. When `RGRAPH_SNAPSHOT_URL` is unset and `RGRAPH_AUTO_DEMO=1` (the default in `docker-compose.yml`, bound via `RGRAPH_BIND_HOST`, default `127.0.0.1`), a 5,000-node demo snapshot is generated automatically.

The image installs `rgraph`, `rgraphd`, and `rgraph-mcp` in `/usr/local/bin/` and runs as non-root UID `10001`:

```bash
# Run CLI inside the container image
docker run --rm -v "$PWD/data:/var/lib/rgraph/data" --entrypoint rgraph rgraph \
  inspect /var/lib/rgraph/data/graph.rgraph --verify

# Run stdio MCP server inside the container image
docker run --rm -i -v "$PWD/data:/var/lib/rgraph/data" --entrypoint rgraph-mcp rgraph \
  --snapshot /var/lib/rgraph/data/graph.rgraph
```

### Container RAM Scaling and Arena Pool Budgeting

![Peak Arena RAM vs. Concurrency](assets/chart-arena-ram.png)

- `max_results_mb` defaults to `256 MiB` and `max_job_result_mb` defaults to `64 MiB`.
- When `max_results_mb` is omitted, `State::load` scales `max_results_bytes` to `clamp(memory_limit / 4, 16 MiB, 256 MiB)` and clamps `max_job_result_bytes` down to match, so `rgraphd` boots inside `<= 512 MiB` containers.
- Explicit `--max-results-mb`, `RGRAPHD_MAX_RESULTS_MB`, or TOML `max_results_mb` values are checked strictly against `memory_limit_mb` at startup.
- [`examples/rgraphd.toml`](https://github.com/unbatch/rgraph/blob/main/examples/rgraphd.toml) sets `max_results_mb = 1024` for multi-gigabyte hosts. Lower or omit it when running inside a `<= 1 GiB` container.

---

## Configuration File (`rgraphd.toml`)

See [`examples/rgraphd.toml`](https://github.com/unbatch/rgraph/blob/main/examples/rgraphd.toml) for a commented template. Unknown keys are rejected at startup (`deny_unknown_fields`).

| Key | Default | Description |
|---|---|---|
| `snapshot` | Required unless `[graphs.*]` set | Path to default `RGRAPH01` snapshot |
| `default_graph` | `"default"` or lexicographically first `[graphs.*]` | Dataset served on root routes (`/paths/...`, `/nodes/...`) |
| `max_hot_mb` | None | Per-dataset hot CSR memory quota in MiB |
| `manifest_url` | None | `https://`, `http://`, or opt-in `file://` URL to `manifest.json` |
| `sync_interval_secs` | None | Background manifest polling interval in seconds |
| `allow_file_sync` | `false` | Permit `file://` URLs in `manifest_url` and `POST /admin/sync` |
| `allow_private_sync_urls` | `false` | Permit loopback/RFC-1918/link-local targets and up to 5 HTTP redirects during sync |
| `max_sync_download_mb` | `32768` (32 GiB) | Max compressed download and decompressed `.rgraph` size during sync |
| `[graphs.<name>]` | None | Named dataset (`snapshot`, `snapshot_dir`, `profile`, `accelerate_profiles`, `max_hot_mb`, `manifest_url`, `sync_interval_secs`, `storage_mode`, `trusted_open`) mounted at `/v1/graphs/{dataset}/...` |
| `snapshot_dir` | Parent of `snapshot` (or `"."`) | Allowed root directory for `POST /admin/reload` and synced files |
| `bind` | `"127.0.0.1:8080"` | TCP bind address |
| `search_permits` | `clamp(cores / 2, 1, 8)` | Alias for `dense_permits` |
| `sparse_permits` | `max(dense_permits * 4, 16)` | L2-resident sparse-only arenas (`allow_dense_spill = false`) |
| `dense_permits` | `search_permits` | Bounded paged dense spill arenas acquired on sparse overflow (`0` disables dense spill -> HTTP `422 dense_disabled`) |
| `sparse_max_cap` | `65536` | Per-arena sparse table capacity override (`>= 16`) |
| `dense_arena_max_mb` | None (uncapped) | Per-arena paged dense memory cap in MiB (`MemoryPlan` charges `min(9 * N, cap)`) |
| `storage_mode` | `"ram"` | `"ram"` (prefault hot CSR) or `"hybrid"` (NVMe out-of-core CSR with `warm_hybrid()`; also overridable per `[graphs.<name>]`) |
| `reload_strategy` | `"double_buffer"` | `"double_buffer"` (warm before swap) or `"evict_then_warm"` (swap, `posix_fadvise` evict old file, warm new — eliminates 2× reload RAM peak) |
| `trusted_open` | `false` | Open pre-verified snapshots with `VerifyMode::HeaderOnly` (`< 1 ms`, also overridable per `[graphs.<name>]`) |
| `batch_permits` | `max(permits - 2, 1)` | Arenas shared by non-interactive clients and cross jobs |
| `batch_workers` | `<= batch_permits` | Max concurrent arenas for cross-product jobs |
| `max_cross_jobs` | `4` | Max concurrent running `/jobs/cross` jobs |
| `max_queued_jobs` | `64` | Max queued jobs before `409 job_queue_full` |
| `max_cross_pairs` | `1_000_000` | Max `left.len() * right.len()` per job (`413` above) |
| `max_job_result_mb` | `64` | Max serialized result bytes per job (floor 64 KiB; if omitted, clamped down to `max_results_mb`; if set explicitly above `max_results_mb`, raises `max_results_mb` to match) |
| `max_results_mb` | `256` (auto-scaled) | Aggregate result budget across stored and running jobs (floor 64 KiB) |
| `jobs_dir` | None | Directory for atomic JSON job persistence across restarts |
| `job_ttl_secs` | `3600` (min `10`) | Retention time for finished jobs |
| `memory_limit_mb` | Cgroup / host RAM | Memory plan ceiling enforced on startup and reload |
| `queue_timeout_ms` | `5000` | Arena wait deadline before `503 queue_timeout` |
| `request_timeout_ms` | `30000` | Search deadline before cooperative cancellation and `504` |
| `max_body_mb` | `16` | Max JSON request body size in MiB (`413` above) |
| `cors_allow_origin` | None | CORS origin header (enables `OPTIONS` preflight and headers on all responses including `401`) |
| `profile` | `"default"` | Default query profile name |
| `accelerate_profiles` | `[]` | Tier 2 `ProfileAccelerator` profile names for the default dataset |
| `accelerate_max_mb` | None | Aggregate RAM ceiling in MiB across all Tier 2 accelerators (`0` disables them) |
| `allow_anonymous` | `false` | Allow unauthenticated non-admin requests (disallows defining `[clients.anonymous]`) |
| `[clients.<name>]` | Required unless anonymous | Bearer client: `token` (>= 16 non-whitespace ASCII chars, unique, rejects `replace-with-` placeholders case-insensitively, constant-time checked), `admin`, `interactive`, `max_searches`, optional `allowed_graphs` |

---

## HTTP Endpoints

### Embedded UI, Probes, Metrics, and OpenAPI

- `GET /`: embedded single-file **Web Graph Explorer** (no external CDN dependencies, entity search, 10 query modes, dataset switcher, edge-type and label chips, hot timestamp/amount filters, temporal `monotonic`/`maxGap`/`hopTemplate` on `pair`/`yens`, curved parallel edges, node/edge inspectors, URL hash state, dark/light themes, DOT/Mermaid copy).
- `GET /healthz`: unauthenticated liveness check (`status`, `version`, `gitSha`).
- `GET /openapi.json`: OpenAPI 3.1 JSON specification.
- `GET /readyz`: readiness check (`503` during graceful shutdown). Authenticated clients with access to `default_graph` (or requests when `allow_anonymous = true`) receive snapshot metadata alongside `ready` and `version`; unauthenticated probes and clients lacking access to `default_graph` receive only `{"ready":true,"version":"0.1.3"}`.
- `GET /metrics`: Prometheus exposition format (request counters/histograms, snapshot gauges, `rgraph_sparse_arenas_*`, `rgraph_dense_arenas_*`, `rgraph_dense_spills_total`). Requires a Bearer token (`401` with `WWW-Authenticate: Bearer`) when `allow_anonymous = false`.

### Graph Query Routes

Require `Authorization: Bearer <token>` (RFC 6750) unless `allow_anonymous = true`.

Node references accept `"Label:key"`, `"key"`, or dense `"#id"`. Direction overrides accept `"undirected"`, `"outgoing"`, `"incoming"`, `"schema"`, or `"schema_reverse"`. Both `hubDegree` and `hubThreshold` are accepted. All `POST /paths/*` and `/jobs/cross` payloads accept `allowedLabels`, `excludeLabels`, `minTs`, `maxTs`, `minAmount`, `maxAmount`, and `namedPredicates` (max 32). Pass `"includeAttrs": true` to hydrate node and edge attributes inline from cold dictionaries and active `DeltaOverlay` patches.

| Method & Path | Purpose |
|---|---|
| `GET /schema` | Inspect embedded labels, edge types, weights, and profiles |
| `GET /nodes/search?q=...&label=...&sort=relevance\|degree&limit=20&includeAttrs=true` | Search nodes by key/name substring (empty `q` returns top-degree hubs) |
| `GET /nodes?ref=...&includeAttrs=true` | Resolve any node reference via query parameter (safe for keys containing `/`, `?`, `#`) |
| `GET /nodes/{ref}?includeAttrs=true` | Resolve a path-encoded node reference (with `DeltaOverlay` patches applied) |
| `GET /components?profile=...&edgeTypes=...&top=10` | Parallel Afforest `4 * N` in-place WCC summary (4-entry generation-keyed LRU cache + global memory reservation returning `507 out_of_memory` if `4 * N` exceeds headroom; reflects `DeltaOverlay`) |
| `POST /paths/pair` | Cheapest hop-constrained weighted path (`source == target` short-circuits in `O(1)`); accepts `temporal` (`monotonic`, `minTs`, `maxTs`, `minGap`, `maxGap`) and `hopTemplate` (`[{edgeTypes, targetLabels}]`) |
| `POST /paths/yens` | Yen's *k*-shortest simple paths (`k <= 100`, `maxCandidates <= 500`); accepts `temporal` and `hopTemplate` |
| `POST /paths/shortest` | Enumerate minimum-hop paths ordered by cost (max 200 paths) |
| `POST /paths/pattern` | Enumerate simple paths in `[minHops..=maxHops]` (budget cap `20_000_000`) |
| `POST /paths/expand` | Deterministic *k*-hop induced neighbourhood subgraph (max `20_000` nodes) |
| `POST /paths/reach` | Bounded single-source shortest-path reachability tree (max `10_000` entries) |
| `POST /paths/meet` | Multi-seed common bridge discovery (`seeds` 2..=64, `minSeeds`, `maxHops`, `costCap`, `limit`) with per-seed `legs` |
| `POST /paths/cycles` | Bounded simple cycle detection returning to `seed` (`minHops >= 2`, `maxHops`, `costCap`, `limit`) |
| `POST /paths/ppr` | Local Push Personalized PageRank (`seeds`, `alpha`, `eps`, `maxPushes <= 2_000_000`, `limit <= 1_000`) |

### Async Cross-Product Jobs

- `POST /jobs/cross` (or `/v1/graphs/{dataset}/jobs/cross`): submits a `left × right` weighted search (`202 Accepted`), running chunks across up to `batch_workers` arenas.
- `GET /jobs`: lists jobs owned by the authenticated client filtered by `allowed_graphs` (`admin = true` sees all).
- `GET /jobs/{id}`: polls job status (`queued | running | completed | failed | cancelled`) and fetches `matches` (`403` for other clients or unauthorized datasets).
- `DELETE /jobs/{id}`: cancels a running job (`202 Accepted`), or cancels a queued job / deletes a finished job (`200 OK`, removing its persisted file in `jobs_dir`).

A background sweeper removes finished jobs older than `job_ttl_secs`. Aggregate `max_results_mb` eviction runs on job start and completion, dropping oldest finished jobs first. Disk writes serialize through one ordered writer thread so late writes cannot resurrect deleted jobs.

### Multi-Dataset Serving and ACLs

- `GET /v1/graphs` lists configured datasets accessible to the authenticated client, including snapshot metadata, `maxHotBytes`, and `DeltaOverlay` stats.
- Every query, job submission, and admin route is mounted under `/v1/graphs/{dataset}/...`, while root routes serve `default_graph`.
- Clients restricted by `allowed_graphs` receive `403 forbidden` on disallowed datasets. The Web Explorer renders a dataset switcher automatically when `GET /v1/graphs` returns two or more datasets.

---

## MCP Server (`POST /mcp` and `rgraph-mcp`)

`rgraph-service` implements Model Context Protocol JSON-RPC 2.0 (`2025-03-26`, backward-compatible with `2024-11-05`) with `initialize`, `notifications/initialized` (`202`), `ping`, `tools/list`, and `tools/call`.

- **Streamable HTTP (`POST /mcp`)**: enforces Bearer auth (unless `allow_anonymous = true`), per-client `allowed_graphs` ACLs (returning JSON-RPC `-32003` on forbidden datasets), multi-header `Origin` validation against `cors_allow_origin`, body size caps of `min(1 MiB, max_body_mb)`, QoS concurrency permits, and `McpLimits::default()` (`max_nodes = 50`, `max_paths = 10`).
- **Standalone stdio (`rgraph-mcp`)**: reads newline-delimited JSON-RPC (1 MiB max line) on stdin, writes responses to stdout, and logs strictly to stderr. Supports `--snapshot`, `--graph`, `--profile`, `--accelerate-profiles`, `--accelerate-max-mb`, `--max-nodes`, and `--max-paths`:

```bash
rgraph-mcp --snapshot mygraph.rgraph --profile default --max-nodes 50 --max-paths 10

# Multi-dataset stdio MCP with budget-bounded Tier 2 acceleration
rgraph-mcp --graph icij=icij.rgraph --graph ted=ted.rgraph \
  --accelerate-profiles default --accelerate-max-mb 512 \
  --max-nodes 50 --max-paths 10
```

MCP client configuration (`claude_desktop_config.json` / `.mcp.json`):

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

Tools exposed (returning JSON `structuredContent`, plus Mermaid diagrams on path, cycle, and expand tools):
`graph_schema`, `find_entities`, `shortest_path`, `k_shortest_paths`, `common_bridges`, `find_cycles`, `expand_neighbourhood` (also accepts `expand_neighborhood`), and `ppr_neighborhood`.

---

## Administration (`admin = true`)

### Atomic Snapshot Reload (`POST /admin/reload`)

Validates the candidate snapshot path strictly inside `snapshot_dir`, runs an `O(1)` pre-open `inspect_snapshot` check against `max_hot_mb` and `memory_limit_mb` (including active `/components` reservations, returning `507` before mapping or faulting pages), optionally verifies parallel CRC32C / FNV-1a checksums, serializes concurrent reloads (`409`), resizes idle search arenas off-thread, clears stale `DeltaOverlay` and `/components` caches, and hot-swaps atomically. Under `reload_strategy = "double_buffer"` (default), the new snapshot is warmed before swapping (`2×` hot RAM); under `reload_strategy = "evict_then_warm"`, the swap happens first, old file pages are evicted (`posix_fadvise(POSIX_FADV_DONTNEED)` on Linux), and the new snapshot warms within a `1×` hot RAM budget.

### Live CDC Delta Overlay (`/admin/delta`)

- `GET /admin/delta`: inspect `revision`, `addedEdges`, `deletedEdges`, `patchedNodes`, and capacity caps.
- `POST /admin/delta`: transactionally apply edge additions, base-CSR tombstones, and node attribute patches (`409` on cap exceeded, `404` on unknown node), invalidating `/components` caches:

```bash
curl -s -X POST http://127.0.0.1:8080/admin/delta \
  -H 'Authorization: Bearer <admin-token>' \
  -H 'Content-Type: application/json' \
  -d '{
    "addEdges": [{"from":"Account:acc_1001","to":"Account:acc_2002","type":"TRANSFERS_TO","weight":1.5,"timestamp":1700004000,"amount":9500.0}],
    "deleteEdges": [{"from":"Person:p_alice","to":"Person:p_bob","type":"KNOWS"}],
    "patchNodeAttrs": [{"node":"Account:acc_2002","attrs":{"risk_tier":"high"}}]
  }'
```

- `DELETE /admin/delta`: clear all active delta mutations.

> **Schema note (HTTP vs. FFI/Python/Go/WASM):** HTTP `POST /admin/delta` enforces strict keys (`patchNodeAttrs` at top level and `type` on edge items). The embedded `QueryEngine` JSON parser used by `rgraph-ffi`, `bindings/go`, `rgraph-py`, and `rgraph-wasm` uses `patchNodes` (or `patch_nodes`) at top level and accepts `edgeType`, `edge_type`, or `type` on edge items. Do not copy HTTP `/admin/delta` payloads verbatim into `rgraph_snapshot_delta_apply_json` or `applyDeltaJson` without renaming `patchNodeAttrs` to `patchNodes`.

### R2 / S3 `manifest.json` Sync Puller (`/admin/sync`)

- `GET /admin/sync` (and `/v1/graphs/{dataset}/admin/sync`): inspect `state`, `currentSha256`, `lastCheckedAt`, `lastSyncedAt`, `syncCount`, and `lastError`.
- `POST /admin/sync`: trigger an immediate pull from `manifest_url` (or an optional `{"manifestUrl": "..."}` override). Skips downloads when SHA-256 matches the active snapshot, streams `.rgraph` or `.rgraph.gz` to a temporary file inside `snapshot_dir`, checks SHA-256 without echoing expected digests in error bodies, decompresses gzip under hard size limits, verifies `RGRAPH01` checksums and memory plan, persists `<dataset>-<sha256_12>.rgraph`, swaps atomically, and removes superseded files.

Sync security controls:
- **`file://` opt-in**: disabled by default (`allow_file_sync = false`).
- **SSRF, DNS-rebinding, and redirect defense**: when `allow_private_sync_urls = false` (default), loopback, RFC-1918 private, link-local, cloud-metadata, CGNAT (`100.64.0.0/10`), ULA (`fc00::/7`), NAT64 (`64:ff9b::/96`, `64:ff9b:1::/48`), IPv4-translated (`::ffff:0:0:0/96`), and discard (`100::/64`) IP ranges are blocked through a pinned DNS resolver (`SsrfSafeDnsResolver`), and HTTP redirects are rejected. Setting `allow_private_sync_urls = true` allows both private targets and up to 5 HTTP redirects. Request URLs are stripped from `reqwest` error messages.
- **Size caps**: manifest JSON bodies are capped at `4 MiB`; compressed downloads and decompressed streams enforce `max_sync_download_mb`.

Expected `manifest.json` (`schemaVersion = 1`):

```json
{
  "schemaVersion": 1,
  "dataset": "icij-offshore-leaks",
  "builtAt": "2026-12-08T14:31:58Z",
  "files": {
    "icij-offshore-leaks.rgraph.gz": {
      "sizeBytes": 93030143,
      "sha256": "3d69fd0d74751dfcbfdcbc756b172c2b46384f5383a11b613c8faceef7298fe5",
      "url": "icij-offshore-leaks.rgraph.gz"
    },
    "icij-offshore-leaks.rgraph": {
      "sizeBytes": 432314176,
      "sha256": "1b25db025a060db5ddf0c0462fbd1791c245cbf1faa74983c66b87f24f1b212d"
    }
  }
}
```

Relative `url` fields (or omitted `url`, which defaults to the object key) resolve against the directory of `manifest_url`. Path traversal segments (`..`) and leading `/` are rejected.

---

## Platform and Shutdown Notes

- **Windows reload behavior**: Windows blocks replacing an actively memory-mapped file in place. Write updated snapshots to versioned filenames inside `snapshot_dir` (for example `graph-v2.rgraph`) and pass `{"path": "graph-v2.rgraph"}` to `POST /admin/reload`.
- **Graceful shutdown**: `rgraphd` handles `Ctrl+C` (`SIGINT`) on all platforms and `SIGTERM` on Unix, returning `503` on `/readyz`, cancelling running jobs, and flushing the jobs I/O thread before exiting.
