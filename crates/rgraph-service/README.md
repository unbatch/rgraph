# `rgraph-service` (`rgraphd` & `rgraph-mcp`)

Multi-snapshot HTTP/1.1 graph service, embedded zero-CDN **Web Graph Explorer**, built-in R2/S3 `manifest.json` sync puller, CDC `DeltaOverlay` admin API, and native **Model Context Protocol (MCP)** server over `rgraph-core`.

## Binaries

- **`rgraphd`** — resident HTTP/1.1 service serving one or more `RGRAPH01` snapshots (`/v1/graphs/{dataset}/...`), embedded Web Graph Explorer (`GET /`), OpenAPI 3.1 (`GET /openapi.json`), Prometheus `/metrics`, split sparse/dense arena pools, persistent async `/jobs/cross`, `/admin/reload`, `/admin/delta`, `/admin/sync`, and Streamable HTTP MCP (`POST /mcp`).
- **`rgraph-mcp`** — standalone newline-delimited JSON-RPC 2.0 **stdio MCP server** (`2025-03-26`) exposing 8 bounded GraphRAG tools for Claude Desktop, Cursor, and custom LLM agents.

## Build

```bash
cargo build --release -p rgraph-service
```

## Quickstart

```bash
# 1. Single-snapshot zero-config local server + Web Graph Explorer at http://127.0.0.1:8080/
./target/release/rgraphd --snapshot demo.rgraph --bind 127.0.0.1:8080 --allow-anonymous --cors "*"

# 2. Multi-dataset serving (/v1/graphs/icij/..., /v1/graphs/ted/...)
./target/release/rgraphd --graph icij=icij.rgraph --graph ted=ted.rgraph --allow-anonymous

# 3. Production TOML config (Bearer tokens, dataset ACLs, memory plan, R2 sync)
./target/release/rgraphd examples/rgraphd.toml

# 4. Standalone stdio MCP server
./target/release/rgraph-mcp --snapshot demo.rgraph --max-nodes 50 --max-paths 10
```

## Full Documentation

See [`docs/service.md`](https://github.com/unbatch/rgraph/blob/main/docs/service.md) for the complete reference covering:
- All `rgraphd` CLI flags, environment variables, and `rgraphd.toml` schema
- Multi-dataset `/v1/graphs/{dataset}/...` routing and per-client `allowed_graphs` ACLs
- `/admin/delta` CDC mutations and `/admin/sync` SSRF / `file://` / SHA-256 security controls
- `POST /mcp` & `rgraph-mcp` configuration and bounded `McpLimits`
- Docker / Compose deployment and container RAM sizing
