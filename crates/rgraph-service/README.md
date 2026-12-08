# `rgraph-service` (`rgraphd` and `rgraph-mcp`)

Multi-dataset HTTP/1.1 graph service, embedded Web Graph Explorer, R2/S3 `manifest.json` sync puller, CDC `DeltaOverlay` admin API, and Model Context Protocol (MCP) server built on `rgraph-core`.

## Binaries

- **`rgraphd`**: HTTP/1.1 service hosting one or more `RGRAPH01` snapshots (`/v1/graphs/{dataset}/...`), embedded Web Graph Explorer (`GET /`), OpenAPI 3.1 (`GET /openapi.json`), Prometheus `/metrics`, split sparse/dense arena pools, persistent async `/jobs/cross`, `/admin/reload`, `/admin/delta`, `/admin/sync`, and Streamable HTTP MCP (`POST /mcp`).
- **`rgraph-mcp`**: standalone newline-delimited JSON-RPC 2.0 stdio MCP server (`2025-03-26`, compatible with `2024-11-05`) exposing 8 bounded GraphRAG tools for Claude Desktop, Cursor, and IDE agents.

## Build

```bash
cargo build --release -p rgraph-service
```

## Quickstart

```bash
# 1. Single-snapshot local server + Web Graph Explorer at http://127.0.0.1:8080/
./target/release/rgraphd --snapshot demo.rgraph --bind 127.0.0.1:8080 --allow-anonymous --cors "*"

# 2. Multi-dataset serving (/v1/graphs/icij/..., /v1/graphs/ted/...)
./target/release/rgraphd --graph icij=icij.rgraph --graph ted=ted.rgraph --allow-anonymous

# 3. Production TOML config (Bearer tokens, dataset ACLs, memory plan, R2 sync)
./target/release/rgraphd examples/rgraphd.toml

# 4. Standalone stdio MCP server
./target/release/rgraph-mcp --snapshot demo.rgraph --max-nodes 50 --max-paths 10
```

## Documentation

See [`docs/service.md`](https://github.com/unbatch/rgraph/blob/main/docs/service.md) for the complete reference:
- `rgraphd` and `rgraph-mcp` CLI flags, environment variables, and `rgraphd.toml` keys
- Multi-dataset `/v1/graphs/{dataset}/...` routing and `allowed_graphs` ACLs
- `/admin/delta` CDC mutations and `/admin/sync` SSRF, redirect, and SHA-256 controls
- `POST /mcp` and `rgraph-mcp` setup and `McpLimits`
- Docker bootstrap and container RAM scaling
