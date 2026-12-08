# `rgraph-service` (`rgraphd` and `rgraph-mcp`)

Multi-dataset HTTP/1.1 graph daemon, embedded Web Graph Explorer, R2/S3 `manifest.json` sync puller, CDC `DeltaOverlay` admin API, and Model Context Protocol (MCP) server built on `rgraph-core`.

## Build

```bash
cargo build --release -p rgraph-service
```

Produces two binaries:
- **`rgraphd`**: HTTP/1.1 service (`/v1/graphs/{dataset}/...`), embedded Web Graph Explorer (`GET /`), OpenAPI 3.1, Prometheus `/metrics`, split sparse/dense arena pools, async `/jobs/cross`, `/admin/{reload,delta,sync}`, and Streamable HTTP MCP (`POST /mcp`).
- **`rgraph-mcp`**: standalone stdio JSON-RPC 2.0 MCP server (`2025-03-26`, compatible with `2024-11-05`) exposing 8 bounded GraphRAG tools.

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

[HTTP Service & MCP Guide](https://github.com/unbatch/rgraph/blob/main/docs/service.md) · [Wiki: HTTP Service & MCP](https://github.com/unbatch/rgraph/wiki/HTTP-Service-and-MCP) · [Example `rgraphd.toml`](https://github.com/unbatch/rgraph/blob/main/examples/rgraphd.toml)
