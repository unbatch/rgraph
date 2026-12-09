# Getting Started

This guide covers building `rgraph` from source, running the bundled entity/transaction example, launching the embedded Web Graph Explorer, and booting via Docker Compose.

## Prerequisites

- **Rust**: `1.100+` (`edition = "2024"`, `rust-version = "1.100"`).
- **Optional**: Python `3.9+` (for `rgraph-py` and dataset ETL scripts), Go `1.22+` (for `bindings/go`), `wasm-pack` + `wasm32-unknown-unknown` target (for `rgraph-wasm`), Docker (for containerized deployment).

## 1. Build Binaries

```bash
git clone https://github.com/unbatch/rgraph.git
cd rgraph

# CLI binary (rgraph-core + memmap2 + flate2)
cargo build --release -p rgraph-cli

# CLI with optional Apache Parquet streaming importer
cargo build --release -p rgraph-cli --features parquet

# HTTP service (rgraphd), Web Explorer, and stdio MCP server (rgraph-mcp)
cargo build --release -p rgraph-service

# Flat C-ABI shared library (rgraph_ffi.dll / librgraph_ffi.so / librgraph_ffi.dylib)
cargo build --release -p rgraph-ffi
```

## 2. Import and Query the Bundled Example

The `examples/` directory ships 8 entities (`Person`, `Organization`, `Account`, `Address`, `Device`), 9 edges with Unix timestamps and monetary amounts, and a declarative `schema.toml`.

```bash
# Build a verified RGRAPH01 snapshot
./target/release/rgraph import \
  --nodes examples/nodes.csv \
  --edges examples/edges.csv \
  --schema examples/schema.toml \
  --string-cols country,currency \
  --skip-dangling --dedup-nodes \
  --out mygraph.rgraph

# Verify header/directory checksum, parallel CRC32C section checksums, and CSR invariants
./target/release/rgraph inspect mygraph.rgraph --verify

# Chronological + amount pushdown + hop-typed path query
# Matches: Person:p_alice -[HAS_ACCOUNT]-> Account:acc_1001 -[TRANSFERS_TO]-> Account:acc_2002
./target/release/rgraph path mygraph.rgraph Person:p_alice Account:acc_2002 \
  --min-ts 1700000000 \
  --min-amount 1000 \
  --monotonic \
  --max-gap 86400 \
  --hop-template "HAS_ACCOUNT:Account,TRANSFERS_TO:Account" \
  --attrs

# Multi-seed bridge discovery between Alice and Bob
./target/release/rgraph meet mygraph.rgraph \
  --seeds "Person:p_alice,Person:p_bob" \
  --min-seeds 2 --max-hops 3
```

## 3. Launch the Embedded Web Graph Explorer

Serve `mygraph.rgraph` (or a synthetic 50k-node snapshot) with zero config files:

```bash
./target/release/rgraph generate --nodes 50000 --avg-degree 12 --out demo.rgraph
./target/release/rgraphd --snapshot demo.rgraph --bind 127.0.0.1:8080 --allow-anonymous --cors "*"
```

Open `http://127.0.0.1:8080/` in a browser. The Web Explorer ships embedded inside `rgraphd` with no external CDN assets and supports entity search, all 10 query modes, edge-type and label filter chips, hot timestamp/amount filters, dataset switching, URL hash sharing, dark/light themes, and 1-click DOT/Mermaid export.

Test the JSON API with `curl`:

```bash
curl -s http://127.0.0.1:8080/paths/pair \
  -H 'Content-Type: application/json' \
  -d '{"source":"#5","target":"#120","maxHops":6,"costCap":18.0,"includeAttrs":true}'
```

## 4. Docker Compose Quickstart

```bash
# Auto-generates a 5,000-node demo snapshot when no snapshot file exists
docker compose up --build
```

To boot Docker directly against a hosted Cloudflare R2 snapshot:

```bash
RGRAPH_SNAPSHOT_URL="https://data.unbatch.dev/rgraph/cc-2026-domain/latest/cc-2026-domain.rgraph.gz" \
RGRAPH_SNAPSHOT_SHA256="1c75f4556fcd6e46178326be32e6ecb64ae83c321b23230050b3293d626f6b51" \
docker compose up --build
```

Next steps: read [Ingestion & CLI Reference](ingestion-and-cli-reference.md) to model your own schema, or [HTTP Service & MCP](service.md) to configure Bearer auth, ACLs, and LLM agent tools.
