# `rgraph-wasm` — Zero-Server Browser Graph Engine

`rgraph-wasm` compiles `rgraph-core` (`--no-default-features`, zero third-party dependencies) to `wasm32-unknown-unknown` with `wasm-bindgen`, letting static web pages load `.rgraph` or `.rgraph.gz` snapshots straight from Cloudflare R2 (or local files) and run sub-millisecond shortest-path, Yen, enumerate, expand, reach, meet, cycles, PPR, and connected-components queries completely client-side.

## Build the WASM Package

```bash
rustup target add wasm32-unknown-unknown
cargo install wasm-pack
cargo check --locked --target wasm32-unknown-unknown -p rgraph-wasm

# Produce optimized release browser ES module bundle into demo/pkg/:
wasm-pack build crates/rgraph-wasm --release --target web --out-dir demo/pkg
```

## Run the Zero-Server Cloudflare R2 Demo Locally

1. Generate a sample gzipped snapshot:

**Linux / macOS:**

```bash
cargo run --release -p rgraph-cli -- import \
  --nodes examples/nodes.csv \
  --edges examples/edges.csv \
  --schema examples/schema.toml \
  --out demo.rgraph
gzip -c demo.rgraph > crates/rgraph-wasm/demo/demo.rgraph.gz
```

**Windows (PowerShell):**

```powershell
cargo run --release -p rgraph-cli -- import `
  --nodes examples/nodes.csv `
  --edges examples/edges.csv `
  --schema examples/schema.toml `
  --out demo.rgraph

$inStream  = [System.IO.File]::OpenRead((Resolve-Path demo.rgraph))
$outStream = [System.IO.File]::Create((Join-Path (Get-Location) "crates\rgraph-wasm\demo\demo.rgraph.gz"))
$gzip      = New-Object System.IO.Compression.GzipStream($outStream, [System.IO.Compression.CompressionMode]::Compress)
$inStream.CopyTo($gzip)
$gzip.Dispose(); $outStream.Dispose(); $inStream.Dispose()
```

2. Serve `crates/rgraph-wasm/demo/` from any static HTTP server (or Cloudflare Pages + R2 with CORS enabled on the R2 bucket):

```bash
python -m http.server 8088 --directory crates/rgraph-wasm/demo
```

3. Open `http://127.0.0.1:8088`, paste your R2 `.rgraph.gz` URL (or pick a local `.rgraph.gz` file), and the browser fetches + decompresses via `DecompressionStream("gzip")` directly into `WasmSnapshot.fromBytes(bytes, true)` (always verifying `RGRAPH01` checksums & structure for untrusted remote snapshots).

## Full Query & CDC API (`QueryEngine`)

- **Snapshot metadata & lookup**: `version()`, `nodeCount()`, `edgeCount()`, `infoJson()`, `schemaJson()`, `resolveRef(spec) -> number | undefined`, `nodeJson(nodeId, includeAttrs)`, and `searchNodesJson(query, label, limit, sortByDegree, includeAttrs)`. Errors throw standard JavaScript `Error` objects (`JsError`).
- **Positional & options-object query methods**: `pairJson`, `yensJson`, `shortestJson`, `patternJson`, `expandJson`, `reachJson`, `meetJson`, `cyclesJson`, `pprJson`, `componentsJson`, plus `*WithOptsJson` variants accepting full JSON `QuerySpec` options (`predicate`, `namedPredicates`, `temporal`, `hopTemplate`, `direction`, `edgeTypes`, `allowedLabels`, `excludeLabels`, `hubThreshold`, `includeAttrs`).
- **Live in-browser CDC `DeltaOverlay`**: `applyDeltaJson(mutationJson)`, `deltaStatsJson()`, and `clearDelta()`.
