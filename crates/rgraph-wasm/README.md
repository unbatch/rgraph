# `rgraph-wasm` (Browser WebAssembly Engine)

`rgraph-wasm` compiles `rgraph-core` (`--no-default-features`, zero third-party dependencies) to `wasm32-unknown-unknown` with `wasm-bindgen`. Static pages can fetch `.rgraph` or `.rgraph.gz` snapshots from Cloudflare R2 or local disk and run pathfinding, enumeration, expansion, AML analytics, and connected components entirely client-side.

## Build

```bash
rustup target add wasm32-unknown-unknown
cargo install wasm-pack
cargo check --locked --target wasm32-unknown-unknown -p rgraph-wasm

# Build browser ES module bundle into demo/pkg/
wasm-pack build crates/rgraph-wasm --release --target web --out-dir demo/pkg
```

## Run the Static Browser Demo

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

2. Serve `crates/rgraph-wasm/demo/` from any static HTTP server (or Cloudflare Pages with CORS enabled on your R2 bucket):

```bash
python -m http.server 8088 --directory crates/rgraph-wasm/demo
```

3. Open `http://127.0.0.1:8088`, enter an R2 `.rgraph.gz` URL (or pick a local `.rgraph` / `.rgraph.gz` file). The demo detects gzip magic bytes (`0x1f 0x8b`), decompresses via `DecompressionStream("gzip")`, and opens the buffer with `WasmSnapshot.fromBytes(bytes, true)` so checksums and invariants are verified.

## Exported API (`WasmSnapshot`)

- **Metadata and lookup**: top-level `version()`, plus `WasmSnapshot` methods `fromBytes(bytes, verify)`, `nodeCount()`, `edgeCount()` (returns `BigInt`), `infoJson()`, `schemaJson()`, `resolveRef(spec)` (returns `number | undefined`), `nodeJson(nodeId, includeAttrs)`, and `searchNodesJson(query, label, limit, sortByDegree, includeAttrs)`. Errors throw JavaScript `Error` objects (`JsError`).
- **Query methods**: positional `pairJson`, `yensJson`, `shortestJson`, `patternJson`, `expandJson`, `reachJson`, `meetJson`, `cyclesJson`, `pprJson`, `componentsJson`, plus `*WithOptsJson` variants accepting full JSON `QuerySpec` options (`predicate`, `namedPredicates`, `temporal`, `hopTemplate`, `direction`, `edgeTypes`, `allowedLabels`, `excludeLabels`, `hubThreshold`, `includeAttrs`). (Note: `demo/index.html` exposes 10 quick operations in its dropdown; all 31 `WasmSnapshot` methods are available from JS.)
- **Live browser CDC `DeltaOverlay`**: `applyDeltaJson(mutationJson)`, `deltaStatsJson()`, and `clearDelta()`. Pass `{ "addEdges": [...], "deleteEdges": [...], "patchNodes": [...] }` (top-level key is `patchNodes`, not HTTP `/admin/delta`'s `patchNodeAttrs`).
