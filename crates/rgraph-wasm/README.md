# `rgraph-wasm` (WebAssembly Browser Engine)

`rgraph-wasm` compiles `rgraph-core` (`--no-default-features`, zero third-party dependencies) to `wasm32-unknown-unknown` with `wasm-bindgen`. Static pages can load `.rgraph` or `.rgraph.gz` snapshots from Cloudflare R2 or local disk and run pathfinding, enumeration, expansion, analytics, and connected components entirely client-side.

## Build

```bash
rustup target add wasm32-unknown-unknown
cargo install wasm-pack
cargo check --locked --target wasm32-unknown-unknown -p rgraph-wasm

# Build browser ES module bundle into demo/pkg/
wasm-pack build crates/rgraph-wasm --release --target web --out-dir demo/pkg
```

## Quick Example

```js
import init, { WasmSnapshot } from "./pkg/rgraph_wasm.js";

await init();

const resp = await fetch("./demo.rgraph");
const bytes = new Uint8Array(await resp.arrayBuffer());

// Always pass verify = true for snapshots loaded from remote or untrusted storage
const snap = WasmSnapshot.fromBytes(bytes, true);
const alice = snap.resolveRef("Person:p_alice");
const acc2 = snap.resolveRef("Account:acc_2002");

const opts = JSON.stringify({
  maxHops: 4,
  minTs: 1700000000,
  minAmount: 1000,
  includeAttrs: true,
});
const result = JSON.parse(snap.pairWithOptsJson(alice, acc2, opts));
console.log(result);
```

## Exported API (`WasmSnapshot`)

| Group | Exports |
|---|---|
| Metadata & lookup | Top-level `version()`, `fromBytes(bytes, verify)`, `nodeCount()`, `edgeCount()` (`BigInt`), `infoJson()`, `schemaJson()`, `resolveRef(spec)` (`number \| undefined`), `nodeJson(id, includeAttrs)`, `searchNodesJson(query, label, limit, sortByDegree, includeAttrs)` |
| Queries | Positional `pairJson`, `yensJson`, `shortestJson`, `patternJson`, `expandJson`, `reachJson`, `meetJson`, `cyclesJson`, `pprJson`, `componentsJson`, plus `*WithOptsJson` variants accepting full `QuerySpec` JSON |
| Live CDC `DeltaOverlay` | `applyDeltaJson(mutationJson)`, `deltaStatsJson()`, `clearDelta()` (uses top-level `addEdges`, `deleteEdges`, `patchNodes`, not HTTP `/admin/delta`'s `patchNodeAttrs`) |
| HTTP Range partial reader | Top-level `maxRangeBytes()` (`16 MiB` default), `WasmRangeReader` (`initialHeaderRangeHeader`, `ingestHeaderProbeJson`, `ingestHeaderContinuationJson`, `headerJson`, `sectionRangeHeader`, `sectionSliceRangeHeader`, `ingestSchemaResponseJson`, `validateSectionResponse`, `validateSectionSliceResponse`, `nodeCsrOffsetRangeHeader`, `decodeNodeCsrArcPlanJson`, `decodeNodeNeighborsJson`) |

All errors throw standard JavaScript `Error` objects (`JsError`).

## Partial HTTP Range Inspection (Uncompressed `.rgraph` on R2/S3)

```js
import init, { WasmRangeReader } from "./pkg/rgraph_wasm.js";

await init();

const url = "https://data.example.com/large-graph.rgraph";
const reader = new WasmRangeReader(); // default 16 MiB cap (hard max 64 MiB)

async function fetchRange(rangeHeader) {
  const resp = await fetch(url, { headers: { Range: rangeHeader } });
  return {
    status: resp.status,
    contentRange: resp.headers.get("Content-Range"),
    contentEncoding: resp.headers.get("Content-Encoding"),
    bytes: new Uint8Array(await resp.arrayBuffer()),
  };
}

const probe = await fetchRange(reader.initialHeaderRangeHeader());
let step = JSON.parse(
  reader.ingestHeaderProbeJson(probe.status, probe.contentRange, probe.contentEncoding, probe.bytes),
);
while (step.status === "needMore") {
  const next = await fetchRange(step.rangeHeader);
  step = JSON.parse(
    reader.ingestHeaderContinuationJson(next.status, next.contentRange, next.contentEncoding, next.bytes),
  );
}
console.log("Verified remote RGRAPH01 header:", step.header);
```

## Local Browser Demo

1. Build a gzipped snapshot from `examples/`:

**Linux / macOS:**

```bash
cargo run --release -p rgraph-cli -- import \
  --nodes examples/nodes.csv --edges examples/edges.csv --schema examples/schema.toml \
  --out demo.rgraph
gzip -c demo.rgraph > crates/rgraph-wasm/demo/demo.rgraph.gz
```

**Windows (PowerShell):**

```powershell
cargo run --release -p rgraph-cli -- import `
  --nodes examples/nodes.csv --edges examples/edges.csv --schema examples/schema.toml `
  --out demo.rgraph
$in = [IO.File]::OpenRead((Resolve-Path demo.rgraph))
$out = [IO.File]::Create((Join-Path (Get-Location) "crates\rgraph-wasm\demo\demo.rgraph.gz"))
$gz = New-Object IO.Compression.GzipStream($out, [IO.Compression.CompressionMode]::Compress)
$in.CopyTo($gz); $gz.Dispose(); $out.Dispose(); $in.Dispose()
```

2. Serve `crates/rgraph-wasm/demo/` statically and open `http://127.0.0.1:8088`:

```bash
python -m http.server 8088 --directory crates/rgraph-wasm/demo
```

The demo accepts an R2 `.rgraph.gz` URL (with CORS enabled on the bucket) or a local file, checks gzip magic bytes (`0x1f 0x8b`), decompresses via `DecompressionStream("gzip")`, and opens via `WasmSnapshot.fromBytes(bytes, true)`. (`demo/index.html` exposes 10 quick operations in its UI dropdown; all 31 `WasmSnapshot` methods are available from JS.)

## Documentation

[Docs: Language Bindings](https://docs.unbatch.dev/rgraph/language-bindings/) · [Architecture](https://github.com/unbatch/rgraph/blob/main/docs/architecture.md)
