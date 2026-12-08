# `rgraph-ffi` (Flat `purego`-Ready C-ABI v1)

Flat, callback-free C-ABI (`cdylib` + `rlib`) over `rgraph-core` for C/C++, Go (`syscall.NewLazyDLL` / `cgo` / `purego`), and any dynamic FFI loader.

- **Header**: [`include/rgraph.h`](include/rgraph.h) (`RGRAPH_ABI_VERSION == 1`)
- **Zero extra dependencies**: depends strictly on `rgraph-core` (`memmap2`-only).

## Build

```bash
cargo build --release -p rgraph-ffi
# Produces:
#   Windows : target/release/rgraph_ffi.dll
#   Linux   : target/release/librgraph_ffi.so
#   macOS   : target/release/librgraph_ffi.dylib
```

## ABI Design & Memory Ownership

- Only opaque pointers (`RgraphSnapshot*`, `RgraphSearcher*`, `RgraphCancelToken*`), integers, and UTF-8 JSON strings cross the FFI boundary (zero structs by value, zero floating-point register arguments, zero Rust-to-caller callbacks).
- **String ownership**: every non-`NULL` `char*` returned by `rgraph_*_json` is heap-allocated by Rust and **MUST** be freed via `rgraph_free_string(ptr)` (never `free()`).
- **Handle ownership**:
  - `rgraph_snapshot_open(path, verify)` / `rgraph_snapshot_open_bytes(data, len, verify)` -> release with `rgraph_snapshot_close(snap)`. Always pass `verify = 1` for untrusted snapshots.
  - `rgraph_searcher_new(node_count)` -> release with `rgraph_searcher_free(searcher)`.
  - `rgraph_cancel_new()` -> release with `rgraph_cancel_free(cancel)`.
- **Error handling (`rgraph_last_error`)**: whenever a function returns `NULL` (or `-1` for `rgraph_snapshot_resolve_ref` when an error occurs), call `rgraph_last_error()` on the **same thread** to read the thread-local UTF-8 error message (borrowed pointer valid until the next FFI call on that thread; do **not** pass it to `rgraph_free_string`).

## Thread Safety

- **`RgraphSnapshot`**: immutable and **thread-safe** for concurrent read-only queries across threads once opened (do not call `rgraph_snapshot_close` while queries are in flight).
- **`RgraphSearcher`**: mutable reusable search arena — **NOT thread-safe** for concurrent sharing. Keep one arena per worker thread or pool arenas (e.g., Go `sync.Pool`).
- **`RgraphCancelToken`**: `rgraph_cancel_trigger(cancel)` uses an atomic flag and is **lock-free and thread-safe** to invoke from any thread while a query is executing.

## `opts_json` Schema

All query functions (`rgraph_pair_json`, `rgraph_yens_json`, `rgraph_shortest_json`, `rgraph_pattern_json`, `rgraph_expand_json`, `rgraph_reach_json`, `rgraph_meet_json`, `rgraph_cycles_json`, `rgraph_ppr_json`, `rgraph_components_json`) accept a nullable UTF-8 JSON object (`opts_json`) with camelCase fields:

| Key | Type | Description |
|---|---|---|
| `profile` | `string` | Embedded schema profile name (default `"default"`) |
| `direction` | `string` | `"undirected"`, `"outgoing"`, `"incoming"`, `"schema"`, `"schema_reverse"` |
| `maxHops` / `minHops` | `u8` | Hop count bounds |
| `costCap` | `f64` | Maximum path cost ceiling |
| `limit` | `usize` | Result count limit |
| `maxCandidates` | `usize` | Candidate pool cap for Yen's algorithm |
| `budget` | `u64` | Relaxation budget for `pattern` enumeration |
| `usePotential` | `bool` | Enable/disable reverse A* potential |
| `includeAttrs` | `bool` | Hydrate node & edge attributes in JSON output |
| `hubThreshold` | `u32` | Degree cap for intermediate hub nodes |
| `allowedTypes` | `u64` | Edge-type bitmask override |
| `edgeTypes` | `string[]` | Edge-type name filter |
| `allowedLabels` / `excludeLabels` | `string[]` | Node-label allow/deny filter |
| `minSeeds` | `usize` | Minimum reaching seeds for `meet` |
| `alpha` / `eps` / `maxPushes` | `f64` / `f64` / `usize` | Local Push PPR parameters |
| `minTs` / `maxTs` | `i64` | Hot CSR edge timestamp predicate bounds |
| `minAmount` / `maxAmount` | `f64` | Hot CSR edge amount predicate bounds |
| `allowedNodeCodes` | `u32[]` | Hot node category/jurisdiction code allowlist |
| `minNodeScore` / `maxNodeScore` | `f32` | Hot node risk/relevance score bounds |
| `namedPredicates` | `object[]` | Extensible `RGRAPH01` named hot-column filters (`{ "name", "scope", "type", "min", "max", "in" }`) |
| `predicate` | `object` | Optional nested predicate object containing any hot-column bounds above |
| `temporal` | `object` | `{ "monotonic": bool, "minTs": i64, "maxTs": i64, "minGap": i64, "maxGap": i64 }` |
| `hopTemplate` | `string \| object[]` | Compact stage spec (`"OWNS:Account,WIRE:*"`) or array of `{ "edgeTypes": [...], "targetLabels": [...] }` |

## Live CDC `DeltaOverlay` Symbols

`RgraphSnapshot` supports thread-safe in-memory CDC overlays via 3 additional C-ABI symbols (32 total symbols, 100% backward-compatible with v1):

- `rgraph_snapshot_delta_apply_json(snap, delta_json)` — transactionally apply `{ "addEdges": [...], "deleteEdges": [...], "patchNodes": [...] }` and return updated delta stats JSON.
- `rgraph_snapshot_delta_stats_json(snap)` — return current delta statistics JSON.
- `rgraph_snapshot_delta_clear(snap)` — clear all live delta mutations.

## Minimal C Example

```c
#include <stdio.h>
#include "rgraph.h"

int main(void) {
    RgraphSnapshot *snap = rgraph_snapshot_open("mygraph.rgraph", 1);
    if (!snap) {
        fprintf(stderr, "open failed: %s\n", rgraph_last_error());
        return 1;
    }
    rgraph_snapshot_warm(snap);

    int64_t src = rgraph_snapshot_resolve_ref(snap, "Person:p_alice");
    int64_t dst = rgraph_snapshot_resolve_ref(snap, "Account:acc_2002");
    RgraphSearcher *sc = rgraph_searcher_new(rgraph_snapshot_node_count(snap));

    const char *opts = "{\"maxHops\":4,\"minTs\":1700000000,\"minAmount\":1000,\"includeAttrs\":true}";
    char *json = rgraph_pair_json(snap, sc, (uint32_t)src, (uint32_t)dst, opts, NULL);
    if (json) {
        puts(json);
        rgraph_free_string(json);
    }

    rgraph_searcher_free(sc);
    rgraph_snapshot_close(snap);
    return 0;
}
```

For an idiomatic Go wrapper over this C-ABI, see [`bindings/go/README.md`](https://github.com/unbatch/rgraph/blob/main/bindings/go/README.md).
