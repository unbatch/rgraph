# `rgraph-ffi` (Flat C-ABI v1)

Flat, callback-free C-ABI (`cdylib` + `rlib`, 39 exported symbols, `RGRAPH_ABI_VERSION == 1`) over `rgraph-core` for C/C++, Go (`syscall.NewLazyDLL` / `cgo` / `purego`), and other dynamic FFI loaders.

Depends only on `rgraph-core` (`memmap2`). Header: [`include/rgraph.h`](include/rgraph.h).

## Build

```bash
cargo build --release -p rgraph-ffi
# Output:
#   Windows : target/release/rgraph_ffi.dll
#   Linux   : target/release/librgraph_ffi.so
#   macOS   : target/release/librgraph_ffi.dylib
```

## Quick Example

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

## Ownership, Errors, and Thread Safety

Only opaque pointers (`RgraphSnapshot*`, `RgraphSearcher*`, `RgraphCancelToken*`), integers, and UTF-8 JSON strings cross the ABI boundary (no structs by value, no float register args, no callbacks).

- **JSON strings**: free every non-`NULL` `char*` returned by `rgraph_*_json` via `rgraph_free_string(ptr)` (never C `free()`).
- **Handles**: close with `rgraph_snapshot_close`, `rgraph_searcher_free`, and `rgraph_cancel_free`. Always pass `verify = 1` to `rgraph_snapshot_open` / `rgraph_snapshot_open_bytes` for untrusted snapshots.
- **Errors**: on `NULL` or `-1` returns (including `rgraph_snapshot_resolve_ref` and `rgraph_snapshot_delta_clear`), call `rgraph_last_error()` on the same thread. Do not free the returned borrowed pointer.
- **`RgraphSnapshot`**: safe for concurrent read and delta calls across threads (`RwLock<Arc<DeltaOverlay>>`); do not close while calls are active.
- **`RgraphSearcher`**: mutable arena, not thread-safe for concurrent sharing (keep one per worker thread or in a bounded pool, and call `rgraph_searcher_release()` / `rgraph_searcher_set_max_dense_bytes()` to cap and reclaim paged dense memory).
- **`RgraphCancelToken`**: `rgraph_cancel_trigger` is atomic, lock-free, and safe from any thread.

## Live CDC `DeltaOverlay`

- `rgraph_snapshot_delta_apply_json(snap, delta_json)`: applies `{ "addEdges": [...], "deleteEdges": [...], "patchNodes": [...] }` and returns delta stats JSON.
- `rgraph_snapshot_delta_stats_json(snap)`: returns current delta statistics JSON.
- `rgraph_snapshot_delta_clear(snap)`: clears active delta mutations (`0` on success, `-1` on error).

> **Schema note:** `delta_json` uses `patchNodes` (or `patch_nodes`) at top level and accepts `edgeType`, `edge_type`, or `type` on edge items, unlike HTTP `POST /admin/delta` which requires `patchNodeAttrs` and `type`.

## `opts_json` Reference

Accepted (nullable) by `rgraph_pair_json`, `rgraph_yens_json`, `rgraph_shortest_json`, `rgraph_pattern_json`, `rgraph_expand_json`, `rgraph_reach_json`, `rgraph_meet_json`, `rgraph_cycles_json`, `rgraph_ppr_json`, and `rgraph_components_json`:

| Key | Type | Description |
|---|---|---|
| `profile` | `string` | Embedded schema profile (default `"default"`) |
| `direction` | `string` | `"undirected"`, `"outgoing"`, `"incoming"`, `"schema"`, `"schema_reverse"` |
| `maxHops` / `minHops` | `u8` | Hop count bounds |
| `costCap` | `f64` | Maximum path cost |
| `limit` / `maxCandidates` / `budget` | `usize` / `u64` | Result limit, Yen candidate pool cap, pattern relaxation budget |
| `usePotential` / `includeAttrs` | `bool` | Toggle reverse A* potential / hydrate node and edge attributes |
| `hubThreshold` / `hubDegree` | `u32` | Intermediate hub degree cap |
| `allowedTypes` / `edgeTypes` | `u64` / `string[]` | Edge-type mask or name filter |
| `allowedLabels` / `excludeLabels` | `string[]` | Node-label allow/deny filter |
| `minSeeds` | `usize` | Minimum reaching seeds for `meet` |
| `alpha` / `eps` / `maxPushes` | `f64` / `f64` / `usize` | Local Push PPR parameters |
| `minTs` / `maxTs` / `minAmount` / `maxAmount` | `i64` / `f64` | Built-in hot CSR edge bounds |
| `allowedNodeCodes` / `minNodeScore` / `maxNodeScore` | `u32[]` / `f32` | Built-in hot node filters |
| `namedPredicates` / `predicate` | `object[]` / `object` | Named hot-column filters (`{ "name", "scope", "type", "min", "max", "in" }`) or nested predicate object |
| `temporal` | `object` | `{ "monotonic", "minTs", "maxTs", "minGap", "maxGap" }` (flat `monotonic`, `minGap`, `maxGap` also accepted) |
| `hopTemplate` | `string \| object[]` | Compact spec (`"OWNS:Account,WIRE:*"`) or array of `{ "edgeTypes", "targetLabels" }` |

## Documentation

[Go SDK (`bindings/go`)](https://github.com/unbatch/rgraph/blob/main/bindings/go/README.md) · [Wiki: Language Bindings](https://github.com/unbatch/rgraph/wiki/Language-Bindings)
