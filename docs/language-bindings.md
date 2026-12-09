# Language Bindings

All bindings execute queries through `rgraph_core::engine::QueryEngine`, providing identical search results, predicate pushdown, temporal traversal, hop templates, and `DeltaOverlay` semantics across languages.

## Binding Matrix

| Binding | Location | Transport / Runtime | Deps Beyond `rgraph-core` | Cancellation |
|---|---|---|---|---|
| **Rust** | `crates/rgraph-core` | Native crate | Optional `memmap2` (`0` on `wasm32`) | `CancelToken` |
| **C-ABI v1** | `crates/rgraph-ffi` | `cdylib` (`rgraph.h`, 39 symbols) | None | `RgraphCancelToken` |
| **Go SDK** | `bindings/go` | Windows `CGO_ENABLED=0` (`NewLazyDLL`), Unix `cgo` `dlopen` | Go stdlib (`go 1.22+`) | `context.Context` |
| **Python** | `crates/rgraph-py` | PyO3 (`abi3-py39`) + Maturin, GIL released | `pyo3` | GIL-free execution |
| **WebAssembly** | `crates/rgraph-wasm` | `wasm-bindgen` (`wasm32-unknown-unknown`) | `wasm-bindgen` | Client-side buffer |

Always pass verified open flags (`verify = true` / `1`) when loading snapshots from untrusted or remote sources.

## Feature Parity Across Surfaces

| Capability | Core (`rgraph-core`) | CLI (`rgraph`) | HTTP (`rgraphd`) | Web Explorer | MCP (`rgraph-mcp` / `/mcp`) | C-ABI (`rgraph-ffi`) | Go (`bindings/go`) | Python (`rgraph-py`) | WASM (`rgraph-wasm`) |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| Pair / Yen's *k*-shortest | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes |
| Shortest / Pattern enumeration | Yes | Yes | Yes | Yes | No | Yes | Yes | Yes | Yes |
| Induced `expand` / `reach` / `meet` | Yes | Yes | Yes | Yes | `expand`, `meet` | Yes | Yes | Yes | Yes |
| `cycles` / `ppr` / `components` | Yes | Yes | Yes | Yes | `cycles`, `ppr` | Yes | Yes | Yes | Yes |
| Entity search (`find` / `node`) | Yes | Yes | Yes | Yes | `find_entities` | Yes | Yes | Yes | Yes |
| Hot-column pushdown (`ts`/`amount`/`code`/`score`/`named`) | Yes | Yes | `ts`, `amount`, `named` | `ts`, `amount` | `ts`, `amount`, `named` | Yes | Yes | Yes | Yes |
| `TemporalBounds` & `HopTemplate` | Yes | Yes | Yes | No `minGap` | Yes | Yes | Yes | Yes | Yes |
| Live CDC `DeltaOverlay` | Yes | No | `/admin/delta` | Live reads | Live reads | Yes | Yes | Yes | Yes |
| `RGRAPH01` (header checksum, named cols, `LabelIndex`) | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes |
| Disk-spilling external build | Yes | `--external` | No | No | No | No | No | No | No |
| Multi-dataset, ACLs, R2 Sync | No | No | `/v1/graphs`, `/admin/sync` | Dataset switcher | `dataset` + ACL | No | No | No | R2 `fetch` |
| Exports / Interop | DOT, Mermaid | DOT, Mermaid | OpenAPI, JSON | DOT, Mermaid | JSON, Mermaid | JSON | Go structs | Arrow, NumPy, NX, Mermaid | JSON |

---

## 1. Rust (`rgraph-core`)

```toml
[dependencies]
rgraph-core = "0.1.3"
# Zero-dependency buffer mode:
# rgraph-core = { version = "0.1.3", default-features = false }
```

```rust
use rgraph_core::hot_cols::EdgePredicate;
use rgraph_core::pack::open_snapshot_verified;
use rgraph_core::query::PairQuery;
use rgraph_core::search::Searcher;
use rgraph_core::temporal::{HopTemplate, TemporalBounds};

let snap = open_snapshot_verified("mygraph.rgraph", true)?;
snap.warm();

let alice = snap.resolve_ref("Person:p_alice").expect("alice");
let acc2 = snap.resolve_ref("Account:acc_2002").expect("acc_2002");

let pred = EdgePredicate::new().with_min_ts(1_700_000_000).with_min_amount(1000.0);
let temporal = TemporalBounds::monotonic().with_max_gap(86_400);
let template = HopTemplate::parse(&snap.schema, "HAS_ACCOUNT:Account,TRANSFERS_TO:Account")?;

let view = snap.view_profile("default").unwrap().with_filter(pred);
let mut searcher = Searcher::new(snap.graph.node_count());
let (best, _stats) = PairQuery::new(alice, acc2)
    .max_hops(4)
    .cost_cap(20.0)
    .temporal(temporal)
    .hop_template(&template)
    .run(&mut searcher, view);
```

Query builders (`PairQuery`, `YenQuery`, `EnumerateQuery`, `ExpandQuery`, `ReachQuery`, `MeetQuery`, `CyclesQuery`, `PprQuery`) are marked `#[must_use]`. Custom domain rules implement `HopFilter` and `PathFilter` (see `crates/rgraph-core/examples/custom_filter.rs`).

---

## 2. C-ABI (`rgraph-ffi`)

Build with `cargo build --release -p rgraph-ffi` (`rgraph_ffi.dll` / `librgraph_ffi.so` / `librgraph_ffi.dylib`). Header: `crates/rgraph-ffi/include/rgraph.h` (`RGRAPH_ABI_VERSION == 1`).

Static safety and ownership rules:
- `rgraph.h` annotates allocation and fallible APIs with `RGRAPH_WARN_UNUSED` (`__attribute__((warn_unused_result))` / `_Check_return_`), defines the `RgraphVerifyMode` enum (`RGRAPH_VERIFY_MODE_STRUCTURAL`, `RGRAPH_VERIFY_MODE_FULL`, `RGRAPH_VERIFY_MODE_HEADER_ONLY`, mirroring the `RGRAPH_VERIFY_*` constants), and documents parameter nullability and ownership contracts on every export.
- Free every non-`NULL` JSON `char*` with `rgraph_free_string(ptr)` (never C `free()`).
- Read error strings on the same thread via `rgraph_last_error()` whenever a function returns `NULL` or `-1` (do not free the returned borrowed pointer).
- `RgraphSnapshot*` is safe for concurrent read and delta calls (holds an internal `RwLock<Arc<DeltaOverlay>>`); do not close it while calls are active.
- `RgraphSearcher*` is NOT thread-safe; keep one per worker thread or pool arenas.
- `RgraphCancelToken*` (`rgraph_cancel_trigger`) is lock-free and thread-safe from any thread.

---

## 3. Go SDK (`github.com/unbatch/rgraph/bindings/go`)

```go
snap, err := rgraph.OpenSnapshot("mygraph.rgraph", true)
if err != nil {
    log.Fatal(err)
}
defer snap.Close()
_ = snap.Warm()

alice, _, _ := snap.ResolveRef("Person:p_alice")
carol, _, _ := snap.ResolveRef("Person:p_carol")

ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
defer cancel()

maxHops, costCap := uint8(6), 20.0
res, err := snap.Pair(ctx, alice, carol, &rgraph.QueryOptions{
    Profile:      "default",
    MaxHops:      &maxHops,
    CostCap:      &costCap,
    IncludeAttrs: true,
})
```

- Pools `RgraphSearcher` handles in a bounded channel pool (`maxSearchers`, default `min(GOMAXPROCS, 8)`), calls `rgraph_searcher_release(sc)` in `defer` after every query so paged dense memory is reclaimed immediately, supports `OpenSnapshotWithOptions` (`VerifyMode` with `VerifyMode.String()`, `MaxDenseBytes`, `MaxSearchers`), and binds `context.Context` cancellation to `rgraph_cancel_trigger`.
- Provides semantic type aliases (`Direction`, `HotColScope`, `HotColType`, `Attrs`), typed named-predicate constructors (`NamedI64Range`, `NamedU32Range`, `NamedU32In`, `NamedF32Range`, `NamedF64Range`), and `Node`/`Edge` attribute accessors (`AttrString`, `AttrInt`, `AttrFloat`, `AttrBool`).
- On `QueryOptions`, named hot-column filters use `NamedPredicates []NamedHotPredicate`; on `EdgePredicate`, the field is `Named []NamedHotPredicate`.
- Windows (`amd64`/`arm64`) runs with `CGO_ENABLED=0` via `syscall.NewLazyDLL`; Linux and macOS use `dlopen` under `CGO_ENABLED=1` (the C-ABI itself is also `purego`-compatible for external loaders).

---

## 4. Python (`rgraph-py`, `import rgraph`)

Install locally from `crates/rgraph-py` via `uv venv && uv pip install -e ".[dev]"` (or `maturin develop --release`). Lint and type-check with `uv run --no-sync ruff check` and `uv run --no-sync ty check`. Ships PEP 561 `py.typed`, strict Python 3.9+ `TypedDict`/`Literal`/`Protocol`/`@overload` definitions in `_types.py` (0 `Any` in the public API), and `_rgraph.pyi` stubs.

```python
import rgraph

snap = rgraph.Snapshot.open("mygraph.rgraph", verify=True)
res = snap.pair(
    "Person:p_alice",
    "Account:acc_2002",
    max_hops=4,
    predicate=rgraph.EdgePredicate(min_ts=1700000000, min_amount=1000.0),
    temporal=rgraph.TemporalBounds(monotonic=True, max_gap=86400),
    hop_template="HAS_ACCOUNT:Account,TRANSFERS_TO:Account",
    include_attrs=True,
)
dg = rgraph.to_networkx(res)       # pass multi=True for MultiDiGraph
mermaid = rgraph.to_mermaid(res)
```

Key notes:
- `Snapshot.open(path, verify_mode="structural", max_dense_bytes=None)` supports `"full"`, `"structural"`, and `"header_only"` plus `warm_hybrid()` and `clear_searchers()`. Pooled `Searcher` leases call `release()` on drop (`MAX_POOLED_SEARCHERS = 8`) so dense pages never accumulate across burst queries.
- `rgraph.from_arrow(nodes, edges)` accepts PyArrow `Table`/`RecordBatch`, Polars/Pandas `DataFrame`, Arrow C Stream producers, or column dicts, auto-detecting hot columns and coercing `datetime`/`date`/`NaN`.
- `rgraph.to_numpy(res)` converts `reach`, `ppr`, and `components` outputs to NumPy arrays.
- Named hot-column filters on `EdgePredicate` use the field `named=[NamedHotPredicate(...)]`.
- Full chronological `TemporalBounds` (`monotonic`, `min_gap`, `max_gap`) and `HopTemplate` apply to `pair` and `yens`; on other methods, `temporal` accepts `[min_ts, max_ts]` windows only.

---

## 5. WebAssembly (`rgraph-wasm`)

Build with `wasm-pack build crates/rgraph-wasm --release --target web --out-dir demo/pkg`.

- Top-level `version()` plus 31 `WasmSnapshot` methods (`fromBytes`, `nodeCount`, `edgeCount` as `BigInt`, `infoJson`, `schemaJson`, `resolveRef -> number | undefined`, `nodeJson`, `searchNodesJson`, `applyDeltaJson`, `deltaStatsJson`, `clearDelta`, 10 positional `*Json`, and 10 `*WithOptsJson`). Errors throw standard JS `Error` (`JsError`).
- Emits full TypeScript `.d.ts` definitions via `#[wasm_bindgen(typescript_custom_section)]`, branding every JSON payload with `JsonString<T>` interfaces (`PairResult`, `Schema`, `SnapshotInfo`, `DeltaMutation`, `QueryOptions`, etc.) and `unchecked_optional_param_type` annotations for optional arguments.
- `crates/rgraph-wasm/demo/index.html` fetches `.rgraph` / `.rgraph.gz` straight from Cloudflare R2 or local files, detects gzip magic bytes (`0x1f 0x8b`), decompresses via `DecompressionStream("gzip")`, and opens with `verify = true`.

---

## `DeltaOverlay` JSON Schema Across Surfaces

| Surface | Top-Level Node Patch Key | Edge Type Key |
|---|---|---|
| HTTP `POST /admin/delta` (`rgraphd`) | `patchNodeAttrs` (strict) | `type` (strict) |
| FFI, Go, Python dicts, WASM (`QueryEngine`) | `patchNodes` or `patch_nodes` | `edgeType`, `edge_type`, or `type` |
