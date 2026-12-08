# `rgraph` Go SDK (`github.com/unbatch/rgraph/bindings/go`)

Go bindings over `rgraph-ffi`'s flat C-ABI (`ABI v1`), using only the Go standard library (`go 1.22+`).

## Build & Platform Support

First build the native FFI library:

```bash
cargo build --release -p rgraph-ffi
```

| Platform | Loader | Notes |
|---|---|---|
| Windows (`amd64`, `arm64`) | `syscall.NewLazyDLL` (`CGO_ENABLED=0`) | Loads `rgraph_ffi.dll` with no C compiler |
| Linux / macOS | `dlopen` (`CGO_ENABLED=1`) | Loads `librgraph_ffi.so` / `librgraph_ffi.dylib`; [`rgraph.h`](../../crates/rgraph-ffi/include/rgraph.h) is also [`purego`](https://github.com/ebitengine/purego)-compatible for `CGO_ENABLED=0` callers |

## Quick Example

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	rgraph "github.com/unbatch/rgraph/bindings/go"
)

func main() {
	snap, err := rgraph.OpenSnapshot("mygraph.rgraph", true)
	if err != nil {
		log.Fatalf("open snapshot: %v", err)
	}
	defer snap.Close()
	_ = snap.Warm()

	alice, ok, err := snap.ResolveRef("Person:p_alice")
	if err != nil || !ok {
		log.Fatalf("resolve alice: ok=%v err=%v", ok, err)
	}
	carol, ok, err := snap.ResolveRef("Person:p_carol")
	if err != nil || !ok {
		log.Fatalf("resolve carol: ok=%v err=%v", ok, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	maxHops, costCap := uint8(6), 20.0
	res, err := snap.Pair(ctx, alice, carol, &rgraph.QueryOptions{
		Profile:      "default",
		MaxHops:      &maxHops,
		CostCap:      &costCap,
		IncludeAttrs: true,
	})
	if err != nil {
		log.Fatalf("pair query: %v", err)
	}
	if res.Found && res.Path != nil {
		fmt.Printf("found path: hops=%d cost=%.4f nodes=%d\n", res.Path.Hops, res.Path.Cost, len(res.Path.Nodes))
	}
}
```

## API Summary

| Surface | Methods / Types |
|---|---|
| Lifecycle & lookup | `LoadLibrary`, `OpenSnapshot`, `OpenSnapshotBytes`, `Warm`, `Close`, `Info`, `Schema`, `ResolveRef`, `Node`, `SearchNodes` |
| Queries | `Pair`, `Yens`, `Shortest`, `Pattern`, `Expand`, `Reach`, `Meet`, `Cycles`, `PPR`, `Components` |
| Filtering & CDC | `QueryOptions` (`NamedPredicates []NamedHotPredicate`, `Predicate *EdgePredicate`, `Temporal *TemporalBounds`, `HopTemplate []HopStage` or `HopTemplateSpec`), `EdgePredicate` (`MinTs`, `MaxTs`, `MinAmount`, `MaxAmount`, `AllowedNodeCodes`, `MinNodeScore`, `MaxNodeScore`, `Named []NamedHotPredicate`), and `ApplyDelta` / `DeltaStats` / `ClearDelta` |

Each `Snapshot` pools reusable `RgraphSearcher` handles in a bounded channel pool (calling `rgraph_searcher_release` in `defer` after every query and freeing all handles on `Close()`, configurable via `OpenSnapshotWithOptions` with `VerifyMode`, `MaxDenseBytes`, and `MaxSearchers`) and binds `context.Context` cancellation lock-free to `rgraph_cancel_trigger`. Always pass `verify = true` for untrusted snapshots.

## Running Tests

Build the FFI library and CLI (tests generate fixtures with `rgraph`):

```bash
cargo build --release -p rgraph-ffi -p rgraph-cli
```

**Windows (`CGO_ENABLED=0`):**

```powershell
cd bindings\go
$env:CGO_ENABLED = "0"
$env:RGRAPH_FFI_LIB = (Resolve-Path ..\..\target\release\rgraph_ffi.dll)
go vet ./...
go test -v ./...
```

**Linux / macOS (`CGO_ENABLED=1`):**

```bash
cd bindings/go
RGRAPH_FFI_LIB=../../target/release/librgraph_ffi.so go vet ./...     # .dylib on macOS
RGRAPH_FFI_LIB=../../target/release/librgraph_ffi.so go test -v ./...
```

## Documentation

[`rgraph-ffi` C-ABI](../../crates/rgraph-ffi/README.md) · [Wiki: Language Bindings](https://github.com/unbatch/rgraph/wiki/Language-Bindings)
