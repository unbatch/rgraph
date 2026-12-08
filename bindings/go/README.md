# `rgraph` Go SDK (`github.com/unbatch/rgraph/bindings/go`)

Go bindings over `rgraph-ffi`'s flat C-ABI (`ABI v1`), using only the Go standard library (`go 1.22+`).

## Design

- **Windows (`CGO_ENABLED=0`)**: loads `rgraph_ffi.dll` directly through `syscall.NewLazyDLL` on `windows/amd64` and `windows/arm64` with no C compiler.
- **Linux and macOS**: loads `librgraph_ffi.so` or `librgraph_ffi.dylib` via `dlopen` (`CGO_ENABLED=1`). Because [`crates/rgraph-ffi/include/rgraph.h`](../../crates/rgraph-ffi/include/rgraph.h) uses only flat pointers and integers, external callers can also bind it with [`purego`](https://github.com/ebitengine/purego) for `CGO_ENABLED=0` Unix binaries.
- **Goroutine-safe arena pooling**: each `Snapshot` pools reusable `RgraphSearcher` arenas in a `sync.Pool` and frees them on `Snapshot.Close()`.
- **Cooperative cancellation**: `context.Context` cancellation or deadline expiry calls `rgraph_cancel_trigger` lock-free to abort running searches.
- **Snapshot verification**: pass `verify = true` to `OpenSnapshot` or `OpenSnapshotBytes` to verify parallel CRC32C / FNV-1a checksums and structural invariants.

## Example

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

## Building and Testing

1. Build the FFI library and CLI (the test suite uses `rgraph` to build fixtures):

```bash
cargo build --release -p rgraph-ffi -p rgraph-cli
```

2. Run `go vet` and tests:

**Windows (`CGO_ENABLED=0`):**

```powershell
cd bindings\go
$env:CGO_ENABLED = "0"
$env:RGRAPH_FFI_LIB = (Resolve-Path ..\..\target\release\rgraph_ffi.dll)
go vet ./...
go test -v ./...
```

**Linux (`CGO_ENABLED=1`):**

```bash
cd bindings/go
RGRAPH_FFI_LIB=../../target/release/librgraph_ffi.so go vet ./...
RGRAPH_FFI_LIB=../../target/release/librgraph_ffi.so go test -v ./...
```

**macOS (`CGO_ENABLED=1`):**

```bash
cd bindings/go
RGRAPH_FFI_LIB=../../target/release/librgraph_ffi.dylib go vet ./...
RGRAPH_FFI_LIB=../../target/release/librgraph_ffi.dylib go test -v ./...
```

## Exported Surface

- **Lifecycle and lookup**: `LoadLibrary`, `OpenSnapshot`, `OpenSnapshotBytes`, `Warm`, `Close`, `Info`, `Schema`, `ResolveRef`, `Node`, `SearchNodes`.
- **Queries**: `Pair`, `Yens`, `Shortest`, `Pattern`, `Expand`, `Reach`, `Meet`, `Cycles`, `PPR`, `Components`.
- **Filtering and CDC**: `QueryOptions` (with `NamedPredicates []NamedHotPredicate`, `Predicate *EdgePredicate`, `Temporal *TemporalBounds`, `HopTemplate []HopStage` or compact `HopTemplateSpec`), `EdgePredicate` (`MinTs`, `MaxTs`, `MinAmount`, `MaxAmount`, `AllowedNodeCodes`, `MinNodeScore`, `MaxNodeScore`, `Named []NamedHotPredicate`), and `DeltaOverlay` methods (`ApplyDelta`, `DeltaStats`, `ClearDelta`).
