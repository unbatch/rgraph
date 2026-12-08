# `rgraph` Go Bindings (`github.com/unbatch/rgraph/bindings/go`)

Idiomatic Go bindings over `rgraph-ffi`'s flat, callback-free C-ABI (`ABI v1`), using Go stdlib only.

## Features

- **Windows-native `CGO_ENABLED=0`**: loads `rgraph_ffi.dll` directly via `syscall.NewLazyDLL` with zero C compiler required.
- **Linux & macOS support**: loads `librgraph_ffi.so` (Linux) / `librgraph_ffi.dylib` (macOS) via `dlopen` (`CGO_ENABLED=1`), and the flat C-ABI ([`crates/rgraph-ffi/include/rgraph.h`](../../crates/rgraph-ffi/include/rgraph.h)) is also compatible with [`purego`](https://github.com/ebitengine/purego) for `CGO_ENABLED=0` static binaries.
- **Goroutine-safe arena pooling**: each `Snapshot` maintains a `sync.Pool` of reusable `RgraphSearcher` arenas, freed cleanly on `Snapshot.Close()`.
- **Cooperative `context.Context` cancellation**: context cancellation or deadline expiry triggers `rgraph_cancel_trigger` lock-free to abort long-running searches immediately.
- **Untrusted snapshot verification**: pass `verify = true` to `OpenSnapshot` / `OpenSnapshotBytes` to enforce parallel CRC32C / FNV-1a checksum and structural verification.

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

## Building & Testing

1. Build the shared FFI library (and CLI for test fixture generation):

```bash
cargo build --release -p rgraph-ffi -p rgraph-cli
```

2. Run the Go test suite:

**Windows (`CGO_ENABLED=0`, no C compiler needed):**

```powershell
cd bindings\go
$env:CGO_ENABLED = "0"
$env:RGRAPH_FFI_LIB = (Resolve-Path ..\..\target\release\rgraph_ffi.dll)
go test -v ./...
```

**Linux (`CGO_ENABLED=1`):**

```bash
cd bindings/go
RGRAPH_FFI_LIB=../../target/release/librgraph_ffi.so go test -v ./...
```

**macOS (`CGO_ENABLED=1`):**

```bash
cd bindings/go
RGRAPH_FFI_LIB=../../target/release/librgraph_ffi.dylib go test -v ./...
```

## Feature Parity

- **Full feature parity**: `OpenSnapshot`, `OpenSnapshotBytes` (`RGRAPH01`), `Warm`, `Close`, `Info`, `Schema`, `ResolveRef`, `Node`, `SearchNodes`, `Pair`, `Yens`, `Shortest`, `Pattern`, `Expand`, `Reach`, `Meet`, `Cycles`, `PPR`, `Components`, structured `EdgePredicate` (`MinTs`, `MaxTs`, `MinAmount`, `MaxAmount`, `AllowedNodeCodes`, `MinNodeScore`, `MaxNodeScore`, `NamedPredicates` / `NamedHotPredicate`), `TemporalBounds` (`Monotonic`, `MinTs`, `MaxTs`, `MinGap`, `MaxGap`), `HopTemplate` (`[]HopStage` or compact `HopTemplateSpec`), live CDC `DeltaOverlay` (`ApplyDelta`, `DeltaStats`, `ClearDelta`), and cooperative `context.Context` cancellation.
