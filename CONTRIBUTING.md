# Contributing to `rgraph`

Contributions are welcome! Please follow these guidelines to keep the engine fast, minimal, and rock-solid.

## Design Principles

1. **Zero dependency creep in core**: `crates/rgraph-core` depends **only on optional `memmap2`** (zero external dependencies under `--no-default-features` for `wasm32` and embedded builds). Optional CLI features (`--features parquet`), the HTTP/MCP daemon (`crates/rgraph-service`), and language bindings (`crates/rgraph-ffi`, `crates/rgraph-py`, `crates/rgraph-wasm`, `bindings/go`) stay strictly isolated in their own workspace crates.
2. **Domain-agnostic engine**: Do not hardcode domain-specific schemas, ID formats, or business rules into `rgraph-core`. Express schemas declaratively (`Schema`) and domain rules through `HopFilter` / `PathFilter` / `EdgePredicate` / `HopTemplate`.
3. **Exactness first**: Optimizations (sparse-to-dense arenas, reverse A* potentials, sorted-CSR binary search, pull-back last rounds, endpoint degree swaps) must never change the mathematical answer. Verify parity with brute-force or dense differential oracles in tests.

## Prerequisites

- **MSRV**: Rust **1.100+** (`rust-version = "1.100"` in [`Cargo.toml`](Cargo.toml))
- Optional components for full CI parity: `rustfmt`, `clippy`, `wasm32-unknown-unknown` target, and `cargo-deny`.

## Development & CI Verification Workflow

Run the exact workspace checks enforced by [`.github/workflows/ci.yml`](.github/workflows/ci.yml) before opening a pull request:

```bash
# 1. Formatting
cargo fmt --check

# 2. Clippy across the entire workspace + Parquet feature (warnings denied)
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo clippy --locked -p rgraph-cli --features parquet --all-targets -- -D warnings

# 3. Dependency license & advisory audit
cargo deny check

# 4. Full workspace test suite + zero-dep core + Parquet + WASM + doc tests
cargo test --locked --workspace
cargo test --locked -p rgraph-core --no-default-features
cargo test --locked -p rgraph-cli --features parquet
cargo check --locked --target wasm32-unknown-unknown -p rgraph-wasm
cargo test --locked -p rgraph-wasm
cargo bench --locked -p rgraph-core --bench engine_bench --no-run
cargo run --locked -p rgraph-core --example custom_filter
RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps
```

When touching bindings, also verify:
- **Go SDK**: see [`bindings/go/README.md`](bindings/go/README.md) (`go test -v ./...`)
- **Python bindings**: see [`crates/rgraph-py/README.md`](crates/rgraph-py/README.md) (`python -m pytest`)
- **Fuzz targets**: see [`fuzz/README.md`](fuzz/README.md) (`cargo test -p rgraph-core --test fuzz_smoke`)

## Pull Requests

- Keep diffs focused and include regression tests covering edge cases (empty inputs, directed/asymmetric weights, boundary hop counts, hot-column sentinels, temporal gaps, delta tombstones, cancellation, and ACL enforcement).
- Ensure all CI checks above pass cleanly without warnings.
