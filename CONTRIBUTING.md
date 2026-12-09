# Contributing to `rgraph`

Contributions are welcome. Keep pull requests focused and follow the engineering constraints below.

## Design Constraints

1. **Minimal core dependencies**: `crates/rgraph-core` depends only on optional `memmap2` (zero external dependencies under `--no-default-features` for `wasm32` and embedded builds). Keep optional importers (`--features parquet`), the HTTP/MCP service (`crates/rgraph-service`), and language bindings (`crates/rgraph-ffi`, `crates/rgraph-py`, `crates/rgraph-wasm`, `bindings/go`) isolated in their respective crates.
2. **Domain-agnostic core**: do not hardcode domain-specific labels, ID formats, or business rules into `rgraph-core`. Model schemas declaratively (`Schema`) and express domain constraints through `HopFilter`, `PathFilter`, `EdgePredicate`, or `HopTemplate`.
3. **Exactness over heuristics**: optimizations (sparse-to-dense arenas, reverse A* potentials, sorted-CSR binary search, pull-back last rounds, endpoint degree swaps, Tier 2 projections) must return the same mathematical result as the baseline kernel. Verify parity against differential oracles in tests.

## Prerequisites

- **MSRV**: Rust `1.100+` (`rust-version = "1.100"` in [`Cargo.toml`](Cargo.toml)).
- **Tooling for full CI parity**: `rustfmt`, `clippy`, `wasm32-unknown-unknown` target, `cargo-deny`, `shellcheck`, and Python 3.9+.

## Local Verification Checklist

Run the checks enforced by [`.github/workflows/ci.yml`](.github/workflows/ci.yml) before opening a pull request:

```bash
# 1. Formatting (workspace + excluded Python and fuzz crates)
cargo fmt --all -- --check
cargo fmt --manifest-path crates/rgraph-py/Cargo.toml -- --check
cargo fmt --manifest-path fuzz/Cargo.toml -- --check

# 2. Clippy across workspace, Parquet feature, and Python bindings (warnings denied)
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo clippy --locked -p rgraph-cli --features parquet --all-targets -- -D warnings
PYO3_NO_PYTHON=1 cargo clippy --manifest-path crates/rgraph-py/Cargo.toml --locked --features pyo3/extension-module --all-targets -- -D warnings

# 3. License and security advisory audit
cargo deny check
cargo deny --manifest-path crates/rgraph-py/Cargo.toml check

# 4. Shell, Python, and release-metadata script checks
shellcheck scripts/docker-entrypoint.sh scripts/fetch-dataset.sh
python3 -m py_compile scripts/release_meta.py scripts/datasets/build_icij.py scripts/datasets/build_eu_ted.py
python3 scripts/release_meta.py --tag "v0.1.3" --verify

# 5. Workspace tests, zero-dep core, Parquet, WASM, docs, and packaging
cargo test --locked --workspace
cargo test --locked -p rgraph-core --no-default-features
cargo test --locked -p rgraph-cli --features parquet
cargo check --locked --target wasm32-unknown-unknown -p rgraph-wasm
cargo test --locked -p rgraph-wasm
cargo bench --locked -p rgraph-core --bench engine_bench --no-run
cargo run --locked -p rgraph-core --example custom_filter
RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --features rgraph-cli/parquet --no-deps
cargo package --locked --no-verify -p rgraph-core -p rgraph-cli -p rgraph-service -p rgraph-ffi -p rgraph-wasm
```

When modifying language bindings or fuzzing targets, also run:

- **Go SDK**: `go vet ./...` and `go test -v ./...` (see [`bindings/go/README.md`](bindings/go/README.md))
- **Python bindings**: `python -m pytest` (see [`crates/rgraph-py/README.md`](crates/rgraph-py/README.md))
- **Fuzz smoke suite**: `cargo test --locked -p rgraph-core --test fuzz_smoke` (see [`fuzz/README.md`](fuzz/README.md))

## Pull Requests

Include regression tests for edge cases affected by your change (empty inputs, directed and asymmetric weights, hop boundaries, hot-column missing sentinels, temporal gaps, delta tombstones, cancellation, and ACL enforcement). Ensure all checks above pass without warnings.
