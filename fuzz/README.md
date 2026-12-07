# `rgraph` Fuzzing Harness

Continuous fuzzing targets (`libfuzzer-sys`) covering `rgraph-core`'s binary snapshot decoder, CSV/JSONL ingest parsers, and differential search/Yen/expand oracles.

## Targets

| Target | Source | What It Tests |
|---|---|---|
| `fuzz_pack_decode` | [`fuzz_targets/fuzz_pack_decode.rs`](fuzz_targets/fuzz_pack_decode.rs) | Arbitrary / mutated byte slices passed to `inspect_snapshot_bytes` and `open_snapshot_from_bytes(..., true)` (no panics, OOB, or UB) |
| `fuzz_ingest_csv_jsonl` | [`fuzz_targets/fuzz_ingest_csv_jsonl.rs`](fuzz_targets/fuzz_ingest_csv_jsonl.rs) | Malformed RFC-4180 CSV and JSONL inputs passed to edge-list-only importers |
| `fuzz_search_oracle` | [`fuzz_targets/fuzz_search_oracle.rs`](fuzz_targets/fuzz_search_oracle.rs) | Randomized graph topologies checking exactness of `Searcher`, `Potential`, `yen`, and `expand` |

## Running `cargo fuzz` (Nightly Rust + Linux/macOS)

```bash
cargo install cargo-fuzz

# Run a fuzz target from the repo root (60s smoke run)
cargo +nightly fuzz run --fuzz-dir fuzz fuzz_pack_decode -- -max_total_time=60
cargo +nightly fuzz run --fuzz-dir fuzz fuzz_ingest_csv_jsonl -- -max_total_time=60
cargo +nightly fuzz run --fuzz-dir fuzz fuzz_search_oracle -- -max_total_time=60
```

## Running Deterministic Fuzz Smoke Tests (Stable Rust, All OSes)

Every CI run executes the deterministic stable-Rust counterpart ([`crates/rgraph-core/tests/fuzz_smoke.rs`](../crates/rgraph-core/tests/fuzz_smoke.rs)) across hundreds of mutated snapshots, malformed CSV/JSONL payloads, and randomized oracle graphs:

```bash
cargo test --locked -p rgraph-core --test fuzz_smoke
```
