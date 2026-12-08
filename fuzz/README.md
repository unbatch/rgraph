# `rgraph` Fuzzing Harness

Fuzzing targets (`libfuzzer-sys`) covering `rgraph-core`'s binary snapshot decoder, CSV/JSONL ingest parsers, and differential search/Yen/expand oracles.

## Targets

| Target | Source | Coverage |
|---|---|---|
| `fuzz_pack_decode` | [`fuzz_targets/fuzz_pack_decode.rs`](fuzz_targets/fuzz_pack_decode.rs) | Arbitrary and mutated bytes into `inspect_snapshot_bytes` and `open_snapshot_from_bytes(..., true)` |
| `fuzz_ingest_csv_jsonl` | [`fuzz_targets/fuzz_ingest_csv_jsonl.rs`](fuzz_targets/fuzz_ingest_csv_jsonl.rs) | Malformed RFC-4180 CSV and JSONL inputs into edge-list-only importers |
| `fuzz_search_oracle` | [`fuzz_targets/fuzz_search_oracle.rs`](fuzz_targets/fuzz_search_oracle.rs) | Randomized graphs checking `Searcher`, `Potential`, `yen`, and `expand` against brute-force oracles |

## Running `cargo fuzz` (Nightly Rust on Linux/macOS)

```bash
cargo install cargo-fuzz

# 60-second runs from the repository root
cargo +nightly fuzz run --fuzz-dir fuzz fuzz_pack_decode -- -max_total_time=60
cargo +nightly fuzz run --fuzz-dir fuzz fuzz_ingest_csv_jsonl -- -max_total_time=60
cargo +nightly fuzz run --fuzz-dir fuzz fuzz_search_oracle -- -max_total_time=60
```

## Deterministic Smoke Tests (Stable Rust, All Platforms)

CI runs the deterministic counterpart ([`crates/rgraph-core/tests/fuzz_smoke.rs`](../crates/rgraph-core/tests/fuzz_smoke.rs)) across mutated snapshots, malformed CSV/JSONL payloads, and randomized oracle graphs:

```bash
cargo test --locked -p rgraph-core --test fuzz_smoke
```

## Documentation

[Security Policy](../SECURITY.md) · [Wiki: Security & Fuzzing](https://github.com/unbatch/rgraph/wiki/Security-and-Fuzzing)
