## Summary

<!-- Briefly describe what this PR changes and why. -->

## Type of change

- [ ] Bug fix
- [ ] New feature
- [ ] Performance improvement
- [ ] Documentation / examples
- [ ] CI / packaging / refactor

## Checklist

- [ ] `cargo fmt --all -- --check` (plus `crates/rgraph-py` and `fuzz` if touched)
- [ ] `cargo clippy --locked --workspace --all-targets -- -D warnings`
- [ ] `cargo clippy --locked -p rgraph-cli --features parquet --all-targets -- -D warnings`
- [ ] `cargo test --locked --workspace` and `cargo test --locked -p rgraph-core --no-default-features`
- [ ] Added or updated tests covering the behavior change
- [ ] Updated relevant docs / OpenAPI / MCP schemas / `CHANGELOG.md` (if user-facing)
