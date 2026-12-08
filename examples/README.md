# `rgraph` Examples

Sample entity and transaction CSVs, declarative schema, service configuration template, and a custom Rust filter example.

## Files

| File | Purpose |
|---|---|
| [`nodes.csv`](nodes.csv) | 8 entities (`Person`, `Organization`, `Account`, `Address`, `Device`) with `country` and hot `risk_score` (`NodeHotScores`) |
| [`edges.csv`](edges.csv) | 9 relationships (`KNOWS`, `OWNS`, `WORKS_AT`, `HAS_ACCOUNT`, `TRANSFERS_TO`, `REGISTERED_AT`, `USES_DEVICE`) with `timestamp` (`CsrArcTimestamps`) and `amount` (`CsrArcAmounts`) |
| [`schema.toml`](schema.toml) | 5 labels (`Organization` penalized), 7 directed/undirected edge types with asymmetric `reverse_weight`, and 3 profiles (`default`, `cashflow`, `corporate`) |
| [`rgraphd.toml`](rgraphd.toml) | `rgraphd` config template (split arena pools, job persistence, Bearer clients, multi-dataset `[graphs.*]`, R2 sync) |
| [`crates/rgraph-core/examples/custom_filter.rs`](../crates/rgraph-core/examples/custom_filter.rs) | Embedded Rust example demonstrating custom `HopFilter`, `PathFilter`, `Direction::Schema`, and `CancelToken` deadlines |

## Walkthrough

```bash
# 1. Build the CLI
cargo build --release -p rgraph-cli

# 2. Import examples/ into a verified RGRAPH01 snapshot (auto-populates hot timestamps, amounts, risk scores)
./target/release/rgraph import \
  --nodes examples/nodes.csv \
  --edges examples/edges.csv \
  --schema examples/schema.toml \
  --string-cols country,currency \
  --skip-dangling --dedup-nodes \
  --out mygraph.rgraph

# 3. Inspect schema, hot CSR sections, and verify CRC32C checksums
./target/release/rgraph inspect mygraph.rgraph --verify

# 4. Run a chronological + amount-filtered + hop-typed path query
# Matches: Person:p_alice -[HAS_ACCOUNT]-> Account:acc_1001 -[TRANSFERS_TO]-> Account:acc_2002
./target/release/rgraph path mygraph.rgraph Person:p_alice Account:acc_2002 \
  --min-ts 1700000000 \
  --min-amount 1000 \
  --monotonic \
  --max-gap 86400 \
  --hop-template "HAS_ACCOUNT:Account,TRANSFERS_TO:Account" \
  --attrs

# 5. Find shared bridges between Alice and Bob
# At --max-hops 3 under undirected default profile, returns 5 bridges (Organization:org_acme and Device:dev_01 at 1 hop)
./target/release/rgraph meet mygraph.rgraph --seeds "Person:p_alice,Person:p_bob" --min-seeds 2 --max-hops 3

# 6. Replace only TRANSFERS_TO edges while keeping node IDs, keys, names, and node attributes
# Note: refreshed edges receive missing sentinels in built-in hot edge columns (cold edge_attrs keep all columns)
./target/release/rgraph refresh mygraph.rgraph \
  --edges examples/edges.csv \
  --types TRANSFERS_TO \
  --out mygraph-v2.rgraph

# 7. Run the embedded Rust custom HopFilter / PathFilter example
cargo run -p rgraph-core --example custom_filter
```

Serve `mygraph.rgraph` locally with the embedded Web Graph Explorer:

```bash
cargo build --release -p rgraph-service
./target/release/rgraphd --snapshot mygraph.rgraph --bind 127.0.0.1:8080 --allow-anonymous --cors "*"
```

> **Container sizing note:** `examples/rgraphd.toml` sets `max_results_mb = 1024` for multi-gigabyte hosts. When running inside a `<= 1 GiB` container, lower or omit `max_results_mb` so `rgraphd` scales it against the cgroup limit automatically, and replace all `replace-with-*` Bearer token placeholders with unique 16+ character secrets.
