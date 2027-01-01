# `rgraph` Python Bindings (`rgraph-py`)

PyO3 (`abi3-py39`) and Maturin bindings over `rgraph-core`, releasing the GIL (`py.detach`) during search, analytics, warmup, and snapshot I/O. Ships PEP 561 `py.typed` and `_rgraph.pyi` stubs (`import rgraph`).

## Install & Test

Requires Rust `1.100+` and Python `3.9+`.

```bash
cd crates/rgraph-py
uv venv && uv pip install -e ".[dev]"   # or: maturin develop --release
uv run --no-sync ruff check
uv run --no-sync ty check
uv run --no-sync pytest
```

## Quick Example

```python
import rgraph

nodes = {
    "key": ["p_alice", "acc_1001", "acc_2002", "p_carol"],
    "label": ["Person", "Account", "Account", "Person"],
    "name": ["Alice Mercer", "Checking 1001", "Settlement 2002", "Carol Novak"],
}
edges = {
    "src": ["p_alice", "acc_1001", "p_carol"],
    "dst": ["acc_1001", "acc_2002", "acc_2002"],
    "type": ["HAS_ACCOUNT", "TRANSFERS_TO", "HAS_ACCOUNT"],
    "weight": [1.2, 1.8, 1.2],
}

# Build from PyArrow / Polars / Pandas / column dicts (or Snapshot.open("mygraph.rgraph", verify=True))
snap = rgraph.from_arrow(nodes, edges, dataset="demo")

res = snap.pair("Person:p_alice", "Person:p_carol", max_hops=4, cost_cap=20.0, include_attrs=True)
assert res["found"]

dg = rgraph.to_networkx(res)  # pass multi=True for MultiDiGraph
print(f"Nodes: {dg.number_of_nodes()}, Edges: {dg.number_of_edges()}")
print(rgraph.to_mermaid(res))
```

## API Summary

| Surface | Methods / Types |
|---|---|
| Loading & lookup | `Snapshot.open(path, verify=True, verify_mode="structural", max_dense_bytes=None)`, `Snapshot.from_bytes(...)`, `warm`, `warm_hybrid`, `clear_searchers`, `save`, `to_bytes`, `info`, `schema`, `resolve_ref`, `node`, `search_nodes` |
| Queries | `pair`, `yens`, `shortest`, `pattern`, `expand`, `reach`, `meet`, `cycles`, `ppr`, `components` |
| Predicates & temporal | `EdgePredicate` (`min_ts`, `max_ts`, `min_amount`, `max_amount`, `allowed_node_codes`, `min_node_score`, `max_node_score`, `named=[NamedHotPredicate(...)]`), `TemporalBounds`, `HopTemplate` (`list[HopStage]` or string spec) |
| Live CDC `DeltaOverlay` | Persistent `apply_delta` / `delta_stats` / `clear_delta` and per-query `delta=...` (raw dicts use `addEdges`, `deleteEdges`, `patchNodes`) |
| Ecosystem interop | `from_arrow` (PyArrow / Polars / Pandas / `__arrow_c_stream__` / dicts, auto-detects hot columns), `to_numpy`, `to_networkx(res, multi=False)`, `to_mermaid`, plus optional `rgraph.polars` (`from_edges`, `from_polars`, `shortest_path`, `yens`, `ppr`, `components`, `expand`, `reach`, `meet`, `cycles`, `register_polars_namespace`) and `rgraph.duckdb` (`from_table`, `from_relation`, `from_query`, `materialize`, `quote_identifier`, and typed SQL relation/table query helpers) |

> **Notes:** Always pass `verify=True` for untrusted snapshots. Chronological `TemporalBounds` (`monotonic`, `min_gap`, `max_gap`) and `HopTemplate` apply to `pair` and `yens`; on other methods, `temporal` accepts `[min_ts, max_ts]` windows only.

## Direct Cargo Build (Without Maturin)

**Windows (PowerShell):**

```powershell
cargo build --release --manifest-path crates/rgraph-py/Cargo.toml --features pyo3/extension-module
Copy-Item crates/rgraph-py/target/release/_rgraph.dll crates/rgraph-py/python/rgraph/_rgraph.pyd -Force
$env:PYTHONPATH = "crates/rgraph-py/python"
python -m pytest crates/rgraph-py/tests/test_rgraph.py
```

**Linux / macOS:**

```bash
cargo build --release --manifest-path crates/rgraph-py/Cargo.toml --features pyo3/extension-module
cp crates/rgraph-py/target/release/lib_rgraph.so crates/rgraph-py/python/rgraph/_rgraph.so 2>/dev/null \
  || cp crates/rgraph-py/target/release/lib_rgraph.dylib crates/rgraph-py/python/rgraph/_rgraph.so
PYTHONPATH=crates/rgraph-py/python python -m pytest crates/rgraph-py/tests/test_rgraph.py
```

## Documentation

[Docs: Language Bindings](https://docs.unbatch.dev/rgraph/language-bindings/) · [Architecture](https://github.com/unbatch/rgraph/blob/main/docs/architecture.md)
