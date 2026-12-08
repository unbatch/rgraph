# `rgraph` Python Bindings (`rgraph-py`)

PyO3 (`abi3-py39`) and Maturin bindings over `rgraph-core`, releasing the Python GIL (`py.detach`) during search, analytics, warmup, and snapshot I/O.

- **Package name**: `rgraph-py`
- **Import name**: `import rgraph`
- **Typing**: ships PEP 561 `py.typed` and `_rgraph.pyi` stubs.

## Capabilities

- **Zero-copy loading**: `Snapshot.open(path, verify=True)` maps `RGRAPH01` files via `mmap`; `Snapshot.from_bytes(data, verify=True)` loads from memory. Always pass `verify=True` for untrusted snapshots.
- **Query API (`QueryEngine`)**: `info`, `schema`, `resolve_ref`, `node`, `search_nodes`, `pair`, `yens`, `shortest`, `pattern`, `expand`, `reach`, `meet`, `cycles`, `ppr`, and `components`.
- **Predicates, temporal queries, and templates**:
  - `EdgePredicate` supports `min_ts`, `max_ts`, `min_amount`, `max_amount`, `allowed_node_codes`, `min_node_score`, `max_node_score`, and `named` (`list[NamedHotPredicate]`).
  - `TemporalBounds` and `HopTemplate` (`list[HopStage]` or compact string spec) support full chronological (`monotonic`, `min_gap`, `max_gap`) and stage-typed constraints on `pair` and `yens`. On other query methods, `temporal` accepts `[min_ts, max_ts]` windows only (chronological gap or monotonic constraints raise `ValueError`).
- **Live CDC `DeltaOverlay`**: supports persistent `snap.apply_delta(...)` / `snap.delta_stats()` / `snap.clear_delta()` and non-mutating per-query `delta=...`. When passing raw dicts instead of `DeltaOverlay`, use top-level keys `addEdges`, `deleteEdges`, and `patchNodes`.
- **DataFrame and notebook helpers**:
  - `rgraph.from_arrow(nodes, edges)`: accepts PyArrow `Table`/`RecordBatch`, Polars or Pandas `DataFrame`, Arrow C Stream (`__arrow_c_stream__`) producers, or column dicts, ingesting optional hot columns (`timestamp`, `amount`, `code`, `score`) and coercing `datetime`/`date`/`NaN`.
  - `rgraph.to_numpy(res)`: converts `reach`, `ppr`, and `components` outputs into NumPy arrays.
  - `rgraph.to_networkx(res, multi=False)`: builds a `networkx.DiGraph` (or `networkx.MultiDiGraph` when `multi=True` to keep parallel edges) from path, cycle, or expand results.
  - `rgraph.to_mermaid(res)`: renders Mermaid `graph LR` diagrams for Markdown and Jupyter notebooks.

## Example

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

# Build directly from PyArrow / Polars / column dicts (or Snapshot.open("mygraph.rgraph", verify=True))
snap = rgraph.from_arrow(nodes, edges, dataset="demo")

res = snap.pair("Person:p_alice", "Person:p_carol", max_hops=4, cost_cap=20.0, include_attrs=True)
assert res["found"]

dg = rgraph.to_networkx(res)
print(f"Nodes: {dg.number_of_nodes()}, Edges: {dg.number_of_edges()}")
print(rgraph.to_mermaid(res))
```

## Building and Testing Locally

Requires Rust `1.100+` and Python `3.9+`.

### Editable Install via Pip or Maturin

```bash
cd crates/rgraph-py
pip install -e ".[dev]"
python -m pytest
```

Or with `maturin`:

```bash
cd crates/rgraph-py
maturin develop --release
python -m pytest
```

### Direct Cargo Build (Without Maturin)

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
