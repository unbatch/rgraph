# `rgraph` Python Bindings (`rgraph-py`)

PyO3 (`abi3-py39`) + Maturin bindings over `rgraph-core`, releasing the Python GIL (`py.detach`) on every search, analytics, warmup, and snapshot I/O call.

- **Package / distribution name**: `rgraph-py` (installed via `pip` / `maturin`)
- **Python import name**: `import rgraph`

## Features

- Zero-copy `RGRAPH01` file mapping (`Snapshot.open(path, verify=True)`) and in-memory buffer loading (`Snapshot.from_bytes(data, verify=True)`). Always pass `verify=True` for untrusted snapshots.
- Full query surface backed by `rgraph_core::QueryEngine`: `info`, `schema`, `resolve_ref`, `node`, `search_nodes`, `pair`, `yens`, `shortest`, `pattern`, `expand`, `reach`, `meet`, `cycles`, `ppr`, `components` — with full `EdgePredicate` (including `named_predicates`), `TemporalBounds` (including on `expand`/`meet`/`ppr`/`components`), `HopTemplate` (`HopStage` list or compact spec), and `DeltaOverlay` (both persistent `snap.apply_delta(...)` / `snap.delta_stats()` / `snap.clear_delta()` and non-mutating per-query `delta=...`). Ships PEP 561 `py.typed` and `_rgraph.pyi` type stubs.
- DataFrame & notebook interop:
  - `rgraph.from_arrow(nodes, edges)` — accepts PyArrow `Table`/`RecordBatch`, Polars or Pandas `DataFrame`, Arrow C Stream (`__arrow_c_stream__`) producers, or column dicts, automatically ingesting optional hot columns (`timestamp`, `amount`, `code`, `score`) and coercing `datetime`/`date`/`NaN` values.
  - `rgraph.to_numpy(res)` — converts `reach`, `ppr`, and `components` outputs into typed NumPy arrays.
  - `rgraph.to_networkx(res, multi=False)` — converts path / cycle / expand results into a `networkx.DiGraph` (or `networkx.MultiDiGraph` when `multi=True` to preserve parallel multi-edges).
  - `rgraph.to_mermaid(res)` — renders Mermaid `graph LR` diagrams for Markdown & Jupyter notebooks.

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

# Build directly from PyArrow / Polars / column dicts (or Snapshot.open("mygraph.rgraph", verify=True))
snap = rgraph.from_arrow(nodes, edges, dataset="demo")

res = snap.pair("Person:p_alice", "Person:p_carol", max_hops=4, cost_cap=20.0, include_attrs=True)
assert res["found"]

# Convert to NetworkX DiGraph or render as Mermaid for notebooks
dg = rgraph.to_networkx(res)
print(f"Nodes: {dg.number_of_nodes()}, Edges: {dg.number_of_edges()}")
print(rgraph.to_mermaid(res))
```

## Building & Testing Locally

### Recommended: Editable Install with Maturin / Pip (Linux, macOS, Windows)

Requires Rust 1.100+ and Python 3.9+.

```bash
cd crates/rgraph-py
pip install -e ".[dev]"
python -m pytest
```

Or using `maturin` directly:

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
# Linux (.so) / macOS (.dylib -> .so extension suffix):
cp crates/rgraph-py/target/release/lib_rgraph.so crates/rgraph-py/python/rgraph/_rgraph.so 2>/dev/null \
  || cp crates/rgraph-py/target/release/lib_rgraph.dylib crates/rgraph-py/python/rgraph/_rgraph.so
PYTHONPATH=crates/rgraph-py/python python -m pytest crates/rgraph-py/tests/test_rgraph.py
```
