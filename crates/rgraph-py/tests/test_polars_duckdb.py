"""Tests for ``rgraph.polars`` and ``rgraph.duckdb`` integrations and SQL-injection defenses."""

from __future__ import annotations

import builtins
import json
import sys
from collections.abc import Callable
from typing import Any

import pyarrow as pa
import pytest
import rgraph
import rgraph.duckdb as rg_duckdb
import rgraph.polars as rg_polars
from rgraph import _tabular

try:
    import polars as pl  # type: ignore[import-not-found]  # ty: ignore[import-not-found]
except ImportError:
    pl = None  # type: ignore[assignment]

try:
    import duckdb  # type: ignore[import-not-found]  # ty: ignore[import-not-found]
except ImportError:
    duckdb = None  # type: ignore[assignment]


def _sample_snapshot() -> rgraph.Snapshot:
    nodes = pa.table(
        {
            "key": ["p_alice", "p_bob", "p_carol", "org_acme", "iso"],
            "label": ["Person", "Person", "Person", "Org", "Person"],
            "name": ["Alice", "Bob", "Carol", "Acme", "Solo"],
            "code": [1, 2, 1, 3, 1],
            "score": [0.2, 0.7, 0.5, 0.9, 0.1],
        }
    )
    edges = pa.table(
        {
            "src": ["p_alice", "p_bob", "p_alice", "org_acme", "p_carol"],
            "dst": ["p_bob", "p_carol", "org_acme", "p_carol", "p_alice"],
            "type": ["KNOWS", "KNOWS", "OWNS", "PAYS", "KNOWS"],
            "weight": [1.0, 1.0, 1.5, 1.5, 5.0],
            "timestamp": [1000, 1100, 1050, 1200, 1300],
            "amount": [500.0, 1500.0, 2000.0, 3000.0, 100.0],
        }
    )
    return rgraph.from_arrow(nodes, edges, dataset="tabular-test")


# ---------------------------------------------------------------------------
# Always-on unit tests (stdlib + core only; no optional polars/duckdb needed)
# ---------------------------------------------------------------------------


def test_lazy_imports_succeed_and_missing_optional_deps_raise_clear_import_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    snap = _sample_snapshot()
    real_import: Callable[..., Any] = builtins.__import__

    def blocked_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name in ("polars", "duckdb") or name.startswith(("polars.", "duckdb.")):
            raise ImportError(f"blocked optional dependency: {name}")
        return real_import(name, *args, **kwargs)

    monkeypatch.delitem(sys.modules, "polars", raising=False)
    monkeypatch.delitem(sys.modules, "duckdb", raising=False)
    monkeypatch.setattr(builtins, "__import__", blocked_import)

    with pytest.raises(ImportError, match="rgraph-py\\[polars\\]"):
        rg_polars.components(snap)

    with pytest.raises(ImportError, match="rgraph-py\\[duckdb\\]"):
        rg_duckdb.components(None, snap)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("ident", "allow_qualified", "expected"),
    [
        ("edges", False, '"edges"'),
        ("_tmp_01", False, '"_tmp_01"'),
        ("from", False, '"from"'),
        ("select", False, '"select"'),
        ("main.edges", True, '"main"."edges"'),
        ("memory.main.graph_edges", True, '"memory"."main"."graph_edges"'),
    ],
)
def test_quote_identifier_accepts_safe_identifiers(
    ident: str,
    allow_qualified: bool,
    expected: str,
) -> None:
    assert rg_duckdb.quote_identifier(ident, allow_qualified=allow_qualified) == expected


@pytest.mark.parametrize(
    ("bad_ident", "allow_qualified"),
    [
        ("", False),
        ("", True),
        ("edges; DROP TABLE secrets; --", True),
        ('edges" UNION SELECT 1 --', True),
        ("edges' OR '1'='1", True),
        ("edges -- comment", True),
        ("edges /* comment */", True),
        ("edges\nDROP TABLE secrets", True),
        ("edges\n", False),
        ("edges\r\n", True),
        ("edges\x00", False),
        (" edges", False),
        ("edges ", False),
        ("123edges", False),
        ("edge-table", False),
        ("edge table", False),
        ("main.edges", False),
        (".edges", True),
        ("main.", True),
        ("main..edges", True),
        ("a.b.c.d", True),
        ("a" * 129, False),
        ("edges$", False),
        ("edges()", True),
    ],
)
def test_quote_identifier_rejects_sql_injection_and_malformed_names(
    bad_ident: str,
    allow_qualified: bool,
) -> None:
    with pytest.raises(ValueError):
        rg_duckdb.quote_identifier(bad_ident, allow_qualified=allow_qualified)


def test_quote_identifier_rejects_non_string() -> None:
    for bad in (None, 123, True, ["edges"]):
        with pytest.raises(TypeError):
            rg_duckdb.quote_identifier(bad)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]


def test_tabular_extractors_cover_all_query_shapes_and_empty_results() -> None:
    snap = _sample_snapshot()
    snap.apply_delta(rgraph.DeltaOverlay().patch_node("p_alice", {"tier": "gold", "rank": 1}))

    pair_ok = snap.pair("p_alice", "p_carol", max_hops=4, include_attrs=True)
    pair_cols = _tabular.extract_pair_columns(pair_ok)
    assert len(pair_cols["step"]) == 2
    assert pair_cols["step"] == [1, 2]
    assert pair_cols["from_key"][0] == "p_alice"
    assert pair_cols["to_key"][-1] == "p_carol"

    pair_miss = snap.pair("p_alice", "iso", max_hops=4)
    miss_cols = _tabular.extract_pair_columns(pair_miss)
    assert all(len(v) == 0 for v in miss_cols.values())

    pair_self = snap.pair("p_alice", "p_alice", max_hops=4)
    assert pair_self["found"] is True
    assert all(len(v) == 0 for v in _tabular.extract_pair_columns(pair_self).values())

    yens_cols = _tabular.extract_paths_columns(snap.yens("p_alice", "p_carol", k=2, max_hops=4))
    assert set(yens_cols["path_rank"]) == {1, 2}

    cyc_cols = _tabular.extract_paths_columns(snap.cycles("p_alice", min_hops=3, max_hops=4))
    assert len(cyc_cols["step"]) >= 3

    ppr_cols = _tabular.extract_ppr_columns(snap.ppr(["p_alice"], limit=5, include_attrs=True))
    assert len(ppr_cols["node_id"]) >= 1
    assert ppr_cols["rank"][0] == 1
    alice_idx = ppr_cols["key"].index("p_alice")
    alice_attrs = ppr_cols["attrs_json"][alice_idx]
    assert isinstance(alice_attrs, str)
    assert json.loads(alice_attrs) == {"rank": 1, "tier": "gold"}

    comp_cols = _tabular.extract_components_columns(snap.components(top=5))
    assert comp_cols["size"] == [4, 1]
    assert comp_cols["component_count"] == [2, 2]
    assert comp_cols["isolated"] == [1, 1]

    exp_nodes, exp_edges = _tabular.extract_expand_columns(snap.expand("p_alice", depth=2, limit=20))
    assert len(exp_nodes["node_id"]) == 4
    assert len(exp_edges["from_id"]) >= 4

    reach_cols = _tabular.extract_reach_columns(snap.reach("p_alice", max_hops=3))
    assert len(reach_cols["node_id"]) == 3

    meet_cols = _tabular.extract_meet_columns(snap.meet(["p_alice", "p_carol"], max_hops=3))
    assert len(meet_cols["node_id"]) >= 1


def test_polars_wrapper_contract_with_stub_module(monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise ``rgraph.polars`` end-to-end even when optional ``polars`` is not installed."""
    import math
    import types

    class _DType:
        def __init__(self, name: str, *, is_flt: bool = False) -> None:
            self.name = name
            self._is_flt = is_flt

        def is_float(self) -> bool:
            return self._is_flt

    class _Series:
        def __init__(self, name: str, values: list[Any], dtype: Any = None) -> None:
            self.name = name
            self._values = list(values)
            self.dtype = dtype if dtype is not None else _DType("Float64" if any(isinstance(v, float) for v in values) else "String", is_flt=any(isinstance(v, float) for v in values))

        def null_count(self) -> int:
            return sum(1 for v in self._values if v is None)

        def is_nan(self) -> _Series:
            return _Series("is_nan", [isinstance(v, float) and math.isnan(v) for v in self._values])

        def sum(self) -> int:
            return sum(1 for v in self._values if v)

        def to_list(self) -> list[Any]:
            return list(self._values)

    class _Expr:
        def __init__(self, kind: str, arg: Any, alias_name: str | None = None) -> None:
            self.kind = kind
            self.arg = arg
            self.alias_name = alias_name

        def cast(self, _dtype: Any) -> _Expr:
            return _Expr("cast", self.arg, self.alias_name)

        def alias(self, name: str) -> _Expr:
            return _Expr(self.kind, self.arg, name)

    class _DataFrame:
        def __init__(self, data: dict[str, Any]) -> None:
            self._data: dict[str, _Series] = {}
            for k, v in data.items():
                self._data[k] = v if isinstance(v, _Series) else _Series(k, list(v))

        @property
        def columns(self) -> list[str]:
            return list(self._data.keys())

        @property
        def height(self) -> int:
            if not self._data:
                return 0
            first = next(iter(self._data.values()))
            return len(first._values)

        def __getitem__(self, key: str) -> _Series:
            return self._data[key]

        def to_dict(self, *, as_series: bool = True) -> dict[str, list[Any]]:
            assert as_series is False
            return {k: list(s._values) for k, s in self._data.items()}

        def select(self, expr: _Expr) -> _DataFrame:
            out_name = expr.alias_name or str(expr.arg)
            vals = [str(v) for v in self._data[str(expr.arg)]._values]
            return _DataFrame({out_name: _Series(out_name, vals, _DType("String"))})

        def unique(self, *, maintain_order: bool = False) -> _DataFrame:
            assert maintain_order is True
            col_name = self.columns[0]
            seen: set[Any] = set()
            uniq: list[Any] = []
            for v in self._data[col_name]._values:
                if v not in seen:
                    seen.add(v)
                    uniq.append(v)
            return _DataFrame({col_name: _Series(col_name, uniq, _DType("String"))})

        def with_columns(self, *exprs: _Expr) -> _DataFrame:
            out = dict(self._data)
            n = self.height
            for expr in exprs:
                name = expr.alias_name or str(expr.arg)
                if expr.kind == "lit":
                    out[name] = _Series(name, [expr.arg] * n, _DType("String"))
                else:
                    out[name] = _Series(name, list(self._data[str(expr.arg)]._values), _DType("String"))
            return _DataFrame(out)

    class _LazyFrame:
        def __init__(self, df: _DataFrame) -> None:
            self._df = df

        def collect(self) -> _DataFrame:
            return self._df

    registered: list[str] = []

    def _register_ns(name: str) -> Callable[[type[Any]], type[Any]]:
        def _decorator(cls: type[Any]) -> type[Any]:
            registered.append(name)
            return cls

        return _decorator

    fake_pl: Any = types.ModuleType("polars")
    fake_pl.DataFrame = _DataFrame
    fake_pl.LazyFrame = _LazyFrame
    fake_pl.Series = _Series
    fake_pl.String = _DType("String")
    fake_pl.UInt32 = _DType("UInt32")
    fake_pl.UInt8 = _DType("UInt8")
    fake_pl.Float64 = _DType("Float64", is_flt=True)
    fake_pl.Boolean = _DType("Boolean")
    fake_pl.col = lambda name: _Expr("col", name)
    fake_pl.lit = lambda val, dtype=None: _Expr("lit", val)
    fake_pl.concat = lambda frames, how="vertical": _DataFrame(
        {
            frames[0].columns[0]: _Series(
                frames[0].columns[0],
                [v for f in frames for v in f[f.columns[0]]._values],
                _DType("String"),
            )
        }
    )
    fake_api = types.SimpleNamespace(register_dataframe_namespace=_register_ns)
    fake_pl.api = fake_api

    monkeypatch.setitem(sys.modules, "polars", fake_pl)

    edges_df = _DataFrame(
        {
            "src": ["a", "b", "a", "c"],
            "dst": ["b", "d", "c", "d"],
            "type": ["KNOWS", "KNOWS", "OWNS", "PAYS"],
            "weight": [1.0, 1.0, 1.5, 1.5],
        }
    )
    snap = rg_polars.from_edges(_LazyFrame(edges_df), dataset="stub-pl")
    assert snap.node_count == 4 and snap.edge_count == 4

    sp = rg_polars.shortest_path(snap, "a", "d", max_hops=4)
    assert sp.height == 2
    assert sp["from_key"].to_list() == ["a", "b"]

    yens_df = rg_polars.yens(snap, "a", "d", k=2, max_hops=4)
    assert set(yens_df["path_rank"].to_list()) == {1, 2}

    ppr_df = rg_polars.ppr(snap, ["a"], limit=5)
    assert ppr_df.height >= 1

    comp_df = rg_polars.components(snap, top=5)
    assert comp_df["size"].to_list() == [4]

    exp = rg_polars.expand(snap, "a", depth=2, limit=20)
    assert exp.nodes.height == 4 and exp.edges.height == 4

    reach_df = rg_polars.reach(snap, "a", max_hops=3)
    assert reach_df.height == 3

    meet_df = rg_polars.meet(snap, ["a", "d"], max_hops=2)
    assert meet_df.height >= 2

    # Namespace registration is idempotent.
    rg_polars.register_polars_namespace()
    rg_polars.register_polars_namespace()
    assert registered == ["rgraph"]

    # Reject null and NaN edge endpoints.
    with pytest.raises(ValueError, match="null"):
        rg_polars.from_edges(_DataFrame({"src": ["a", None], "dst": ["b", "c"]}))
    with pytest.raises(ValueError, match="NaN"):
        rg_polars.from_edges(_DataFrame({"src": [1.0, float("nan")], "dst": [2.0, 3.0]}))
    with pytest.raises(TypeError):
        rg_polars.from_edges({"src": ["a"], "dst": ["b"]})  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Polars integration tests (skipped cleanly only when polars is not installed)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(pl is None, reason="optional dependency `polars` is not installed")
def test_polars_from_edges_lazyframe_and_queries() -> None:
    assert pl is not None
    edges_df = pl.DataFrame(
        {
            "src": ["a", "b", "a", "c"],
            "dst": ["b", "d", "c", "d"],
            "type": ["KNOWS", "KNOWS", "OWNS", "PAYS"],
            "weight": [1.0, 1.0, 2.0, 2.0],
            "timestamp": [100, 150, 120, 200],
            "amount": [500.0, 1000.0, 750.0, 1250.0],
        }
    )

    # Edges-only DataFrame and LazyFrame construction.
    snap_eager = rg_polars.from_edges(edges_df, dataset="pl-eager")
    assert snap_eager.node_count == 4
    assert snap_eager.edge_count == 4

    snap_lazy = rg_polars.from_edges(edges_df.lazy().filter(pl.col("amount") >= 500.0), dataset="pl-lazy")
    assert snap_lazy.node_count == 4
    assert snap_lazy.edge_count == 4

    # Explicit nodes + edges via LazyFrames.
    nodes_lf = pl.LazyFrame(
        {
            "key": ["a", "b", "c", "d", "iso"],
            "label": ["Person", "Person", "Org", "Person", "Person"],
            "name": ["Alice", "Bob", "Corp", "Dan", "Solo"],
        }
    )
    snap = rg_polars.from_polars(nodes_lf, edges_df.lazy(), dataset="pl-full")
    assert snap.node_count == 5

    sp = rg_polars.shortest_path(
        snap,
        "a",
        "d",
        max_hops=4,
        temporal=rgraph.TemporalBounds(monotonic=True, max_gap=100),
    )
    assert isinstance(sp, pl.DataFrame)
    assert sp.height == 2
    assert sp["from_key"].to_list() == ["a", "b"]
    assert sp["to_key"].to_list() == ["b", "d"]

    empty_sp = rg_polars.shortest_path(snap, "a", "iso", max_hops=4)
    assert empty_sp.height == 0
    assert empty_sp.schema == sp.schema

    yens_df = rg_polars.yens(snap, "a", "d", k=2, max_hops=4)
    assert set(yens_df["path_rank"].to_list()) == {1, 2}

    ppr_df = rg_polars.ppr(snap, ["a"], limit=5)
    assert ppr_df.height >= 1
    assert ppr_df.schema["node_id"] == pl.UInt32
    assert ppr_df.schema["score"] == pl.Float64

    comp_df = rg_polars.components(snap, top=5)
    assert comp_df["size"].to_list() == [4, 1]
    assert comp_df["component_count"].to_list() == [2, 2]

    exp = rg_polars.expand(snap, "a", depth=2, limit=20)
    assert isinstance(exp, rg_polars.PolarsExpandResult)
    assert exp.nodes.height == 4
    assert exp.edges.height == 4
    assert exp.nodes.schema["hop"] == pl.UInt8

    reach_df = rg_polars.reach(snap, "a", max_hops=3)
    assert reach_df.height == 3

    meet_df = rg_polars.meet(snap, ["a", "d"], max_hops=2)
    assert meet_df.height >= 2

    # Namespace registration (idempotent) + df.rgraph.to_snapshot().
    rg_polars.register_polars_namespace()
    rg_polars.register_polars_namespace()
    ns_snap = edges_df.rgraph.to_snapshot()
    assert ns_snap.node_count == 4 and ns_snap.edge_count == 4

    # Validation: empty edges frame, null/NaN endpoints, missing columns, wrong types.
    empty_edges = pl.DataFrame(
        {"src": pl.Series([], dtype=pl.String), "dst": pl.Series([], dtype=pl.String)}
    )
    empty_snap = rg_polars.from_edges(empty_edges)
    assert empty_snap.node_count == 0 and empty_snap.edge_count == 0

    with pytest.raises(ValueError, match="null"):
        rg_polars.from_edges(pl.DataFrame({"src": ["a", None], "dst": ["b", "c"]}))
    with pytest.raises(ValueError, match="NaN"):
        rg_polars.from_edges(pl.DataFrame({"src": [1.0, float("nan")], "dst": [2.0, 3.0]}))
    with pytest.raises(TypeError):
        rg_polars.from_edges({"src": ["a"], "dst": ["b"]})  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# DuckDB integration tests (skipped cleanly only when duckdb is not installed)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(duckdb is None, reason="optional dependency `duckdb` is not installed")
def test_duckdb_from_table_queries_and_materialization() -> None:
    assert duckdb is not None
    con = duckdb.connect(":memory:")
    con.execute(
        """
        CREATE TABLE nodes (
            key VARCHAR,
            label VARCHAR,
            name VARCHAR,
            code UINTEGER,
            score FLOAT,
            extra_ignored VARCHAR
        );
        INSERT INTO nodes VALUES
            ('p_alice', 'Person', 'Alice', 1, 0.2, 'x'),
            ('p_bob', 'Person', 'Bob', 2, 0.8, 'y'),
            ('p_carol', 'Person', 'Carol', 1, 0.5, 'z'),
            ('org_acme', 'Org', 'Acme', 3, 0.9, 'w'),
            ('iso', 'Person', 'Solo', 1, 0.1, 'q');

        CREATE TABLE edges (
            "from" VARCHAR,
            "to" VARCHAR,
            type VARCHAR,
            weight DOUBLE,
            timestamp BIGINT,
            amount DOUBLE,
            unselected_col VARCHAR
        );
        INSERT INTO edges VALUES
            ('p_alice', 'p_bob', 'KNOWS', 1.0, 1000, 500.0, 'a'),
            ('p_bob', 'p_carol', 'KNOWS', 1.0, 1100, 1500.0, 'b'),
            ('p_alice', 'org_acme', 'OWNS', 1.5, 1050, 2000.0, 'c'),
            ('org_acme', 'p_carol', 'PAYS', 1.5, 1200, 3000.0, 'd'),
            ('p_carol', 'p_alice', 'KNOWS', 5.0, 1300, 100.0, 'e');
        """
    )

    # 1. Extract using reserved SQL keyword column names ("from", "to") + qualified table name.
    snap = rg_duckdb.from_table(
        con,
        "main.edges",
        "main.nodes",
        src_col="from",
        dst_col="to",
        dataset="duck-test",
    )
    assert snap.node_count == 5
    assert snap.edge_count == 5

    # 2. Edges-only extraction via from_table, from_relation, and from_query.
    snap_edges_only = rg_duckdb.from_table(con, "edges", src_col="from", dst_col="to")
    assert snap_edges_only.node_count == 4
    assert snap_edges_only.edge_count == 5

    snap_rel = rg_duckdb.from_relation(
        con.sql('SELECT "from" AS src, "to" AS dst, type, weight FROM edges WHERE amount >= 500')
    )
    assert snap_rel.node_count == 4 and snap_rel.edge_count == 4

    snap_q = rg_duckdb.from_query(
        con,
        'SELECT "from" AS src, "to" AS dst, type FROM edges',
        "SELECT key, label, name FROM nodes",
    )
    assert snap_q.node_count == 5 and snap_q.edge_count == 5

    # 3. Query helpers return native DuckDB relations composable in SQL.
    sp_rel = rg_duckdb.shortest_path(con, snap, "p_alice", "p_carol", max_hops=4)
    sp_rows = sp_rel.fetchall()
    assert len(sp_rows) == 2
    assert [r[0] for r in sp_rows] == [1, 2]

    # Disconnected path produces a typed 0-row relation with identical columns.
    miss_rel = rg_duckdb.shortest_path(con, snap, "p_alice", "iso", max_hops=4)
    assert miss_rel.columns == sp_rel.columns
    assert miss_rel.fetchall() == []

    # Materialize into a named DuckDB table; fail-closed without replace=True, overwrite with replace=True.
    mat_rel = rg_duckdb.shortest_path(con, snap, "p_alice", "p_carol", max_hops=4, table="path_out")
    assert len(mat_rel.fetchall()) == 2
    assert con.sql("SELECT COUNT(*) FROM path_out").fetchall() == [(2,)]

    with pytest.raises(Exception):  # noqa: B017
        rg_duckdb.shortest_path(con, snap, "p_alice", "p_carol", max_hops=4, table="path_out", replace=False)

    rg_duckdb.shortest_path(
        con,
        snap,
        "p_alice",
        "p_carol",
        max_hops=4,
        table="path_out",
        replace=True,
    )
    assert con.sql("SELECT COUNT(*) FROM path_out").fetchall() == [(2,)]

    # Temp table materialization works for unqualified names and rejects qualified names.
    temp_rel = rg_duckdb.ppr(con, snap, ["p_alice"], limit=5, table="tmp_ppr", temp=True)
    assert len(temp_rel.fetchall()) >= 1
    assert con.sql("SELECT COUNT(*) FROM tmp_ppr").fetchall()[0][0] >= 1
    with pytest.raises(ValueError, match="unsafe or invalid SQL identifier"):
        rg_duckdb.ppr(con, snap, ["p_alice"], table="main.tmp_ppr", temp=True)

    # Components, yens, reach, meet, cycles, and expand.
    comp_rel = rg_duckdb.components(con, snap, top=5, table="comp_out")
    assert [r[6] for r in comp_rel.fetchall()] == [4, 1]

    yens_rel = rg_duckdb.yens(con, snap, "p_alice", "p_carol", k=2, max_hops=4)
    assert {r[0] for r in yens_rel.fetchall()} == {1, 2}

    reach_rel = rg_duckdb.reach(con, snap, "p_alice", max_hops=3)
    assert len(reach_rel.fetchall()) == 3

    meet_rel = rg_duckdb.meet(con, snap, ["p_alice", "p_carol"], max_hops=3)
    assert len(meet_rel.fetchall()) >= 1

    cyc_rel = rg_duckdb.cycles(con, snap, "p_alice", min_hops=3, max_hops=4)
    assert len(cyc_rel.fetchall()) >= 3

    exp_res = rg_duckdb.expand(
        con,
        snap,
        "p_alice",
        depth=2,
        limit=20,
        nodes_table="exp_nodes",
        edges_table="exp_edges",
    )
    assert isinstance(exp_res, rg_duckdb.DuckDbExpandResult)
    assert con.sql("SELECT COUNT(*) FROM exp_nodes").fetchall() == [(4,)]
    assert con.sql("SELECT COUNT(*) FROM exp_edges").fetchall()[0][0] >= 4

    # Replace/temp without table must fail fast.
    with pytest.raises(ValueError, match="require `table`"):
        rg_duckdb.components(con, snap, replace=True)


@pytest.mark.skipif(duckdb is None, reason="optional dependency `duckdb` is not installed")
def test_duckdb_sql_injection_defenses_protect_canary_table() -> None:
    assert duckdb is not None
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE secrets (token VARCHAR); INSERT INTO secrets VALUES ('do-not-drop');")
    con.execute("CREATE TABLE edges (src VARCHAR, dst VARCHAR); INSERT INTO edges VALUES ('a', 'b');")
    snap = rg_duckdb.from_table(con, "edges")

    payloads = [
        "edges; DROP TABLE secrets; --",
        'edges" ; DROP TABLE secrets; --',
        "edges WHERE 1=1; DROP TABLE secrets",
        "edges\nDROP TABLE secrets",
        "edges\x00; DROP TABLE secrets",
        "out_tbl AS SELECT 1; DROP TABLE secrets; --",
    ]
    for payload in payloads:
        with pytest.raises(ValueError):
            rg_duckdb.from_table(con, payload)
        with pytest.raises(ValueError):
            rg_duckdb.from_table(con, "edges", src_col=payload)
        with pytest.raises(ValueError):
            rg_duckdb.shortest_path(con, snap, "a", "b", table=payload)
        with pytest.raises(ValueError):
            rg_duckdb.materialize(con, con.sql("SELECT 1 AS x"), payload)

    # Atomic validation in expand: bad edges_table OR colliding nodes_table/edges_table must NOT create tables.
    with pytest.raises(ValueError):
        rg_duckdb.expand(
            con,
            snap,
            "a",
            nodes_table="should_not_exist_nodes",
            edges_table="bad; DROP TABLE secrets; --",
        )
    for n_tbl, e_tbl in [
        ("exp_same", "exp_same"),
        ("exp_same", "EXP_SAME"),
        ("exp_same", "main.exp_same"),
    ]:
        with pytest.raises(ValueError, match="distinct tables"):
            rg_duckdb.expand(con, snap, "a", nodes_table=n_tbl, edges_table=e_tbl)
        with pytest.raises(ValueError, match="distinct tables"):
            rg_duckdb.expand(con, snap, "a", nodes_table=n_tbl, edges_table=e_tbl, replace=True)
    tables = {row[0] for row in con.execute("SHOW TABLES").fetchall()}
    assert "should_not_exist_nodes" not in tables
    assert "exp_same" not in tables
    assert con.sql("SELECT token FROM secrets").fetchall() == [("do-not-drop",)]

    # from_table validates nodes_table and node columns BEFORE querying edges_table.
    with pytest.raises(ValueError, match="unsafe or invalid SQL identifier"):
        rg_duckdb.from_table(con, "nonexistent_edges", "bad; DROP TABLE secrets; --")
    with pytest.raises(ValueError, match="unsafe or invalid SQL identifier"):
        rg_duckdb.from_table(con, "nonexistent_edges", "edges", key_col="bad; DROP TABLE secrets; --")

    # Reject NULL and NaN endpoints in DuckDB tables.
    con.execute("CREATE TABLE null_edges (src VARCHAR, dst VARCHAR); INSERT INTO null_edges VALUES ('a', NULL);")
    with pytest.raises(ValueError, match="NULL"):
        rg_duckdb.from_table(con, "null_edges")

    con.execute("CREATE TABLE nan_edges (src DOUBLE, dst DOUBLE); INSERT INTO nan_edges VALUES (1.0, 'nan'::DOUBLE);")
    with pytest.raises(ValueError, match="NaN"):
        rg_duckdb.from_table(con, "nan_edges")

    # Reject DDL/DML, writable CTEs, escape-string / dollar-quoted chained statements, and syntax errors
    # via DuckDB's own AST parser (`con.extract_statements`) BEFORE executing any SQL.
    attack_queries = [
        "CREATE TABLE side_effect_tbl (x INT)",
        "SELECT src, dst FROM edges; DROP TABLE secrets",
        "/* comment */ DROP TABLE secrets",
        "(DROP TABLE secrets)",
        "SELECT 'a' AS src, 'b AS dst",
        "WITH c AS (SELECT 1) DELETE FROM secrets",
        "WITH c AS (SELECT 1) INSERT INTO secrets VALUES ('pwned')",
        "WITH c AS (SELECT 1) UPDATE secrets SET token = 'pwned'",
        r"SELECT E'x\' ' ; DROP TABLE secrets; --'",
        "SELECT $$'$$ AS src; DROP TABLE secrets; --'",
        "SELECT $t$' $t$ AS src; DROP TABLE secrets; --'",
        "COPY secrets TO 'leaked.csv'",
        "   ",
        "/* comment only */",
    ]
    for bad_sql in attack_queries:
        with pytest.raises(ValueError):
            rg_duckdb.from_query(con, bad_sql)
    # Bad nodes_sql must fail BEFORE executing edges_sql.
    with pytest.raises(ValueError):
        rg_duckdb.from_query(con, "SELECT src, dst FROM edges", "WITH c AS (SELECT 1) DELETE FROM secrets")

    tables_after = {row[0] for row in con.execute("SHOW TABLES").fetchall()}
    assert "side_effect_tbl" not in tables_after
    assert con.sql("SELECT token FROM secrets").fetchall() == [("do-not-drop",)]

    # Valid dollar-quoted literal containing ';' is accepted by DuckDB's AST parser.
    dq_snap = rg_duckdb.from_query(con, "SELECT $$a;b$$ AS src, 'y' AS dst")
    assert dq_snap.node_count == 2 and dq_snap.edge_count == 1
    assert dq_snap.resolve_ref("a;b") is not None

    # Fail-closed when connection object lacks extract_statements().
    class _NoExtractCon:
        def sql(self, _query: str) -> Any:
            raise AssertionError("con.sql() must never be called when extract_statements is unavailable")

    with pytest.raises(RuntimeError, match="extract_statements"):
        rg_duckdb.from_query(_NoExtractCon(), "SELECT 'a' AS src, 'b' AS dst")  # type: ignore[arg-type]
