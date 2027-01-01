"""Native DuckDB SQL integration for ``rgraph`` with zero-copy Arrow interop.

DuckDB is imported lazily so ``import rgraph`` and ``import rgraph.duckdb`` succeed
without ``duckdb`` installed; calling any integration function raises a clear
:class:`ImportError` with installation instructions when DuckDB is absent.

All SQL table and column identifiers accepted by :func:`from_table`, :func:`materialize`,
and the optional ``table=`` materialization parameters are strictly validated against an
allowlist and double-quoted via :func:`quote_identifier` to prevent SQL injection.
"""

from __future__ import annotations

import math
import re
import uuid
from collections.abc import Iterable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, cast

import rgraph
from rgraph import (
    DeltaOverlay,
    EdgePredicate,
    HopStage,
    HopTemplate,
    Snapshot,
    TemporalBounds,
)
from rgraph._tabular import (
    extract_components_columns,
    extract_expand_columns,
    extract_meet_columns,
    extract_pair_columns,
    extract_paths_columns,
    extract_ppr_columns,
    extract_reach_columns,
)
from rgraph._types import (
    ComponentsResultDict,
    CyclesResultDict,
    DeltaMutationDict,
    DirectionName,
    EdgePredicateDict,
    EnumerateResultDict,
    ExpandResultDict,
    HopStageDict,
    MeetResultDict,
    NodeRef,
    PairResultDict,
    PprResultDict,
    ReachResultDict,
    TabularInput,
    TemporalBoundsDict,
    YenResultDict,
)

if TYPE_CHECKING:
    import duckdb  # ty: ignore[import-not-found]
    import pyarrow as pa

__all__ = [
    "DuckDbExpandResult",
    "components",
    "components_to_duckdb",
    "cycles",
    "expand",
    "expand_to_duckdb",
    "from_query",
    "from_relation",
    "from_table",
    "materialize",
    "meet",
    "meet_to_duckdb",
    "path_to_duckdb",
    "paths_to_duckdb",
    "ppr",
    "ppr_to_duckdb",
    "quote_identifier",
    "reach",
    "reach_to_duckdb",
    "shortest_path",
    "yens",
]

_IDENT_SEGMENT_RE: Final[re.Pattern[str]] = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]{0,127}\Z")
_MAX_QUALIFIED_SEGMENTS: Final[int] = 3


def _validate_readonly_query(
    duckdb_mod: Any,
    con: duckdb.DuckDBPyConnection,
    sql: str,
    *,
    param_name: str,
) -> None:
    """Validate via DuckDB's own SQL parser (``con.extract_statements``) that ``sql`` is a
    single read-only ``SELECT`` statement before executing ``con.sql(sql)``.

    Fails closed if the connection does not expose ``extract_statements`` or if DuckDB does not
    expose ``StatementType.SELECT``, preventing writable CTEs (``WITH ... DELETE/INSERT/UPDATE``),
    escape/dollar-quoted chained statements, and DDL/DML side effects.
    """
    if not isinstance(sql, str):
        raise TypeError(f"{param_name} must be str, got {type(sql).__name__}")
    if "\x00" in sql:
        raise ValueError(f"{param_name} must not contain NUL bytes")
    if not sql.strip():
        raise ValueError(f"{param_name} must be a non-empty SQL query string")

    extract_fn = getattr(con, "extract_statements", None)
    stmt_type_enum = getattr(duckdb_mod, "StatementType", None)
    select_type = getattr(stmt_type_enum, "SELECT", None) if stmt_type_enum is not None else None
    if not callable(extract_fn) or select_type is None:
        raise RuntimeError(
            "DuckDB connection must expose `extract_statements()` and `duckdb.StatementType.SELECT` "
            "for fail-closed read-only SQL validation in `rgraph.duckdb.from_query`"
        )

    err_cls: type[BaseException] = getattr(duckdb_mod, "Error", RuntimeError)
    try:
        statements = extract_fn(sql)
    except err_cls as exc:
        raise ValueError(f"{param_name} failed DuckDB SQL parsing: {exc}") from exc

    if len(statements) == 0:
        raise ValueError(f"{param_name} must contain a SQL SELECT statement")
    if len(statements) != 1:
        raise ValueError(f"{param_name} must contain a single SQL statement (found {len(statements)})")

    stmt_type = getattr(statements[0], "type", None)
    if stmt_type != select_type:
        raise ValueError(
            f"{param_name} must be a read-only SELECT query, got statement type {stmt_type!r}"
        )


def _canonical_table_key(name: str, *, temp: bool) -> tuple[str, ...]:
    """Normalize a validated table identifier for case-insensitive collision checks in DuckDB."""
    quote_identifier(name, allow_qualified=not temp)
    parts = tuple(seg.lower() for seg in name.split("."))
    if not temp and len(parts) == 1:
        return ("main", parts[0])
    return parts


def _validate_expand_tables(
    nodes_table: str | None,
    edges_table: str | None,
    *,
    temp: bool,
) -> None:
    if nodes_table is not None:
        quote_identifier(nodes_table, allow_qualified=not temp)
    if edges_table is not None:
        quote_identifier(edges_table, allow_qualified=not temp)
    if nodes_table is not None and edges_table is not None and (
        _canonical_table_key(nodes_table, temp=temp) == _canonical_table_key(edges_table, temp=temp)
    ):
        raise ValueError(
            f"nodes_table ({nodes_table!r}) and edges_table ({edges_table!r}) must refer to distinct tables"
        )


def _require_duckdb() -> Any:
    try:
        import duckdb  # type: ignore[import-not-found]  # ty: ignore[import-not-found]
    except ImportError as exc:
        raise ImportError(
            "duckdb is required for rgraph.duckdb; install with `pip install 'rgraph-py[duckdb]'`"
        ) from exc
    return duckdb


def _require_pyarrow() -> Any:
    try:
        import pyarrow as pa
    except ImportError as exc:
        raise ImportError(
            "pyarrow is required for rgraph.duckdb Arrow interop; "
            "install with `pip install 'rgraph-py[arrow,duckdb]'`"
        ) from exc
    return pa


def quote_identifier(name: str, *, allow_qualified: bool = False) -> str:
    """Validate and double-quote a DuckDB SQL identifier (or dotted table name).

    Each segment must match ``^[A-Za-z_][A-Za-z0-9_]{0,127}$``; control characters,
    whitespace, quotes, semicolons, SQL comments, and empty segments are rejected
    with :class:`ValueError` (or :class:`TypeError` for non-string inputs).
    """
    if not isinstance(name, str):
        raise TypeError(f"SQL identifier must be str, got {type(name).__name__}")
    if not name:
        raise ValueError("SQL identifier must not be empty")

    segments = name.split(".") if allow_qualified else [name]
    if not (1 <= len(segments) <= _MAX_QUALIFIED_SEGMENTS):
        raise ValueError(
            f"SQL identifier {name!r} exceeds maximum qualified depth of {_MAX_QUALIFIED_SEGMENTS}"
        )
    quoted_parts: list[str] = []
    for seg in segments:
        if not _IDENT_SEGMENT_RE.fullmatch(seg):
            raise ValueError(
                f"unsafe or invalid SQL identifier {name!r}: segments must match [A-Za-z_][A-Za-z0-9_]{{0,127}}"
            )
        quoted_parts.append(f'"{seg}"')
    return ".".join(quoted_parts)


def _relation_to_arrow_table(rel: duckdb.DuckDBPyRelation) -> pa.Table:
    """Materialize a DuckDB relation into a PyArrow Table via Arrow C Data Interface."""
    pa = _require_pyarrow()
    to_arrow_table = getattr(rel, "to_arrow_table", None)
    if callable(to_arrow_table):
        return to_arrow_table()
    arrow_fn = getattr(rel, "arrow", None)
    if callable(arrow_fn):
        arrow_obj = arrow_fn()
        read_all = getattr(arrow_obj, "read_all", None)
        if callable(read_all):
            return read_all()
        return arrow_obj
    if hasattr(rel, "__arrow_c_stream__"):
        return pa.table(rel)
    raise TypeError(f"expected a duckdb.DuckDBPyRelation, got {type(rel).__name__}")


def _check_arrow_key_column(pa: Any, table: pa.Table, col_name: str, *, relation_name: str) -> None:
    col = table.column(col_name)
    if col.null_count > 0:
        raise ValueError(f"{relation_name} column {col_name!r} must not contain NULL values")
    if pa.types.is_floating(col.type):
        for val in col.to_pylist():
            if isinstance(val, float) and math.isnan(val):
                raise ValueError(f"{relation_name} column {col_name!r} must not contain NaN values")


def _derive_nodes_arrow_table(
    pa: Any,
    edges_table: pa.Table,
    *,
    src_col: str,
    dst_col: str,
    key_col: str,
    label_col: str,
    name_col: str,
    default_label: str,
) -> pa.Table:
    src_vals = edges_table.column(src_col).to_pylist()
    dst_vals = edges_table.column(dst_col).to_pylist()
    keys: list[str] = []
    seen: set[str] = set()
    for val in (*src_vals, *dst_vals):
        if val is None or (isinstance(val, float) and math.isnan(val)):
            raise ValueError(f"edges columns {src_col!r} and {dst_col!r} must not contain NULL or NaN values")
        s = str(val)
        if s not in seen:
            seen.add(s)
            keys.append(s)
    return pa.table(
        {
            key_col: pa.array(keys, type=pa.string()),
            label_col: pa.array([default_label] * len(keys), type=pa.string()),
            name_col: pa.array(keys, type=pa.string()),
        }
    )


def _build_arrow_table(pa: Any, columns: dict[str, list[object]], types: dict[str, Any]) -> pa.Table:
    return pa.table({name: pa.array(columns[name], type=dtype) for name, dtype in types.items()})


def _arrow_to_relation_or_table(
    con: duckdb.DuckDBPyConnection,
    arrow_tbl: pa.Table,
    *,
    table: str | None = None,
    replace: bool = False,
    temp: bool = False,
) -> duckdb.DuckDBPyRelation:
    if table is not None:
        return materialize(con, arrow_tbl, table, replace=replace, temp=temp)
    if replace or temp:
        raise ValueError("`replace` and `temp` require `table` to be specified")
    return con.from_arrow(arrow_tbl)


def _build_snapshot_from_arrow_tables(
    pa: Any,
    edges_tbl: pa.Table,
    nodes_tbl: pa.Table | None,
    *,
    src_col: str,
    dst_col: str,
    type_col: str,
    weight_col: str,
    ts_col: str,
    amount_col: str,
    key_col: str,
    label_col: str,
    name_col: str,
    code_col: str,
    score_col: str,
    default_label: str,
    dataset: str,
    degree_penalty_alpha: float,
) -> Snapshot:
    edge_names = list(edges_tbl.column_names)
    if src_col not in edge_names or dst_col not in edge_names:
        raise ValueError(f"edges relation must contain {src_col!r} and {dst_col!r}; found {edge_names}")
    _check_arrow_key_column(pa, edges_tbl, src_col, relation_name="edges")
    if dst_col != src_col:
        _check_arrow_key_column(pa, edges_tbl, dst_col, relation_name="edges")

    if nodes_tbl is None:
        resolved_nodes = _derive_nodes_arrow_table(
            pa,
            edges_tbl,
            src_col=src_col,
            dst_col=dst_col,
            key_col=key_col,
            label_col=label_col,
            name_col=name_col,
            default_label=default_label,
        )
    else:
        node_names = list(nodes_tbl.column_names)
        if key_col not in node_names:
            raise ValueError(f"nodes relation is missing required column {key_col!r}; found {node_names}")
        _check_arrow_key_column(pa, nodes_tbl, key_col, relation_name="nodes")
        resolved_nodes = nodes_tbl

    return rgraph.from_arrow(
        cast(TabularInput, resolved_nodes),
        cast(TabularInput, edges_tbl),
        key_col=key_col,
        label_col=label_col,
        name_col=name_col,
        src_col=src_col,
        dst_col=dst_col,
        type_col=type_col,
        weight_col=weight_col,
        ts_col=ts_col,
        amount_col=amount_col,
        code_col=code_col,
        score_col=score_col,
        dataset=dataset,
        degree_penalty_alpha=degree_penalty_alpha,
    )


@dataclass(frozen=True)
class DuckDbExpandResult:
    """Induced neighbourhood expansion result backed by native DuckDB relations."""

    nodes: duckdb.DuckDBPyRelation
    edges: duckdb.DuckDBPyRelation
    node_count: int
    edge_count: int
    truncated: bool
    hubs_held: int
    raw: ExpandResultDict


def materialize(
    con: duckdb.DuckDBPyConnection,
    source: duckdb.DuckDBPyRelation | pa.Table,
    table_name: str,
    *,
    replace: bool = False,
    temp: bool = False,
) -> duckdb.DuckDBPyRelation:
    """Materialize a DuckDB relation or PyArrow Table into a named DuckDB table safely.

    ``table_name`` is strictly validated and double-quoted via :func:`quote_identifier`
    (qualified names like ``schema.table`` are allowed when ``temp=False``).
    """
    duckdb_mod = _require_duckdb()
    quoted_target = quote_identifier(table_name, allow_qualified=not temp)
    arrow_tbl = source if hasattr(source, "column_names") and hasattr(source, "to_pydict") else _relation_to_arrow_table(cast("duckdb.DuckDBPyRelation", source))

    tmp_view = f"__rgraph_mat_{uuid.uuid4().hex}"
    quoted_tmp = quote_identifier(tmp_view, allow_qualified=False)
    create_kw = "CREATE OR REPLACE" if replace else "CREATE"
    temp_kw = " TEMP" if temp else ""
    con.register(tmp_view, arrow_tbl)
    try:
        exec_res = con.execute(f"{create_kw}{temp_kw} TABLE {quoted_target} AS SELECT * FROM {quoted_tmp}")
        complete_fn = getattr(exec_res, "complete", None)
        if callable(complete_fn):
            complete_fn()
        elif exec_res is not None:
            exec_res.fetchall()
    finally:
        err_cls: type[BaseException] = getattr(duckdb_mod, "Error", RuntimeError)
        with suppress(err_cls):
            con.unregister(tmp_view)
    return con.sql(f"SELECT * FROM {quoted_target}")


def from_relation(
    edges: duckdb.DuckDBPyRelation,
    nodes: duckdb.DuckDBPyRelation | None = None,
    *,
    src_col: str = "src",
    dst_col: str = "dst",
    type_col: str = "type",
    weight_col: str = "weight",
    ts_col: str = "timestamp",
    amount_col: str = "amount",
    key_col: str = "key",
    label_col: str = "label",
    name_col: str = "name",
    code_col: str = "code",
    score_col: str = "score",
    default_label: str = "Node",
    dataset: str = "duckdb",
    degree_penalty_alpha: float = 0.0,
) -> Snapshot:
    """Build an :class:`rgraph.Snapshot` directly from DuckDB relations via Arrow."""
    _require_duckdb()
    pa = _require_pyarrow()
    edges_tbl = _relation_to_arrow_table(edges)
    nodes_tbl = _relation_to_arrow_table(nodes) if nodes is not None else None
    return _build_snapshot_from_arrow_tables(
        pa,
        edges_tbl,
        nodes_tbl,
        src_col=src_col,
        dst_col=dst_col,
        type_col=type_col,
        weight_col=weight_col,
        ts_col=ts_col,
        amount_col=amount_col,
        key_col=key_col,
        label_col=label_col,
        name_col=name_col,
        code_col=code_col,
        score_col=score_col,
        default_label=default_label,
        dataset=dataset,
        degree_penalty_alpha=degree_penalty_alpha,
    )


def from_table(
    con: duckdb.DuckDBPyConnection,
    edges_table: str,
    nodes_table: str | None = None,
    *,
    src_col: str = "src",
    dst_col: str = "dst",
    type_col: str = "type",
    weight_col: str = "weight",
    ts_col: str = "timestamp",
    amount_col: str = "amount",
    key_col: str = "key",
    label_col: str = "label",
    name_col: str = "name",
    code_col: str = "code",
    score_col: str = "score",
    default_label: str = "Node",
    dataset: str = "duckdb",
    degree_penalty_alpha: float = 0.0,
) -> Snapshot:
    """Extract an edge table (and optional node table) from DuckDB and build a :class:`Snapshot`.

    Every table and column name is validated and quoted with :func:`quote_identifier` before
    constructing SQL, preventing identifier-based SQL injection. Only the required and matching
    optional columns are projected from the source tables.
    """
    _require_duckdb()
    pa = _require_pyarrow()

    # Validate ALL table and column identifiers upfront before issuing any SQL.
    quoted_edges_tbl = quote_identifier(edges_table, allow_qualified=True)
    for col in (src_col, dst_col, type_col, weight_col, ts_col, amount_col):
        quote_identifier(col, allow_qualified=False)
    quoted_nodes_tbl: str | None = None
    if nodes_table is not None:
        quoted_nodes_tbl = quote_identifier(nodes_table, allow_qualified=True)
        for col in (key_col, label_col, name_col, code_col, score_col):
            quote_identifier(col, allow_qualified=False)

    edge_schema_cols = list(con.sql(f"SELECT * FROM {quoted_edges_tbl} LIMIT 0").columns)
    if src_col not in edge_schema_cols or dst_col not in edge_schema_cols:
        raise ValueError(
            f"table {edges_table!r} must contain {src_col!r} and {dst_col!r}; found {edge_schema_cols}"
        )

    edge_select_cols: list[str] = [src_col]
    if dst_col != src_col:
        edge_select_cols.append(dst_col)
    for opt_col in (type_col, weight_col, ts_col, amount_col):
        if opt_col in edge_schema_cols and opt_col not in edge_select_cols:
            edge_select_cols.append(opt_col)
    edge_proj = ", ".join(quote_identifier(c, allow_qualified=False) for c in edge_select_cols)
    edges_rel = con.sql(f"SELECT {edge_proj} FROM {quoted_edges_tbl}")
    edges_tbl = _relation_to_arrow_table(edges_rel)

    nodes_tbl: pa.Table | None = None
    if quoted_nodes_tbl is not None:
        node_schema_cols = list(con.sql(f"SELECT * FROM {quoted_nodes_tbl} LIMIT 0").columns)
        if key_col not in node_schema_cols:
            raise ValueError(
                f"table {nodes_table!r} is missing required column {key_col!r}; found {node_schema_cols}"
            )
        node_select_cols: list[str] = [key_col]
        for opt_col in (label_col, name_col, code_col, score_col):
            if opt_col in node_schema_cols and opt_col not in node_select_cols:
                node_select_cols.append(opt_col)
        node_proj = ", ".join(quote_identifier(c, allow_qualified=False) for c in node_select_cols)
        nodes_rel = con.sql(f"SELECT {node_proj} FROM {quoted_nodes_tbl}")
        nodes_tbl = _relation_to_arrow_table(nodes_rel)

    return _build_snapshot_from_arrow_tables(
        pa,
        edges_tbl,
        nodes_tbl,
        src_col=src_col,
        dst_col=dst_col,
        type_col=type_col,
        weight_col=weight_col,
        ts_col=ts_col,
        amount_col=amount_col,
        key_col=key_col,
        label_col=label_col,
        name_col=name_col,
        code_col=code_col,
        score_col=score_col,
        default_label=default_label,
        dataset=dataset,
        degree_penalty_alpha=degree_penalty_alpha,
    )


def from_query(
    con: duckdb.DuckDBPyConnection,
    edges_sql: str,
    nodes_sql: str | None = None,
    *,
    src_col: str = "src",
    dst_col: str = "dst",
    type_col: str = "type",
    weight_col: str = "weight",
    ts_col: str = "timestamp",
    amount_col: str = "amount",
    key_col: str = "key",
    label_col: str = "label",
    name_col: str = "name",
    code_col: str = "code",
    score_col: str = "score",
    default_label: str = "Node",
    dataset: str = "duckdb",
    degree_penalty_alpha: float = 0.0,
) -> Snapshot:
    """Build an :class:`rgraph.Snapshot` from explicit caller-authored DuckDB SQL queries.

    For extracting named tables safely without writing SQL strings, prefer :func:`from_table`.
    """
    duckdb_mod = _require_duckdb()
    # Validate both SQL queries via DuckDB's AST parser before executing either statement.
    _validate_readonly_query(duckdb_mod, con, edges_sql, param_name="edges_sql")
    if nodes_sql is not None:
        _validate_readonly_query(duckdb_mod, con, nodes_sql, param_name="nodes_sql")

    edges_rel = con.sql(edges_sql)
    if edges_rel is None:
        raise ValueError("edges_sql did not return a tabular relation")
    nodes_rel: duckdb.DuckDBPyRelation | None = None
    if nodes_sql is not None:
        nodes_rel = con.sql(nodes_sql)
        if nodes_rel is None:
            raise ValueError("nodes_sql did not return a tabular relation")
    return from_relation(
        edges_rel,
        nodes_rel,
        src_col=src_col,
        dst_col=dst_col,
        type_col=type_col,
        weight_col=weight_col,
        ts_col=ts_col,
        amount_col=amount_col,
        key_col=key_col,
        label_col=label_col,
        name_col=name_col,
        code_col=code_col,
        score_col=score_col,
        default_label=default_label,
        dataset=dataset,
        degree_penalty_alpha=degree_penalty_alpha,
    )


def path_to_duckdb(
    con: duckdb.DuckDBPyConnection,
    result: PairResultDict,
    *,
    table: str | None = None,
    replace: bool = False,
    temp: bool = False,
) -> duckdb.DuckDBPyRelation:
    """Convert a :meth:`Snapshot.pair` result dict into a DuckDB relation (or materialized table)."""
    _require_duckdb()
    pa = _require_pyarrow()
    cols = extract_pair_columns(result)
    arrow_tbl = _build_arrow_table(
        pa,
        cols,
        {
            "step": pa.uint32(),
            "from_id": pa.uint32(),
            "from_key": pa.string(),
            "from_label": pa.string(),
            "from_name": pa.string(),
            "to_id": pa.uint32(),
            "to_key": pa.string(),
            "to_label": pa.string(),
            "to_name": pa.string(),
            "edge_type": pa.string(),
            "forward": pa.bool_(),
            "path_cost": pa.float64(),
            "path_hops": pa.uint32(),
            "attrs_json": pa.string(),
        },
    )
    return _arrow_to_relation_or_table(con, arrow_tbl, table=table, replace=replace, temp=temp)


def paths_to_duckdb(
    con: duckdb.DuckDBPyConnection,
    result: YenResultDict | EnumerateResultDict | CyclesResultDict,
    *,
    table: str | None = None,
    replace: bool = False,
    temp: bool = False,
) -> duckdb.DuckDBPyRelation:
    """Convert a ``yens``, ``shortest``, ``pattern``, or ``cycles`` result into a DuckDB relation/table."""
    _require_duckdb()
    pa = _require_pyarrow()
    cols = extract_paths_columns(result)
    arrow_tbl = _build_arrow_table(
        pa,
        cols,
        {
            "path_rank": pa.uint32(),
            "step": pa.uint32(),
            "from_id": pa.uint32(),
            "from_key": pa.string(),
            "from_label": pa.string(),
            "from_name": pa.string(),
            "to_id": pa.uint32(),
            "to_key": pa.string(),
            "to_label": pa.string(),
            "to_name": pa.string(),
            "edge_type": pa.string(),
            "forward": pa.bool_(),
            "path_cost": pa.float64(),
            "path_hops": pa.uint32(),
            "attrs_json": pa.string(),
        },
    )
    return _arrow_to_relation_or_table(con, arrow_tbl, table=table, replace=replace, temp=temp)


def ppr_to_duckdb(
    con: duckdb.DuckDBPyConnection,
    result: PprResultDict,
    *,
    table: str | None = None,
    replace: bool = False,
    temp: bool = False,
) -> duckdb.DuckDBPyRelation:
    """Convert a :meth:`Snapshot.ppr` result dict into a DuckDB relation (or materialized table)."""
    _require_duckdb()
    pa = _require_pyarrow()
    cols = extract_ppr_columns(result)
    arrow_tbl = _build_arrow_table(
        pa,
        cols,
        {
            "rank": pa.uint32(),
            "node_id": pa.uint32(),
            "label": pa.string(),
            "key": pa.string(),
            "name": pa.string(),
            "degree": pa.uint32(),
            "score": pa.float64(),
            "attrs_json": pa.string(),
        },
    )
    return _arrow_to_relation_or_table(con, arrow_tbl, table=table, replace=replace, temp=temp)


def components_to_duckdb(
    con: duckdb.DuckDBPyConnection,
    result: ComponentsResultDict,
    *,
    table: str | None = None,
    replace: bool = False,
    temp: bool = False,
) -> duckdb.DuckDBPyRelation:
    """Convert a :meth:`Snapshot.components` result dict into a DuckDB relation (or materialized table)."""
    _require_duckdb()
    pa = _require_pyarrow()
    cols = extract_components_columns(result)
    arrow_tbl = _build_arrow_table(
        pa,
        cols,
        {
            "rank": pa.uint32(),
            "root_id": pa.uint32(),
            "root_label": pa.string(),
            "root_key": pa.string(),
            "root_name": pa.string(),
            "root_degree": pa.uint32(),
            "size": pa.uint32(),
            "component_count": pa.uint32(),
            "isolated": pa.uint32(),
        },
    )
    return _arrow_to_relation_or_table(con, arrow_tbl, table=table, replace=replace, temp=temp)


def expand_to_duckdb(
    con: duckdb.DuckDBPyConnection,
    result: ExpandResultDict,
    *,
    nodes_table: str | None = None,
    edges_table: str | None = None,
    replace: bool = False,
    temp: bool = False,
) -> DuckDbExpandResult:
    """Convert an :meth:`Snapshot.expand` result into DuckDB ``nodes`` and ``edges`` relations/tables."""
    _require_duckdb()
    pa = _require_pyarrow()
    if (replace or temp) and nodes_table is None and edges_table is None:
        raise ValueError("`replace` and `temp` require `nodes_table` or `edges_table` to be specified")
    nodes_cols, edges_cols = extract_expand_columns(result)
    nodes_tbl = _build_arrow_table(
        pa,
        nodes_cols,
        {
            "node_id": pa.uint32(),
            "label": pa.string(),
            "key": pa.string(),
            "name": pa.string(),
            "degree": pa.uint32(),
            "hop": pa.uint8(),
            "attrs_json": pa.string(),
        },
    )
    edges_tbl = _build_arrow_table(
        pa,
        edges_cols,
        {
            "from_id": pa.uint32(),
            "to_id": pa.uint32(),
            "edge_type": pa.string(),
            "attrs_json": pa.string(),
        },
    )
    # Validate both target table identifiers and check for collisions before any DDL.
    _validate_expand_tables(nodes_table, edges_table, temp=temp)
    nodes_rel = (
        materialize(con, nodes_tbl, nodes_table, replace=replace, temp=temp)
        if nodes_table is not None
        else con.from_arrow(nodes_tbl)
    )
    edges_rel = (
        materialize(con, edges_tbl, edges_table, replace=replace, temp=temp)
        if edges_table is not None
        else con.from_arrow(edges_tbl)
    )
    return DuckDbExpandResult(
        nodes=nodes_rel,
        edges=edges_rel,
        node_count=int(result["nodeCount"]),
        edge_count=int(result["edgeCount"]),
        truncated=bool(result["truncated"]),
        hubs_held=int(result["hubsHeld"]),
        raw=result,
    )


def reach_to_duckdb(
    con: duckdb.DuckDBPyConnection,
    result: ReachResultDict,
    *,
    table: str | None = None,
    replace: bool = False,
    temp: bool = False,
) -> duckdb.DuckDBPyRelation:
    """Convert a :meth:`Snapshot.reach` result dict into a DuckDB relation (or materialized table)."""
    _require_duckdb()
    pa = _require_pyarrow()
    cols = extract_reach_columns(result)
    arrow_tbl = _build_arrow_table(
        pa,
        cols,
        {
            "node_id": pa.uint32(),
            "label": pa.string(),
            "key": pa.string(),
            "name": pa.string(),
            "degree": pa.uint32(),
            "cost": pa.float64(),
            "hops": pa.uint8(),
            "attrs_json": pa.string(),
        },
    )
    return _arrow_to_relation_or_table(con, arrow_tbl, table=table, replace=replace, temp=temp)


def meet_to_duckdb(
    con: duckdb.DuckDBPyConnection,
    result: MeetResultDict,
    *,
    table: str | None = None,
    replace: bool = False,
    temp: bool = False,
) -> duckdb.DuckDBPyRelation:
    """Convert a :meth:`Snapshot.meet` result dict into a DuckDB relation (or materialized table)."""
    _require_duckdb()
    pa = _require_pyarrow()
    cols = extract_meet_columns(result)
    arrow_tbl = _build_arrow_table(
        pa,
        cols,
        {
            "rank": pa.uint32(),
            "node_id": pa.uint32(),
            "label": pa.string(),
            "key": pa.string(),
            "name": pa.string(),
            "degree": pa.uint32(),
            "seeds_reached": pa.uint32(),
            "total_cost": pa.float64(),
            "max_cost": pa.float64(),
            "max_hops": pa.uint8(),
            "attrs_json": pa.string(),
        },
    )
    return _arrow_to_relation_or_table(con, arrow_tbl, table=table, replace=replace, temp=temp)


def shortest_path(
    con: duckdb.DuckDBPyConnection,
    snapshot: Snapshot,
    source: NodeRef,
    target: NodeRef,
    *,
    table: str | None = None,
    replace: bool = False,
    temp: bool = False,
    profile: str | None = None,
    max_hops: int | None = None,
    cost_cap: float | None = None,
    include_attrs: bool = False,
    direction: DirectionName | None = None,
    hub_threshold: int | None = None,
    edge_types: Sequence[str] | None = None,
    allowed_labels: Sequence[str] | None = None,
    exclude_labels: Sequence[str] | None = None,
    predicate: EdgePredicate | EdgePredicateDict | None = None,
    temporal: TemporalBounds | TemporalBoundsDict | None = None,
    hop_template: HopTemplate | Sequence[HopStage | HopStageDict] | str | None = None,
    delta: DeltaOverlay | DeltaMutationDict | None = None,
) -> duckdb.DuckDBPyRelation:
    """Run :meth:`Snapshot.pair` and return the path hops as a DuckDB relation or table."""
    _require_duckdb()
    if table is not None:
        quote_identifier(table, allow_qualified=not temp)
    res = snapshot.pair(
        source,
        target,
        profile=profile,
        max_hops=max_hops,
        cost_cap=cost_cap,
        include_attrs=include_attrs,
        direction=direction,
        hub_threshold=hub_threshold,
        edge_types=edge_types,
        allowed_labels=allowed_labels,
        exclude_labels=exclude_labels,
        predicate=predicate,
        temporal=temporal,
        hop_template=hop_template,
        delta=delta,
    )
    return path_to_duckdb(con, res, table=table, replace=replace, temp=temp)


def yens(
    con: duckdb.DuckDBPyConnection,
    snapshot: Snapshot,
    source: NodeRef,
    target: NodeRef,
    *,
    k: int = 5,
    table: str | None = None,
    replace: bool = False,
    temp: bool = False,
    profile: str | None = None,
    max_hops: int | None = None,
    cost_cap: float | None = None,
    include_attrs: bool = False,
    direction: DirectionName | None = None,
    hub_threshold: int | None = None,
    edge_types: Sequence[str] | None = None,
    allowed_labels: Sequence[str] | None = None,
    exclude_labels: Sequence[str] | None = None,
    predicate: EdgePredicate | EdgePredicateDict | None = None,
    temporal: TemporalBounds | TemporalBoundsDict | None = None,
    hop_template: HopTemplate | Sequence[HopStage | HopStageDict] | str | None = None,
    delta: DeltaOverlay | DeltaMutationDict | None = None,
) -> duckdb.DuckDBPyRelation:
    """Run :meth:`Snapshot.yens` and return ranked path hops as a DuckDB relation or table."""
    _require_duckdb()
    if table is not None:
        quote_identifier(table, allow_qualified=not temp)
    res = snapshot.yens(
        source,
        target,
        k=k,
        profile=profile,
        max_hops=max_hops,
        cost_cap=cost_cap,
        include_attrs=include_attrs,
        direction=direction,
        hub_threshold=hub_threshold,
        edge_types=edge_types,
        allowed_labels=allowed_labels,
        exclude_labels=exclude_labels,
        predicate=predicate,
        temporal=temporal,
        hop_template=hop_template,
        delta=delta,
    )
    return paths_to_duckdb(con, res, table=table, replace=replace, temp=temp)


def ppr(
    con: duckdb.DuckDBPyConnection,
    snapshot: Snapshot,
    seeds: Iterable[NodeRef],
    *,
    table: str | None = None,
    replace: bool = False,
    temp: bool = False,
    profile: str | None = None,
    alpha: float = 0.15,
    eps: float = 1e-4,
    limit: int = 50,
    include_attrs: bool = False,
    direction: DirectionName | None = None,
    hub_threshold: int | None = None,
    edge_types: Sequence[str] | None = None,
    allowed_labels: Sequence[str] | None = None,
    exclude_labels: Sequence[str] | None = None,
    predicate: EdgePredicate | EdgePredicateDict | None = None,
    temporal: TemporalBounds | TemporalBoundsDict | None = None,
    delta: DeltaOverlay | DeltaMutationDict | None = None,
) -> duckdb.DuckDBPyRelation:
    """Run :meth:`Snapshot.ppr` and return Personalized PageRank scores as a DuckDB relation or table."""
    _require_duckdb()
    if table is not None:
        quote_identifier(table, allow_qualified=not temp)
    res = snapshot.ppr(
        seeds,
        profile=profile,
        alpha=alpha,
        eps=eps,
        limit=limit,
        include_attrs=include_attrs,
        direction=direction,
        hub_threshold=hub_threshold,
        edge_types=edge_types,
        allowed_labels=allowed_labels,
        exclude_labels=exclude_labels,
        predicate=predicate,
        temporal=temporal,
        delta=delta,
    )
    return ppr_to_duckdb(con, res, table=table, replace=replace, temp=temp)


def components(
    con: duckdb.DuckDBPyConnection,
    snapshot: Snapshot,
    *,
    top: int = 10,
    table: str | None = None,
    replace: bool = False,
    temp: bool = False,
    profile: str | None = None,
    direction: DirectionName | None = None,
    hub_threshold: int | None = None,
    edge_types: Sequence[str] | None = None,
    allowed_labels: Sequence[str] | None = None,
    exclude_labels: Sequence[str] | None = None,
    predicate: EdgePredicate | EdgePredicateDict | None = None,
    temporal: TemporalBounds | TemporalBoundsDict | None = None,
    delta: DeltaOverlay | DeltaMutationDict | None = None,
) -> duckdb.DuckDBPyRelation:
    """Run :meth:`Snapshot.components` and return largest components as a DuckDB relation or table."""
    _require_duckdb()
    if table is not None:
        quote_identifier(table, allow_qualified=not temp)
    res = snapshot.components(
        top=top,
        profile=profile,
        direction=direction,
        hub_threshold=hub_threshold,
        edge_types=edge_types,
        allowed_labels=allowed_labels,
        exclude_labels=exclude_labels,
        predicate=predicate,
        temporal=temporal,
        delta=delta,
    )
    return components_to_duckdb(con, res, table=table, replace=replace, temp=temp)


def expand(
    con: duckdb.DuckDBPyConnection,
    snapshot: Snapshot,
    source: NodeRef,
    *,
    depth: int = 2,
    limit: int = 200,
    nodes_table: str | None = None,
    edges_table: str | None = None,
    replace: bool = False,
    temp: bool = False,
    profile: str | None = None,
    include_attrs: bool = False,
    direction: DirectionName | None = None,
    hub_threshold: int | None = None,
    edge_types: Sequence[str] | None = None,
    allowed_labels: Sequence[str] | None = None,
    exclude_labels: Sequence[str] | None = None,
    predicate: EdgePredicate | EdgePredicateDict | None = None,
    temporal: TemporalBounds | TemporalBoundsDict | None = None,
    delta: DeltaOverlay | DeltaMutationDict | None = None,
) -> DuckDbExpandResult:
    """Run :meth:`Snapshot.expand` and return DuckDB ``nodes`` and ``edges`` relations or tables."""
    _require_duckdb()
    _validate_expand_tables(nodes_table, edges_table, temp=temp)
    res = snapshot.expand(
        source,
        depth=depth,
        limit=limit,
        profile=profile,
        include_attrs=include_attrs,
        direction=direction,
        hub_threshold=hub_threshold,
        edge_types=edge_types,
        allowed_labels=allowed_labels,
        exclude_labels=exclude_labels,
        predicate=predicate,
        temporal=temporal,
        delta=delta,
    )
    return expand_to_duckdb(
        con,
        res,
        nodes_table=nodes_table,
        edges_table=edges_table,
        replace=replace,
        temp=temp,
    )


def reach(
    con: duckdb.DuckDBPyConnection,
    snapshot: Snapshot,
    source: NodeRef,
    *,
    table: str | None = None,
    replace: bool = False,
    temp: bool = False,
    profile: str | None = None,
    max_hops: int | None = None,
    cost_cap: float | None = None,
    limit: int = 200,
    include_attrs: bool = False,
    direction: DirectionName | None = None,
    hub_threshold: int | None = None,
    edge_types: Sequence[str] | None = None,
    allowed_labels: Sequence[str] | None = None,
    exclude_labels: Sequence[str] | None = None,
    predicate: EdgePredicate | EdgePredicateDict | None = None,
    temporal: TemporalBounds | TemporalBoundsDict | None = None,
    hop_template: HopTemplate | Sequence[HopStage | HopStageDict] | str | None = None,
    delta: DeltaOverlay | DeltaMutationDict | None = None,
) -> duckdb.DuckDBPyRelation:
    """Run :meth:`Snapshot.reach` and return reachable nodes as a DuckDB relation or table."""
    _require_duckdb()
    if table is not None:
        quote_identifier(table, allow_qualified=not temp)
    res = snapshot.reach(
        source,
        profile=profile,
        max_hops=max_hops,
        cost_cap=cost_cap,
        limit=limit,
        include_attrs=include_attrs,
        direction=direction,
        hub_threshold=hub_threshold,
        edge_types=edge_types,
        allowed_labels=allowed_labels,
        exclude_labels=exclude_labels,
        predicate=predicate,
        temporal=temporal,
        hop_template=hop_template,
        delta=delta,
    )
    return reach_to_duckdb(con, res, table=table, replace=replace, temp=temp)


def meet(
    con: duckdb.DuckDBPyConnection,
    snapshot: Snapshot,
    seeds: Iterable[NodeRef],
    *,
    table: str | None = None,
    replace: bool = False,
    temp: bool = False,
    profile: str | None = None,
    max_hops: int | None = None,
    cost_cap: float | None = None,
    min_seeds: int = 2,
    limit: int = 100,
    include_attrs: bool = False,
    direction: DirectionName | None = None,
    hub_threshold: int | None = None,
    edge_types: Sequence[str] | None = None,
    allowed_labels: Sequence[str] | None = None,
    exclude_labels: Sequence[str] | None = None,
    predicate: EdgePredicate | EdgePredicateDict | None = None,
    temporal: TemporalBounds | TemporalBoundsDict | None = None,
    delta: DeltaOverlay | DeltaMutationDict | None = None,
) -> duckdb.DuckDBPyRelation:
    """Run :meth:`Snapshot.meet` and return bridge nodes as a DuckDB relation or table."""
    _require_duckdb()
    if table is not None:
        quote_identifier(table, allow_qualified=not temp)
    res = snapshot.meet(
        seeds,
        profile=profile,
        max_hops=max_hops,
        cost_cap=cost_cap,
        min_seeds=min_seeds,
        limit=limit,
        include_attrs=include_attrs,
        direction=direction,
        hub_threshold=hub_threshold,
        edge_types=edge_types,
        allowed_labels=allowed_labels,
        exclude_labels=exclude_labels,
        predicate=predicate,
        temporal=temporal,
        delta=delta,
    )
    return meet_to_duckdb(con, res, table=table, replace=replace, temp=temp)


def cycles(
    con: duckdb.DuckDBPyConnection,
    snapshot: Snapshot,
    seed: NodeRef,
    *,
    table: str | None = None,
    replace: bool = False,
    temp: bool = False,
    profile: str | None = None,
    min_hops: int = 2,
    max_hops: int | None = None,
    cost_cap: float | None = None,
    limit: int = 50,
    include_attrs: bool = False,
    direction: DirectionName | None = None,
    hub_threshold: int | None = None,
    edge_types: Sequence[str] | None = None,
    allowed_labels: Sequence[str] | None = None,
    exclude_labels: Sequence[str] | None = None,
    predicate: EdgePredicate | EdgePredicateDict | None = None,
    temporal: TemporalBounds | TemporalBoundsDict | None = None,
    delta: DeltaOverlay | DeltaMutationDict | None = None,
) -> duckdb.DuckDBPyRelation:
    """Run :meth:`Snapshot.cycles` and return detected cycle hops as a DuckDB relation or table."""
    _require_duckdb()
    if table is not None:
        quote_identifier(table, allow_qualified=not temp)
    res = snapshot.cycles(
        seed,
        profile=profile,
        min_hops=min_hops,
        max_hops=max_hops,
        cost_cap=cost_cap,
        limit=limit,
        include_attrs=include_attrs,
        direction=direction,
        hub_threshold=hub_threshold,
        edge_types=edge_types,
        allowed_labels=allowed_labels,
        exclude_labels=exclude_labels,
        predicate=predicate,
        temporal=temporal,
        delta=delta,
    )
    return paths_to_duckdb(con, res, table=table, replace=replace, temp=temp)
