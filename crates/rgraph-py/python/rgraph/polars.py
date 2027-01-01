"""Native Polars integration for ``rgraph`` with zero-copy Arrow interop.

Polars is imported lazily so ``import rgraph`` and ``import rgraph.polars`` succeed
without ``polars`` installed; calling any integration function raises a clear
:class:`ImportError` with installation instructions when Polars is absent.
"""

from __future__ import annotations

import threading
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast
from weakref import WeakSet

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
    import polars as pl  # ty: ignore[import-not-found]

__all__ = [
    "PolarsExpandResult",
    "RgraphDataFrameNamespace",
    "components",
    "components_to_polars",
    "cycles",
    "expand",
    "expand_to_polars",
    "from_edges",
    "from_polars",
    "meet",
    "meet_to_polars",
    "path_to_polars",
    "paths_to_polars",
    "ppr",
    "ppr_to_polars",
    "reach",
    "reach_to_polars",
    "register_polars_namespace",
    "shortest_path",
    "yens",
]

_REGISTERED_DF_CLASSES: WeakSet[type[object]] = WeakSet()
_NAMESPACE_LOCK = threading.Lock()


def _require_polars() -> Any:
    try:
        import polars as pl  # type: ignore[import-not-found]  # ty: ignore[import-not-found]
    except ImportError as exc:
        raise ImportError(
            "polars is required for rgraph.polars; install with `pip install 'rgraph-py[polars]'`"
        ) from exc
    return pl


def _collect_frame(pl: Any, frame: pl.DataFrame | pl.LazyFrame, *, param_name: str) -> pl.DataFrame:
    if isinstance(frame, pl.DataFrame):
        return frame
    if isinstance(frame, pl.LazyFrame):
        return frame.collect()
    raise TypeError(
        f"expected a polars.DataFrame or polars.LazyFrame for `{param_name}`, got {type(frame).__name__}"
    )


def _polars_to_tabular(df: Any) -> TabularInput:
    """Convert a Polars DataFrame to a zero-copy PyArrow Table when PyArrow is installed,
    falling back to ``to_dict(as_series=False)`` when PyArrow is absent."""
    to_arrow = getattr(df, "to_arrow", None)
    if callable(to_arrow):
        try:
            return cast(TabularInput, to_arrow())
        except ImportError:
            pass
    return cast(TabularInput, df.to_dict(as_series=False))


def _check_no_null_or_nan(series: Any, *, col_name: str, frame_name: str) -> None:
    if series.null_count() > 0:
        raise ValueError(f"{frame_name} column {col_name!r} must not contain null values")
    dtype = getattr(series, "dtype", None)
    is_float = getattr(dtype, "is_float", None)
    if callable(is_float) and bool(is_float()) and int(series.is_nan().sum()) > 0:
        raise ValueError(f"{frame_name} column {col_name!r} must not contain NaN values")


def _derive_nodes_frame(
    pl: Any,
    edges_df: pl.DataFrame,
    *,
    src_col: str,
    dst_col: str,
    key_col: str,
    label_col: str,
    name_col: str,
    default_label: str,
) -> pl.DataFrame:
    if edges_df.height == 0:
        return pl.DataFrame(
            {
                key_col: pl.Series(key_col, [], dtype=pl.String),
                label_col: pl.Series(label_col, [], dtype=pl.String),
                name_col: pl.Series(name_col, [], dtype=pl.String),
            }
        )
    src_series = edges_df.select(pl.col(src_col).cast(pl.String).alias(key_col))
    dst_series = edges_df.select(pl.col(dst_col).cast(pl.String).alias(key_col))
    keys_df = pl.concat([src_series, dst_series], how="vertical").unique(maintain_order=True)
    return keys_df.with_columns(
        pl.lit(default_label, dtype=pl.String).alias(label_col),
        pl.col(key_col).alias(name_col),
    )


def _build_df(pl: Any, columns: dict[str, list[object]], dtypes: dict[str, Any]) -> pl.DataFrame:
    return pl.DataFrame(
        {name: pl.Series(name, columns[name], dtype=dtype) for name, dtype in dtypes.items()}
    )


@dataclass(frozen=True)
class PolarsExpandResult:
    """Induced neighbourhood expansion result with typed Polars ``nodes`` and ``edges`` DataFrames."""

    nodes: pl.DataFrame
    edges: pl.DataFrame
    node_count: int
    edge_count: int
    truncated: bool
    hubs_held: int
    raw: ExpandResultDict


def from_edges(
    edges: pl.DataFrame | pl.LazyFrame,
    nodes: pl.DataFrame | pl.LazyFrame | None = None,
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
    dataset: str = "polars",
    degree_penalty_alpha: float = 0.0,
) -> Snapshot:
    """Build an :class:`rgraph.Snapshot` from a Polars ``DataFrame`` or ``LazyFrame`` of edges.

    When ``nodes`` is omitted, unique node keys are derived deterministically from
    ``src_col`` and ``dst_col`` with ``label = default_label`` and ``name = key``.
    Uses zero-copy Arrow transfer when ``pyarrow`` is available.
    """
    pl = _require_polars()
    edges_df = _collect_frame(pl, edges, param_name="edges")

    if src_col not in edges_df.columns or dst_col not in edges_df.columns:
        raise ValueError(
            f"edges frame must contain {src_col!r} and {dst_col!r}; found {list(edges_df.columns)}"
        )
    _check_no_null_or_nan(edges_df[src_col], col_name=src_col, frame_name="edges")
    _check_no_null_or_nan(edges_df[dst_col], col_name=dst_col, frame_name="edges")

    if nodes is None:
        nodes_df = _derive_nodes_frame(
            pl,
            edges_df,
            src_col=src_col,
            dst_col=dst_col,
            key_col=key_col,
            label_col=label_col,
            name_col=name_col,
            default_label=default_label,
        )
    else:
        nodes_df = _collect_frame(pl, nodes, param_name="nodes")
        if key_col not in nodes_df.columns:
            raise ValueError(
                f"nodes frame is missing required column {key_col!r}; found {list(nodes_df.columns)}"
            )
        _check_no_null_or_nan(nodes_df[key_col], col_name=key_col, frame_name="nodes")

    return rgraph.from_arrow(
        _polars_to_tabular(nodes_df),
        _polars_to_tabular(edges_df),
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


def from_polars(
    nodes: pl.DataFrame | pl.LazyFrame,
    edges: pl.DataFrame | pl.LazyFrame,
    *,
    key_col: str = "key",
    label_col: str = "label",
    name_col: str = "name",
    src_col: str = "src",
    dst_col: str = "dst",
    type_col: str = "type",
    weight_col: str = "weight",
    ts_col: str = "timestamp",
    amount_col: str = "amount",
    code_col: str = "code",
    score_col: str = "score",
    dataset: str = "polars",
    degree_penalty_alpha: float = 0.0,
) -> Snapshot:
    """Build an :class:`rgraph.Snapshot` from explicit ``nodes`` and ``edges`` Polars frames."""
    return from_edges(
        edges,
        nodes,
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
        dataset=dataset,
        degree_penalty_alpha=degree_penalty_alpha,
    )


def path_to_polars(result: PairResultDict) -> pl.DataFrame:
    """Convert a :meth:`rgraph.Snapshot.pair` result dict into a typed hop-level Polars DataFrame."""
    pl = _require_polars()
    cols = extract_pair_columns(result)
    return _build_df(
        pl,
        cols,
        {
            "step": pl.UInt32,
            "from_id": pl.UInt32,
            "from_key": pl.String,
            "from_label": pl.String,
            "from_name": pl.String,
            "to_id": pl.UInt32,
            "to_key": pl.String,
            "to_label": pl.String,
            "to_name": pl.String,
            "edge_type": pl.String,
            "forward": pl.Boolean,
            "path_cost": pl.Float64,
            "path_hops": pl.UInt32,
            "attrs_json": pl.String,
        },
    )


def paths_to_polars(
    result: YenResultDict | EnumerateResultDict | CyclesResultDict,
) -> pl.DataFrame:
    """Convert a ``yens``, ``shortest``, ``pattern``, or ``cycles`` result dict into a Polars DataFrame."""
    pl = _require_polars()
    cols = extract_paths_columns(result)
    return _build_df(
        pl,
        cols,
        {
            "path_rank": pl.UInt32,
            "step": pl.UInt32,
            "from_id": pl.UInt32,
            "from_key": pl.String,
            "from_label": pl.String,
            "from_name": pl.String,
            "to_id": pl.UInt32,
            "to_key": pl.String,
            "to_label": pl.String,
            "to_name": pl.String,
            "edge_type": pl.String,
            "forward": pl.Boolean,
            "path_cost": pl.Float64,
            "path_hops": pl.UInt32,
            "attrs_json": pl.String,
        },
    )


def ppr_to_polars(result: PprResultDict) -> pl.DataFrame:
    """Convert a :meth:`rgraph.Snapshot.ppr` result dict into a typed Polars DataFrame."""
    pl = _require_polars()
    cols = extract_ppr_columns(result)
    return _build_df(
        pl,
        cols,
        {
            "rank": pl.UInt32,
            "node_id": pl.UInt32,
            "label": pl.String,
            "key": pl.String,
            "name": pl.String,
            "degree": pl.UInt32,
            "score": pl.Float64,
            "attrs_json": pl.String,
        },
    )


def components_to_polars(result: ComponentsResultDict) -> pl.DataFrame:
    """Convert a :meth:`rgraph.Snapshot.components` result dict into a typed Polars DataFrame."""
    pl = _require_polars()
    cols = extract_components_columns(result)
    return _build_df(
        pl,
        cols,
        {
            "rank": pl.UInt32,
            "root_id": pl.UInt32,
            "root_label": pl.String,
            "root_key": pl.String,
            "root_name": pl.String,
            "root_degree": pl.UInt32,
            "size": pl.UInt32,
            "component_count": pl.UInt32,
            "isolated": pl.UInt32,
        },
    )


def expand_to_polars(result: ExpandResultDict) -> PolarsExpandResult:
    """Convert an :meth:`rgraph.Snapshot.expand` result dict into a :class:`PolarsExpandResult`."""
    pl = _require_polars()
    nodes_cols, edges_cols = extract_expand_columns(result)
    nodes_df = _build_df(
        pl,
        nodes_cols,
        {
            "node_id": pl.UInt32,
            "label": pl.String,
            "key": pl.String,
            "name": pl.String,
            "degree": pl.UInt32,
            "hop": pl.UInt8,
            "attrs_json": pl.String,
        },
    )
    edges_df = _build_df(
        pl,
        edges_cols,
        {
            "from_id": pl.UInt32,
            "to_id": pl.UInt32,
            "edge_type": pl.String,
            "attrs_json": pl.String,
        },
    )
    return PolarsExpandResult(
        nodes=nodes_df,
        edges=edges_df,
        node_count=int(result["nodeCount"]),
        edge_count=int(result["edgeCount"]),
        truncated=bool(result["truncated"]),
        hubs_held=int(result["hubsHeld"]),
        raw=result,
    )


def reach_to_polars(result: ReachResultDict) -> pl.DataFrame:
    """Convert a :meth:`rgraph.Snapshot.reach` result dict into a typed Polars DataFrame."""
    pl = _require_polars()
    cols = extract_reach_columns(result)
    return _build_df(
        pl,
        cols,
        {
            "node_id": pl.UInt32,
            "label": pl.String,
            "key": pl.String,
            "name": pl.String,
            "degree": pl.UInt32,
            "cost": pl.Float64,
            "hops": pl.UInt8,
            "attrs_json": pl.String,
        },
    )


def meet_to_polars(result: MeetResultDict) -> pl.DataFrame:
    """Convert a :meth:`rgraph.Snapshot.meet` result dict into a typed Polars DataFrame."""
    pl = _require_polars()
    cols = extract_meet_columns(result)
    return _build_df(
        pl,
        cols,
        {
            "rank": pl.UInt32,
            "node_id": pl.UInt32,
            "label": pl.String,
            "key": pl.String,
            "name": pl.String,
            "degree": pl.UInt32,
            "seeds_reached": pl.UInt32,
            "total_cost": pl.Float64,
            "max_cost": pl.Float64,
            "max_hops": pl.UInt8,
            "attrs_json": pl.String,
        },
    )


def shortest_path(
    snapshot: Snapshot,
    source: NodeRef,
    target: NodeRef,
    *,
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
) -> pl.DataFrame:
    """Run :meth:`Snapshot.pair` and return the reconstructed path hops as a Polars DataFrame."""
    _require_polars()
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
    return path_to_polars(res)


def yens(
    snapshot: Snapshot,
    source: NodeRef,
    target: NodeRef,
    *,
    k: int = 5,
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
) -> pl.DataFrame:
    """Run :meth:`Snapshot.yens` and return all ranked path hops as a Polars DataFrame."""
    _require_polars()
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
    return paths_to_polars(res)


def ppr(
    snapshot: Snapshot,
    seeds: Iterable[NodeRef],
    *,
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
) -> pl.DataFrame:
    """Run :meth:`Snapshot.ppr` and return ranked Personalized PageRank scores as a Polars DataFrame."""
    _require_polars()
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
    return ppr_to_polars(res)


def components(
    snapshot: Snapshot,
    *,
    top: int = 10,
    profile: str | None = None,
    direction: DirectionName | None = None,
    hub_threshold: int | None = None,
    edge_types: Sequence[str] | None = None,
    allowed_labels: Sequence[str] | None = None,
    exclude_labels: Sequence[str] | None = None,
    predicate: EdgePredicate | EdgePredicateDict | None = None,
    temporal: TemporalBounds | TemporalBoundsDict | None = None,
    delta: DeltaOverlay | DeltaMutationDict | None = None,
) -> pl.DataFrame:
    """Run :meth:`Snapshot.components` and return the largest components as a Polars DataFrame."""
    _require_polars()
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
    return components_to_polars(res)


def expand(
    snapshot: Snapshot,
    source: NodeRef,
    *,
    depth: int = 2,
    limit: int = 200,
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
) -> PolarsExpandResult:
    """Run :meth:`Snapshot.expand` and return typed Polars ``nodes`` and ``edges`` DataFrames."""
    _require_polars()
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
    return expand_to_polars(res)


def reach(
    snapshot: Snapshot,
    source: NodeRef,
    *,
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
) -> pl.DataFrame:
    """Run :meth:`Snapshot.reach` and return reachable nodes as a Polars DataFrame."""
    _require_polars()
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
    return reach_to_polars(res)


def meet(
    snapshot: Snapshot,
    seeds: Iterable[NodeRef],
    *,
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
) -> pl.DataFrame:
    """Run :meth:`Snapshot.meet` and return meeting-point bridge nodes as a Polars DataFrame."""
    _require_polars()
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
    return meet_to_polars(res)


def cycles(
    snapshot: Snapshot,
    seed: NodeRef,
    *,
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
) -> pl.DataFrame:
    """Run :meth:`Snapshot.cycles` and return detected cycle hops as a Polars DataFrame."""
    _require_polars()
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
    return paths_to_polars(res)


class RgraphDataFrameNamespace:
    """Polars DataFrame namespace registered under ``df.rgraph`` for edge DataFrames."""

    def __init__(self, df: pl.DataFrame) -> None:
        self._df = df

    def to_snapshot(
        self,
        nodes: pl.DataFrame | pl.LazyFrame | None = None,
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
        dataset: str = "polars",
        degree_penalty_alpha: float = 0.0,
    ) -> Snapshot:
        """Build an :class:`rgraph.Snapshot` treating this DataFrame as the edge table."""
        return from_edges(
            self._df,
            nodes,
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


def register_polars_namespace() -> None:
    """Register the ``df.rgraph`` DataFrame namespace on Polars (idempotent and thread-safe)."""
    pl = _require_polars()
    df_cls = pl.DataFrame
    with _NAMESPACE_LOCK:
        if df_cls in _REGISTERED_DF_CLASSES:
            return
        pl.api.register_dataframe_namespace("rgraph")(RgraphDataFrameNamespace)
        _REGISTERED_DF_CLASSES.add(df_cls)
