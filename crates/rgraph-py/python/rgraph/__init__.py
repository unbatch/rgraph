"""Python bindings for rgraph — zero-copy mmap CSR graph search & analytics engine."""

from __future__ import annotations

import datetime
import json
import math
import os
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Final,
    Literal,
    TypedDict,
    TypeVar,
    Union,
    cast,
    overload,
)

from . import _rgraph
from ._types import (
    AttrMap,
    AttrScalar,
    AttrValue,
    ComponentEntryDict,
    ComponentsNumpyDict,
    ComponentsResultDict,
    CyclesResultDict,
    DeltaAddEdgeDict,
    DeltaDeleteEdgeDict,
    DeltaMutationDict,
    DeltaPatchNodeDict,
    DeltaStatsDict,
    DirectionName,
    EdgePredicateDict,
    EdgeTypeSpecDict,
    EnumerateResultDict,
    ExpandEdgeDict,
    ExpandNodeDict,
    ExpandResultDict,
    GraphResultDict,
    HopEdgeDict,
    HopStageDict,
    HotColScope,
    HotColType,
    LabelSpecDict,
    MeetBridgeDict,
    MeetLegDict,
    MeetResultDict,
    NamedHotPredicateDict,
    NodeDict,
    NodeRef,
    NumpyResultDict,
    NumpyResultInput,
    PairResultDict,
    PathDict,
    PprNumpyDict,
    PprResultDict,
    PprScoreDict,
    ProfileDirection,
    ProfileSpecDict,
    ReachEntryDict,
    ReachNumpyDict,
    ReachResultDict,
    SchemaDict,
    SearchStatsDict,
    SnapshotInfoDict,
    TabularInput,
    TemporalBoundsDict,
    VerifyMode,
    YenResultDict,
    YenStatsDict,
    _HasArrowCStream,
    _HasToDictAsSeries,
    _HasToDictOrient,
    _HasToPydict,
)

if TYPE_CHECKING:
    from ._types import NxDiGraph, NxMultiDiGraph

__version__: Final[str] = _rgraph.__version__
__all__ = [
    "AttrMap",
    "AttrScalar",
    "AttrValue",
    "ComponentEntryDict",
    "ComponentsNumpyDict",
    "ComponentsResultDict",
    "CyclesResultDict",
    "DeltaAddEdgeDict",
    "DeltaDeleteEdgeDict",
    "DeltaMutationDict",
    "DeltaOverlay",
    "DeltaPatchNodeDict",
    "DeltaStatsDict",
    "DirectionName",
    "EdgePredicate",
    "EdgePredicateDict",
    "EdgeTypeSpecDict",
    "EnumerateResultDict",
    "ExpandEdgeDict",
    "ExpandNodeDict",
    "ExpandResultDict",
    "GraphResultDict",
    "HopEdgeDict",
    "HopStage",
    "HopStageDict",
    "HopTemplate",
    "HotColScope",
    "HotColType",
    "LabelSpecDict",
    "MeetBridgeDict",
    "MeetLegDict",
    "MeetResultDict",
    "NamedHotPredicate",
    "NamedHotPredicateDict",
    "NodeDict",
    "NodeRef",
    "NumpyResultDict",
    "NumpyResultInput",
    "PairResultDict",
    "PathDict",
    "PprNumpyDict",
    "PprResultDict",
    "PprScoreDict",
    "ProfileDirection",
    "ProfileSpecDict",
    "ReachEntryDict",
    "ReachNumpyDict",
    "ReachResultDict",
    "SchemaDict",
    "SearchStatsDict",
    "Snapshot",
    "SnapshotInfoDict",
    "TabularInput",
    "TemporalBounds",
    "TemporalBoundsDict",
    "VerifyMode",
    "YenResultDict",
    "YenStatsDict",
    "__version__",
    "from_arrow",
    "to_mermaid",
    "to_networkx",
    "to_numpy",
]

_DeltaT = TypeVar("_DeltaT", bound="DeltaOverlay")
_SnapT = TypeVar("_SnapT", bound="Snapshot")
_PathInput = Union[str, os.PathLike[str]]


class _QueryOptionsDict(TypedDict, total=False):
    direction: DirectionName
    hubThreshold: int
    edgeTypes: list[str]
    allowedLabels: list[str]
    excludeLabels: list[str]
    predicate: EdgePredicateDict
    temporal: TemporalBoundsDict
    hopTemplate: str | list[HopStageDict]


@dataclass(frozen=True)
class NamedHotPredicate:
    """Predicate clause targeting an extensible RGRAPH01 named typed hot column."""

    name: str
    scope: HotColScope
    col_type: HotColType | None = None
    min_val: int | float | None = None
    max_val: int | float | None = None
    values: Sequence[int] | None = None

    def to_dict(self) -> NamedHotPredicateDict:
        out: NamedHotPredicateDict = {"name": str(self.name), "scope": self.scope}
        if self.col_type is not None:
            out["type"] = self.col_type
        if self.min_val is not None:
            out["min"] = self.min_val
        if self.max_val is not None:
            out["max"] = self.max_val
        if self.values is not None:
            out["in"] = [int(v) for v in self.values]
        return out


@dataclass(frozen=True)
class EdgePredicate:
    """Hot-column pushdown filters evaluated directly inside CSR search loops."""

    min_ts: int | None = None
    max_ts: int | None = None
    min_amount: float | None = None
    max_amount: float | None = None
    allowed_node_codes: Sequence[int] | None = None
    min_node_score: float | None = None
    max_node_score: float | None = None
    named: Sequence[NamedHotPredicate | NamedHotPredicateDict] | None = None

    def to_dict(self) -> EdgePredicateDict:
        out: EdgePredicateDict = {}
        if self.min_ts is not None:
            out["minTs"] = int(self.min_ts)
        if self.max_ts is not None:
            out["maxTs"] = int(self.max_ts)
        if self.min_amount is not None:
            out["minAmount"] = float(self.min_amount)
        if self.max_amount is not None:
            out["maxAmount"] = float(self.max_amount)
        if self.allowed_node_codes is not None:
            out["allowedNodeCodes"] = [int(c) for c in self.allowed_node_codes]
        if self.min_node_score is not None:
            out["minNodeScore"] = float(self.min_node_score)
        if self.max_node_score is not None:
            out["maxNodeScore"] = float(self.max_node_score)
        if self.named is not None:
            out["named"] = [
                n.to_dict() if isinstance(n, NamedHotPredicate) else cast(NamedHotPredicateDict, dict(n))
                for n in self.named
            ]
        return out


@dataclass(frozen=True)
class TemporalBounds:
    """Chronological monotonicity, timestamp range, and inter-hop transfer gap bounds."""

    monotonic: bool = False
    min_ts: int | None = None
    max_ts: int | None = None
    min_gap: int | None = None
    max_gap: int | None = None

    def to_dict(self) -> TemporalBoundsDict:
        out: TemporalBoundsDict = {}
        if self.monotonic:
            out["monotonic"] = True
        if self.min_ts is not None:
            out["minTs"] = int(self.min_ts)
        if self.max_ts is not None:
            out["maxTs"] = int(self.max_ts)
        if self.min_gap is not None:
            out["minGap"] = int(self.min_gap)
        if self.max_gap is not None:
            out["maxGap"] = int(self.max_gap)
        return out


@dataclass(frozen=True)
class HopStage:
    """Per-hop edge-type and target-label constraint inside a :class:`HopTemplate`."""

    edge_types: Sequence[str] | None = None
    target_labels: Sequence[str] | None = None

    def to_dict(self) -> HopStageDict:
        out: HopStageDict = {}
        if self.edge_types is not None:
            out["edgeTypes"] = [str(e) for e in self.edge_types]
        if self.target_labels is not None:
            out["targetLabels"] = [str(lbl) for lbl in self.target_labels]
        return out


@dataclass(frozen=True)
class HopTemplate:
    """Ordered sequence of :class:`HopStage` constraints or a compact CLI template spec string."""

    stages: Sequence[HopStage] | str = field(default_factory=tuple)

    def to_wire(self) -> str | list[HopStageDict]:
        if isinstance(self.stages, str):
            return self.stages
        return [st.to_dict() for st in self.stages]


class DeltaOverlay:
    """Composable in-memory CDC mutation batch (edge additions, tombstones, node attribute patches).

    Can be applied persistently to a :class:`Snapshot` via :meth:`Snapshot.apply_delta`,
    or passed per-query via ``delta=...`` without mutating the snapshot's attached overlay.
    """

    def __init__(
        self,
        *,
        add_edges: Sequence[DeltaAddEdgeDict] | None = None,
        delete_edges: Sequence[DeltaDeleteEdgeDict] | None = None,
        patch_nodes: Sequence[DeltaPatchNodeDict] | None = None,
    ) -> None:
        self._add_edges: list[DeltaAddEdgeDict] = [
            cast(DeltaAddEdgeDict, dict(e)) for e in (add_edges or ())
        ]
        self._delete_edges: list[DeltaDeleteEdgeDict] = [
            cast(DeltaDeleteEdgeDict, dict(e)) for e in (delete_edges or ())
        ]
        self._patch_nodes: list[DeltaPatchNodeDict] = [
            cast(DeltaPatchNodeDict, dict(n)) for n in (patch_nodes or ())
        ]

    def add_edge(
        self: _DeltaT,
        src: NodeRef,
        dst: NodeRef,
        edge_type: str,
        *,
        weight: float | None = None,
        timestamp: int | None = None,
        amount: float | None = None,
    ) -> _DeltaT:
        entry: DeltaAddEdgeDict = {
            "from": _delta_ref(src),
            "to": _delta_ref(dst),
            "edgeType": str(edge_type),
        }
        if weight is not None:
            entry["weight"] = float(weight)
        if timestamp is not None:
            entry["timestamp"] = int(timestamp)
        if amount is not None:
            entry["amount"] = float(amount)
        self._add_edges.append(entry)
        return self

    def delete_edge(self: _DeltaT, src: NodeRef, dst: NodeRef, edge_type: str) -> _DeltaT:
        self._delete_edges.append(
            {
                "from": _delta_ref(src),
                "to": _delta_ref(dst),
                "edgeType": str(edge_type),
            }
        )
        return self

    def patch_node(self: _DeltaT, node: NodeRef, attrs: Mapping[str, AttrScalar]) -> _DeltaT:
        self._patch_nodes.append({"node": _delta_ref(node), "attrs": dict(attrs)})
        return self

    @property
    def is_empty(self) -> bool:
        return not (self._add_edges or self._delete_edges or self._patch_nodes)

    def to_dict(self) -> DeltaMutationDict:
        out: DeltaMutationDict = {}
        if self._add_edges:
            out["addEdges"] = list(self._add_edges)
        if self._delete_edges:
            out["deleteEdges"] = list(self._delete_edges)
        if self._patch_nodes:
            out["patchNodes"] = list(self._patch_nodes)
        return out

    def to_json(self) -> str:
        return json.dumps(self.to_dict())


def _delta_ref(ref: NodeRef) -> str:
    if isinstance(ref, bool):
        raise TypeError("Node reference must be an int node id or str ref, not bool")
    if isinstance(ref, int):
        if ref < 0:
            raise ValueError(f"Node id must be non-negative, got {ref}")
        return f"#{ref}"
    if isinstance(ref, str):
        return ref
    raise TypeError(f"Node reference must be an int node id or str ref, got {type(ref).__name__}")


def _encode_delta(delta: DeltaOverlay | DeltaMutationDict | None) -> str | None:
    if delta is None:
        return None
    if isinstance(delta, DeltaOverlay):
        return None if delta.is_empty else delta.to_json()
    if isinstance(delta, Mapping):
        return json.dumps(dict(delta))
    raise TypeError("delta must be a DeltaOverlay, mapping, or None")


def _encode_query_opts(
    *,
    direction: DirectionName | None = None,
    hub_threshold: int | None = None,
    edge_types: Sequence[str] | None = None,
    allowed_labels: Sequence[str] | None = None,
    exclude_labels: Sequence[str] | None = None,
    predicate: EdgePredicate | EdgePredicateDict | None = None,
    temporal: TemporalBounds | TemporalBoundsDict | None = None,
    hop_template: HopTemplate | Sequence[HopStage | HopStageDict] | str | None = None,
) -> str | None:
    opts: _QueryOptionsDict = {}
    if direction is not None:
        opts["direction"] = direction
    if hub_threshold is not None:
        opts["hubThreshold"] = int(hub_threshold)
    if edge_types is not None:
        opts["edgeTypes"] = [str(e) for e in edge_types]
    if allowed_labels is not None:
        opts["allowedLabels"] = [str(lbl) for lbl in allowed_labels]
    if exclude_labels is not None:
        opts["excludeLabels"] = [str(lbl) for lbl in exclude_labels]
    if predicate is not None:
        pred_dict: EdgePredicateDict = (
            predicate.to_dict() if isinstance(predicate, EdgePredicate) else cast(EdgePredicateDict, dict(predicate))
        )
        if pred_dict:
            opts["predicate"] = pred_dict
    if temporal is not None:
        temp_dict: TemporalBoundsDict = (
            temporal.to_dict() if isinstance(temporal, TemporalBounds) else cast(TemporalBoundsDict, dict(temporal))
        )
        if temp_dict:
            opts["temporal"] = temp_dict
    if hop_template is not None:
        if isinstance(hop_template, HopTemplate):
            opts["hopTemplate"] = hop_template.to_wire()
        elif isinstance(hop_template, str):
            opts["hopTemplate"] = hop_template
        else:
            opts["hopTemplate"] = [
                st.to_dict() if isinstance(st, HopStage) else cast(HopStageDict, dict(st))
                for st in hop_template
            ]
    return json.dumps(opts) if opts else None


def _table_to_pydict(table: TabularInput) -> dict[str, list[object]]:
    """Extract columnar Python lists from PyArrow, Polars, Pandas, Arrow PyCapsule, or plain dict inputs."""
    if isinstance(table, Mapping):
        return {str(k): list(v) for k, v in table.items()}
    if hasattr(table, "to_pydict"):
        pydict_table = cast(_HasToPydict, table)
        return {str(k): list(v) for k, v in pydict_table.to_pydict().items()}
    if hasattr(table, "__arrow_c_stream__"):
        import pyarrow as pa

        stream_table = cast(_HasArrowCStream, table)
        reader = pa.RecordBatchReader.from_stream(stream_table)
        raw_arrow = cast(Mapping[object, Iterable[object]], reader.read_all().to_pydict())
        return {str(k): list(v) for k, v in raw_arrow.items()}
    if hasattr(table, "to_dict"):
        raw: Mapping[str, object]
        try:
            raw = cast(_HasToDictAsSeries, table).to_dict(as_series=False)
        except TypeError:
            try:
                raw = cast(_HasToDictOrient, table).to_dict(orient="list")
            except TypeError:
                raw = table.to_dict()
        out: dict[str, list[object]] = {}
        for k, v in raw.items():
            if isinstance(v, Mapping):
                out[str(k)] = list(v.values())
            elif isinstance(v, Iterable):
                out[str(k)] = list(v)
            else:
                raise TypeError(f"Column {k!r} is not iterable: {type(v).__name__}")
        return out
    raise TypeError(
        "Expected a PyArrow Table/RecordBatch, Polars/Pandas DataFrame, Arrow C Stream object, or mapping of column lists"
    )


def _mermaid_escape(text: str) -> str:
    return (
        text.replace('"', "'")
        .replace("\n", " ")
        .replace("\r", " ")
        .replace("|", "/")
        .replace("[", "(")
        .replace("]", ")")
        .replace("#", "No.")
        .replace(";", ",")
    )


def _validate_max_dense_bytes(value: int | None) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"max_dense_bytes must be a non-negative int or None, got {type(value).__name__}")
    if value < 0:
        raise ValueError(f"max_dense_bytes must be non-negative, got {value}")
    return value


class Snapshot:
    """Zero-copy memory-mapped or in-memory RGRAPH01 graph snapshot."""

    def __init__(self, native: _rgraph._NativeSnapshot) -> None:
        self._native = native

    @classmethod
    def open(
        cls: type[_SnapT],
        path: _PathInput,
        *,
        verify: bool = False,
        verify_mode: VerifyMode = "structural",
        max_dense_bytes: int | None = None,
    ) -> _SnapT:
        """Map an RGRAPH01 snapshot file zero-copy from disk."""
        cap = _validate_max_dense_bytes(max_dense_bytes)
        return cls(_rgraph._NativeSnapshot.open(os.fspath(path), verify, verify_mode, cap))

    @classmethod
    def from_bytes(
        cls: type[_SnapT],
        data: bytes | bytearray | memoryview,
        *,
        verify: bool = False,
        verify_mode: VerifyMode = "structural",
        max_dense_bytes: int | None = None,
    ) -> _SnapT:
        """Load an RGRAPH01 snapshot from an in-memory bytes buffer."""
        cap = _validate_max_dense_bytes(max_dense_bytes)
        raw = data if isinstance(data, bytes) else bytes(data)
        return cls(_rgraph._NativeSnapshot.from_bytes(raw, verify, verify_mode, cap))

    @classmethod
    def from_arrow(
        cls: type[_SnapT],
        nodes: TabularInput,
        edges: TabularInput,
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
        dataset: str = "arrow",
        degree_penalty_alpha: float = 0.0,
    ) -> _SnapT:
        """Build an RGRAPH01 Snapshot from PyArrow / Polars / Arrow C Stream / dict tables."""
        snap = from_arrow(
            nodes,
            edges,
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
        return cls(snap._native)

    def warm(self) -> None:
        """Prefault hot CSR arrays into OS page cache."""
        self._native.warm()

    def warm_hybrid(self) -> None:
        """Advise random access on large CSR sections and prefault only tiny index headers."""
        self._native.warm_hybrid()

    def clear_searchers(self) -> None:
        """Drop all idle pooled Searcher arenas to reclaim memory immediately."""
        self._native.clear_searchers()

    def save(self, path: _PathInput) -> int:
        """Atomically serialize this snapshot to an RGRAPH01 binary file."""
        return int(self._native.save(os.fspath(path)))

    def to_bytes(self) -> bytes:
        """Serialize this snapshot into an in-memory RGRAPH01 bytes object."""
        return self._native.to_bytes()

    @property
    def node_count(self) -> int:
        return int(self._native.node_count)

    @property
    def edge_count(self) -> int:
        return int(self._native.edge_count)

    def schema_json(self) -> str:
        return self._native.schema_json()

    def schema(self) -> SchemaDict:
        """Return the embedded graph schema parsed as a typed Python dict."""
        return cast(SchemaDict, json.loads(self._native.schema_json()))

    def info(self) -> SnapshotInfoDict:
        return cast(SnapshotInfoDict, json.loads(self._native.info_json()))

    def resolve_ref(self, spec: str) -> int | None:
        return self._native.resolve_ref(spec)

    def apply_delta(self, mutation: DeltaOverlay | DeltaMutationDict) -> DeltaStatsDict:
        """Transactionally apply a :class:`DeltaOverlay` (or dict) to this snapshot's live overlay."""
        raw = mutation.to_json() if isinstance(mutation, DeltaOverlay) else json.dumps(dict(mutation))
        return cast(DeltaStatsDict, json.loads(self._native.apply_delta_json(raw)))

    def delta_stats(self) -> DeltaStatsDict:
        """Return current statistics and capacity limits for this snapshot's live overlay."""
        return cast(DeltaStatsDict, json.loads(self._native.delta_stats_json()))

    def clear_delta(self) -> None:
        """Remove all live delta mutations attached to this snapshot."""
        self._native.clear_delta()

    def _resolve_node(self, ref: NodeRef) -> int:
        if isinstance(ref, bool):
            raise TypeError("Node reference must be an int node id or str ref, not bool")
        if isinstance(ref, int):
            if ref < 0:
                raise ValueError(f"Node id must be non-negative, got {ref}")
            return ref
        if not isinstance(ref, str):
            raise TypeError(f"Node reference must be an int node id or str ref, got {type(ref).__name__}")
        resolved = self._native.resolve_ref(ref)
        if resolved is None:
            raise KeyError(f"Node reference not found: {ref!r}")
        return int(resolved)

    def node(
        self,
        node: NodeRef,
        *,
        include_attrs: bool = False,
        delta: DeltaOverlay | DeltaMutationDict | None = None,
    ) -> NodeDict:
        nid = self._resolve_node(node)
        return cast(NodeDict, json.loads(self._native.node_json(nid, include_attrs, _encode_delta(delta))))

    def search_nodes(
        self,
        query: str,
        *,
        label: str | None = None,
        limit: int = 20,
        sort_by_degree: bool = False,
        include_attrs: bool = False,
        delta: DeltaOverlay | DeltaMutationDict | None = None,
    ) -> list[NodeDict]:
        return cast(
            list[NodeDict],
            json.loads(
                self._native.search_nodes_json(
                    query, label, limit, sort_by_degree, include_attrs, _encode_delta(delta)
                )
            ),
        )

    def pair(
        self,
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
    ) -> PairResultDict:
        opts_json = _encode_query_opts(
            direction=direction,
            hub_threshold=hub_threshold,
            edge_types=edge_types,
            allowed_labels=allowed_labels,
            exclude_labels=exclude_labels,
            predicate=predicate,
            temporal=temporal,
            hop_template=hop_template,
        )
        return cast(
            PairResultDict,
            json.loads(
                self._native.pair_json(
                    self._resolve_node(source),
                    self._resolve_node(target),
                    profile,
                    max_hops,
                    cost_cap,
                    include_attrs,
                    opts_json,
                    _encode_delta(delta),
                )
            ),
        )

    def yens(
        self,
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
    ) -> YenResultDict:
        opts_json = _encode_query_opts(
            direction=direction,
            hub_threshold=hub_threshold,
            edge_types=edge_types,
            allowed_labels=allowed_labels,
            exclude_labels=exclude_labels,
            predicate=predicate,
            temporal=temporal,
            hop_template=hop_template,
        )
        return cast(
            YenResultDict,
            json.loads(
                self._native.yens_json(
                    self._resolve_node(source),
                    self._resolve_node(target),
                    k,
                    profile,
                    max_hops,
                    cost_cap,
                    include_attrs,
                    opts_json,
                    _encode_delta(delta),
                )
            ),
        )

    def shortest(
        self,
        source: NodeRef,
        target: NodeRef,
        *,
        profile: str | None = None,
        min_hops: int = 1,
        max_hops: int | None = None,
        limit: int = 50,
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
    ) -> EnumerateResultDict:
        opts_json = _encode_query_opts(
            direction=direction,
            hub_threshold=hub_threshold,
            edge_types=edge_types,
            allowed_labels=allowed_labels,
            exclude_labels=exclude_labels,
            predicate=predicate,
            temporal=temporal,
            hop_template=hop_template,
        )
        return cast(
            EnumerateResultDict,
            json.loads(
                self._native.shortest_json(
                    self._resolve_node(source),
                    self._resolve_node(target),
                    profile,
                    min_hops,
                    max_hops,
                    limit,
                    include_attrs,
                    opts_json,
                    _encode_delta(delta),
                )
            ),
        )

    def pattern(
        self,
        source: NodeRef,
        target: NodeRef,
        *,
        profile: str | None = None,
        min_hops: int = 1,
        max_hops: int | None = None,
        limit: int = 50,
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
    ) -> EnumerateResultDict:
        opts_json = _encode_query_opts(
            direction=direction,
            hub_threshold=hub_threshold,
            edge_types=edge_types,
            allowed_labels=allowed_labels,
            exclude_labels=exclude_labels,
            predicate=predicate,
            temporal=temporal,
            hop_template=hop_template,
        )
        return cast(
            EnumerateResultDict,
            json.loads(
                self._native.pattern_json(
                    self._resolve_node(source),
                    self._resolve_node(target),
                    profile,
                    min_hops,
                    max_hops,
                    limit,
                    include_attrs,
                    opts_json,
                    _encode_delta(delta),
                )
            ),
        )

    def expand(
        self,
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
    ) -> ExpandResultDict:
        opts_json = _encode_query_opts(
            direction=direction,
            hub_threshold=hub_threshold,
            edge_types=edge_types,
            allowed_labels=allowed_labels,
            exclude_labels=exclude_labels,
            predicate=predicate,
            temporal=temporal,
        )
        return cast(
            ExpandResultDict,
            json.loads(
                self._native.expand_json(
                    self._resolve_node(source),
                    depth,
                    limit,
                    profile,
                    include_attrs,
                    opts_json,
                    _encode_delta(delta),
                )
            ),
        )

    def reach(
        self,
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
    ) -> ReachResultDict:
        opts_json = _encode_query_opts(
            direction=direction,
            hub_threshold=hub_threshold,
            edge_types=edge_types,
            allowed_labels=allowed_labels,
            exclude_labels=exclude_labels,
            predicate=predicate,
            temporal=temporal,
            hop_template=hop_template,
        )
        return cast(
            ReachResultDict,
            json.loads(
                self._native.reach_json(
                    self._resolve_node(source),
                    profile,
                    max_hops,
                    cost_cap,
                    limit,
                    include_attrs,
                    opts_json,
                    _encode_delta(delta),
                )
            ),
        )

    def meet(
        self,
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
    ) -> MeetResultDict:
        seed_ids = [self._resolve_node(s) for s in seeds]
        opts_json = _encode_query_opts(
            direction=direction,
            hub_threshold=hub_threshold,
            edge_types=edge_types,
            allowed_labels=allowed_labels,
            exclude_labels=exclude_labels,
            predicate=predicate,
            temporal=temporal,
        )
        return cast(
            MeetResultDict,
            json.loads(
                self._native.meet_json(
                    seed_ids,
                    profile,
                    max_hops,
                    cost_cap,
                    min_seeds,
                    limit,
                    include_attrs,
                    opts_json,
                    _encode_delta(delta),
                )
            ),
        )

    def cycles(
        self,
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
    ) -> CyclesResultDict:
        opts_json = _encode_query_opts(
            direction=direction,
            hub_threshold=hub_threshold,
            edge_types=edge_types,
            allowed_labels=allowed_labels,
            exclude_labels=exclude_labels,
            predicate=predicate,
            temporal=temporal,
        )
        return cast(
            CyclesResultDict,
            json.loads(
                self._native.cycles_json(
                    self._resolve_node(seed),
                    profile,
                    min_hops,
                    max_hops,
                    cost_cap,
                    limit,
                    include_attrs,
                    opts_json,
                    _encode_delta(delta),
                )
            ),
        )

    def ppr(
        self,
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
    ) -> PprResultDict:
        seed_ids = [self._resolve_node(s) for s in seeds]
        opts_json = _encode_query_opts(
            direction=direction,
            hub_threshold=hub_threshold,
            edge_types=edge_types,
            allowed_labels=allowed_labels,
            exclude_labels=exclude_labels,
            predicate=predicate,
            temporal=temporal,
        )
        return cast(
            PprResultDict,
            json.loads(
                self._native.ppr_json(
                    seed_ids,
                    profile,
                    alpha,
                    eps,
                    limit,
                    include_attrs,
                    opts_json,
                    _encode_delta(delta),
                )
            ),
        )

    def components(
        self,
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
    ) -> ComponentsResultDict:
        opts_json = _encode_query_opts(
            direction=direction,
            hub_threshold=hub_threshold,
            edge_types=edge_types,
            allowed_labels=allowed_labels,
            exclude_labels=exclude_labels,
            predicate=predicate,
            temporal=temporal,
        )
        return cast(
            ComponentsResultDict,
            json.loads(self._native.components_json(top, profile, opts_json, _encode_delta(delta))),
        )


def _is_missing_scalar(v: object) -> bool:
    return v is None or (isinstance(v, float) and math.isnan(v))


def _coerce_int_cell(v: object) -> int:
    if isinstance(v, (int, float, str)):
        return int(v)
    raise TypeError(f"Expected int-compatible value, got {type(v).__name__}")


def _coerce_float_cell(v: object) -> float:
    if isinstance(v, (int, float, str)):
        return float(v)
    raise TypeError(f"Expected float-compatible value, got {type(v).__name__}")


def _coerce_ts_cell(v: object) -> int:
    if _is_missing_scalar(v):
        return -(1 << 63)
    if isinstance(v, datetime.datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=datetime.timezone.utc)
        return int(v.timestamp())
    if isinstance(v, datetime.date):
        dt = datetime.datetime(v.year, v.month, v.day, tzinfo=datetime.timezone.utc)
        return int(dt.timestamp())
    return _coerce_int_cell(v)


def from_arrow(
    nodes: TabularInput,
    edges: TabularInput,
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
    dataset: str = "arrow",
    degree_penalty_alpha: float = 0.0,
) -> Snapshot:
    """Construct a Snapshot from PyArrow Tables, Polars DataFrames, Arrow streams, or column dicts."""
    nd = _table_to_pydict(nodes)
    ed = _table_to_pydict(edges)

    if key_col not in nd:
        raise ValueError(f"nodes table is missing required column {key_col!r}")
    node_keys = ["" if _is_missing_scalar(v) else str(v) for v in nd[key_col]]
    n = len(node_keys)
    node_labels = (
        ["Node" if _is_missing_scalar(v) else str(v) for v in nd[label_col]]
        if label_col in nd
        else ["Node"] * n
    )
    node_names = (
        ["" if _is_missing_scalar(v) else str(v) for v in nd[name_col]]
        if name_col in nd
        else []
    )
    node_codes = (
        [0 if _is_missing_scalar(v) else _coerce_int_cell(v) for v in nd[code_col]]
        if code_col in nd
        else None
    )
    node_scores = (
        [float("nan") if _is_missing_scalar(v) else _coerce_float_cell(v) for v in nd[score_col]]
        if score_col in nd
        else None
    )

    if src_col not in ed or dst_col not in ed:
        raise ValueError(f"edges table must contain {src_col!r} and {dst_col!r} columns")
    edge_srcs = ["" if _is_missing_scalar(v) else str(v) for v in ed[src_col]]
    edge_dsts = ["" if _is_missing_scalar(v) else str(v) for v in ed[dst_col]]
    m = len(edge_srcs)
    edge_types = (
        ["LINK" if _is_missing_scalar(v) else str(v) for v in ed[type_col]]
        if type_col in ed
        else ["LINK"] * m
    )
    edge_weights = (
        [None if _is_missing_scalar(v) else _coerce_float_cell(v) for v in ed[weight_col]]
        if weight_col in ed
        else None
    )
    edge_timestamps = (
        [_coerce_ts_cell(v) for v in ed[ts_col]]
        if ts_col in ed
        else None
    )
    edge_amounts = (
        [float("nan") if _is_missing_scalar(v) else _coerce_float_cell(v) for v in ed[amount_col]]
        if amount_col in ed
        else None
    )

    native = _rgraph._NativeSnapshot.build_from_columns(
        node_keys,
        node_labels,
        node_names,
        edge_srcs,
        edge_dsts,
        edge_types,
        edge_weights,
        dataset,
        degree_penalty_alpha,
        edge_timestamps,
        edge_amounts,
        node_codes,
        node_scores,
    )
    return Snapshot(native)


@overload
def to_numpy(result: ReachResultDict) -> ReachNumpyDict: ...


@overload
def to_numpy(result: PprResultDict) -> PprNumpyDict: ...


@overload
def to_numpy(result: ComponentsResultDict) -> ComponentsNumpyDict: ...


def to_numpy(result: NumpyResultInput) -> NumpyResultDict:
    """Convert a ``reach``, ``ppr``, or ``components`` query result dict into NumPy arrays."""
    import numpy as np

    if "entries" in result:
        reach_res = cast(ReachResultDict, result)
        entries = reach_res["entries"]
        return {
            "nodes": np.array([e["node"]["id"] for e in entries], dtype=np.uint32),
            "costs": np.array([e["cost"] for e in entries], dtype=np.float64),
            "hops": np.array([e["hops"] for e in entries], dtype=np.uint8),
        }
    if "scores" in result:
        ppr_res = cast(PprResultDict, result)
        scores = ppr_res["scores"]
        return {
            "nodes": np.array([e["node"]["id"] for e in scores], dtype=np.uint32),
            "scores": np.array([e["score"] for e in scores], dtype=np.float64),
        }
    if "largest" in result:
        largest = result["largest"]
        return {
            "roots": np.array([e["root"]["id"] for e in largest], dtype=np.uint32),
            "sizes": np.array([e["size"] for e in largest], dtype=np.uint32),
        }
    raise ValueError("Unsupported result dict for to_numpy (expected reach, ppr, or components result)")


def _iter_nodes_and_edges(
    result: GraphResultDict,
) -> tuple[dict[int, dict[str, object]], list[dict[str, object]]]:
    nodes: dict[int, dict[str, object]] = {}
    edges: list[dict[str, object]] = []

    def add_path(path: PathDict) -> None:
        for n in path["nodes"]:
            nodes[int(n["id"])] = dict(n)
        for e in path["edges"]:
            edges.append(dict(e))

    if "path" in result:
        pair_res = cast(PairResultDict, result)
        if pair_res["path"] is not None:
            add_path(pair_res["path"])
    elif "paths" in result:
        paths_res = cast("YenResultDict | EnumerateResultDict", result)
        for p in paths_res["paths"]:
            add_path(p)
    elif "cycles" in result:
        cycles_res = cast(CyclesResultDict, result)
        for c in cycles_res["cycles"]:
            add_path(c)
    elif "nodes" in result and "edges" in result:
        for n in result["nodes"]:
            nodes[int(n["id"])] = dict(n)
        for e in result["edges"]:
            edges.append(dict(e))
    else:
        raise ValueError("Unsupported result dict (expected pair, yens, shortest, pattern, cycles, or expand result)")
    return nodes, edges


@overload
def to_networkx(result: GraphResultDict, *, multi: Literal[False] = False) -> NxDiGraph: ...


@overload
def to_networkx(result: GraphResultDict, *, multi: Literal[True]) -> NxMultiDiGraph: ...


@overload
def to_networkx(result: GraphResultDict, *, multi: bool) -> NxDiGraph | NxMultiDiGraph: ...


def to_networkx(result: GraphResultDict, *, multi: bool = False) -> NxDiGraph | NxMultiDiGraph:
    """Convert a path, paths, cycles, or expand result dict into a NetworkX graph.

    Returns a ``networkx.DiGraph`` by default, or a ``networkx.MultiDiGraph`` when
    ``multi=True`` to preserve parallel multi-type edges between the same node pair.
    """
    import networkx as nx

    nodes, edges = _iter_nodes_and_edges(result)
    if multi:
        multi_graph: NxMultiDiGraph = nx.MultiDiGraph()
        for nid, n in nodes.items():
            attrs = {k: v for k, v in n.items() if k != "id"}
            multi_graph.add_node(nid, **attrs)
        for e in edges:
            u = _coerce_int_cell(e["from"])
            v = _coerce_int_cell(e["to"])
            if e.get("forward") is False:
                u, v = v, u
            attrs = {k: val for k, val in e.items() if k not in ("from", "to")}
            multi_graph.add_edge(u, v, key=e.get("type"), **attrs)
        return multi_graph

    graph: NxDiGraph = nx.DiGraph()
    for nid, n in nodes.items():
        attrs = {k: v for k, v in n.items() if k != "id"}
        graph.add_node(nid, **attrs)
    for e in edges:
        u = _coerce_int_cell(e["from"])
        v = _coerce_int_cell(e["to"])
        if e.get("forward") is False:
            u, v = v, u
        attrs = {k: val for k, val in e.items() if k not in ("from", "to")}
        graph.add_edge(u, v, **attrs)
    return graph


def to_mermaid(result: GraphResultDict) -> str:
    """Render a path, paths, cycles, or expand result dict as a Mermaid ``graph LR`` flowchart."""
    nodes, edges = _iter_nodes_and_edges(result)
    lines = ["graph LR"]
    for nid in sorted(nodes):
        n = nodes[nid]
        label = str(n.get("label", "Node"))
        key = str(n.get("key", f"#{nid}"))
        name = str(n.get("name", ""))
        text = f"{label}:{key} ({name})" if name else f"{label}:{key}"
        lines.append(f'  n{nid}["{_mermaid_escape(text)}"]')
    seen: set[tuple[int, int, str]] = set()
    for e in edges:
        u = _coerce_int_cell(e["from"])
        v = _coerce_int_cell(e["to"])
        if e.get("forward") is False:
            u, v = v, u
        et = _mermaid_escape(str(e.get("type", "LINK")))
        sig = (u, v, et)
        if sig in seen:
            continue
        seen.add(sig)
        lines.append(f"  n{u} -->|{et}| n{v}")
    return "\n".join(lines) + "\n"
