"""Python bindings for rgraph — zero-copy mmap CSR graph search & analytics engine."""

from __future__ import annotations

from dataclasses import dataclass, field
import datetime
import json
import math
from typing import Any, Iterable, Mapping, Sequence, Union

from . import _rgraph

__version__: str = _rgraph.__version__
__all__ = [
    "Snapshot",
    "NamedHotPredicate",
    "EdgePredicate",
    "TemporalBounds",
    "HopStage",
    "HopTemplate",
    "DeltaOverlay",
    "from_arrow",
    "to_numpy",
    "to_networkx",
    "to_mermaid",
    "__version__",
]

NodeRef = Union[int, str]


@dataclass(frozen=True)
class NamedHotPredicate:
    """Predicate clause targeting an extensible RGRAPH01 named typed hot column."""

    name: str
    scope: str
    col_type: str | None = None
    min_val: int | float | None = None
    max_val: int | float | None = None
    values: Sequence[int] | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"name": str(self.name), "scope": str(self.scope)}
        if self.col_type is not None:
            out["type"] = str(self.col_type)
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
    named: Sequence[NamedHotPredicate | Mapping[str, Any]] | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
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
                n.to_dict() if isinstance(n, NamedHotPredicate) else dict(n) for n in self.named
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

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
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

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if self.edge_types is not None:
            out["edgeTypes"] = [str(e) for e in self.edge_types]
        if self.target_labels is not None:
            out["targetLabels"] = [str(lbl) for lbl in self.target_labels]
        return out


@dataclass(frozen=True)
class HopTemplate:
    """Ordered sequence of :class:`HopStage` constraints or a compact CLI template spec string."""

    stages: Sequence[HopStage] | str = field(default_factory=tuple)

    def to_wire(self) -> str | list[dict[str, Any]]:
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
        add_edges: Sequence[Mapping[str, Any]] | None = None,
        delete_edges: Sequence[Mapping[str, Any]] | None = None,
        patch_nodes: Sequence[Mapping[str, Any]] | None = None,
    ) -> None:
        self._add_edges: list[dict[str, Any]] = [dict(e) for e in (add_edges or ())]
        self._delete_edges: list[dict[str, Any]] = [dict(e) for e in (delete_edges or ())]
        self._patch_nodes: list[dict[str, Any]] = [dict(n) for n in (patch_nodes or ())]

    def add_edge(
        self,
        src: NodeRef,
        dst: NodeRef,
        edge_type: str,
        *,
        weight: float | None = None,
        timestamp: int | None = None,
        amount: float | None = None,
    ) -> "DeltaOverlay":
        entry: dict[str, Any] = {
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

    def delete_edge(self, src: NodeRef, dst: NodeRef, edge_type: str) -> "DeltaOverlay":
        self._delete_edges.append(
            {
                "from": _delta_ref(src),
                "to": _delta_ref(dst),
                "edgeType": str(edge_type),
            }
        )
        return self

    def patch_node(self, node: NodeRef, attrs: Mapping[str, Any]) -> "DeltaOverlay":
        self._patch_nodes.append({"node": _delta_ref(node), "attrs": dict(attrs)})
        return self

    @property
    def is_empty(self) -> bool:
        return not (self._add_edges or self._delete_edges or self._patch_nodes)

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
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


def _encode_delta(delta: DeltaOverlay | Mapping[str, Any] | None) -> str | None:
    if delta is None:
        return None
    if isinstance(delta, DeltaOverlay):
        return None if delta.is_empty else delta.to_json()
    if isinstance(delta, Mapping):
        return json.dumps(dict(delta))
    raise TypeError("delta must be a DeltaOverlay, mapping, or None")


def _encode_query_opts(
    *,
    direction: str | None = None,
    hub_threshold: int | None = None,
    edge_types: Sequence[str] | None = None,
    allowed_labels: Sequence[str] | None = None,
    exclude_labels: Sequence[str] | None = None,
    predicate: EdgePredicate | Mapping[str, Any] | None = None,
    temporal: TemporalBounds | Mapping[str, Any] | None = None,
    hop_template: HopTemplate | Sequence[HopStage] | str | None = None,
) -> str | None:
    opts: dict[str, Any] = {}
    if direction is not None:
        opts["direction"] = str(direction)
    if hub_threshold is not None:
        opts["hubThreshold"] = int(hub_threshold)
    if edge_types is not None:
        opts["edgeTypes"] = [str(e) for e in edge_types]
    if allowed_labels is not None:
        opts["allowedLabels"] = [str(lbl) for lbl in allowed_labels]
    if exclude_labels is not None:
        opts["excludeLabels"] = [str(lbl) for lbl in exclude_labels]
    if predicate is not None:
        pred_dict = predicate.to_dict() if isinstance(predicate, EdgePredicate) else dict(predicate)
        if pred_dict:
            opts["predicate"] = pred_dict
    if temporal is not None:
        temp_dict = temporal.to_dict() if isinstance(temporal, TemporalBounds) else dict(temporal)
        if temp_dict:
            opts["temporal"] = temp_dict
    if hop_template is not None:
        if isinstance(hop_template, HopTemplate):
            opts["hopTemplate"] = hop_template.to_wire()
        elif isinstance(hop_template, str):
            opts["hopTemplate"] = hop_template
        else:
            opts["hopTemplate"] = [
                st.to_dict() if isinstance(st, HopStage) else dict(st) for st in hop_template
            ]
    return json.dumps(opts) if opts else None


def _table_to_pydict(table: Any) -> dict[str, list[Any]]:
    """Extract columnar Python lists from PyArrow, Polars, Pandas, Arrow PyCapsule, or plain dict inputs."""
    if isinstance(table, Mapping):
        return {str(k): list(v) for k, v in table.items()}
    if hasattr(table, "to_pydict"):
        return {str(k): list(v) for k, v in table.to_pydict().items()}
    if hasattr(table, "__arrow_c_stream__"):
        import pyarrow as pa  # type: ignore[import-not-found]

        reader = pa.RecordBatchReader.from_stream(table)
        return {str(k): list(v) for k, v in reader.read_all().to_pydict().items()}
    if hasattr(table, "to_dict"):
        raw: Mapping[Any, Any]
        try:
            raw = table.to_dict(as_series=False)
        except TypeError:
            try:
                raw = table.to_dict(orient="list")
            except TypeError:
                raw = table.to_dict()
        return {
            str(k): (list(v.values()) if isinstance(v, Mapping) else list(v))
            for k, v in raw.items()
        }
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
        cls,
        path: str,
        *,
        verify: bool = False,
        verify_mode: str = "structural",
        max_dense_bytes: int | None = None,
    ) -> "Snapshot":
        """Map an RGRAPH01 snapshot file zero-copy from disk."""
        cap = _validate_max_dense_bytes(max_dense_bytes)
        return cls(_rgraph._NativeSnapshot.open(str(path), verify, verify_mode, cap))

    @classmethod
    def from_bytes(
        cls,
        data: bytes | bytearray | memoryview,
        *,
        verify: bool = False,
        verify_mode: str = "structural",
        max_dense_bytes: int | None = None,
    ) -> "Snapshot":
        """Load an RGRAPH01 snapshot from an in-memory bytes buffer."""
        cap = _validate_max_dense_bytes(max_dense_bytes)
        raw = data if isinstance(data, bytes) else bytes(data)
        return cls(_rgraph._NativeSnapshot.from_bytes(raw, verify, verify_mode, cap))

    @classmethod
    def from_arrow(
        cls,
        nodes: Any,
        edges: Any,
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
    ) -> "Snapshot":
        """Build an RGRAPH01 Snapshot from PyArrow / Polars / Arrow C Stream / dict tables."""
        return from_arrow(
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

    def warm(self) -> None:
        """Prefault hot CSR arrays into OS page cache."""
        self._native.warm()

    def warm_hybrid(self) -> None:
        """Advise random access on large CSR sections and prefault only tiny index headers."""
        self._native.warm_hybrid()

    def clear_searchers(self) -> None:
        """Drop all idle pooled Searcher arenas to reclaim memory immediately."""
        self._native.clear_searchers()

    def save(self, path: str) -> int:
        """Atomically serialize this snapshot to an RGRAPH01 binary file."""
        return int(self._native.save(str(path)))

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

    def schema(self) -> dict[str, Any]:
        """Return the embedded graph schema parsed as a Python dict."""
        return json.loads(self._native.schema_json())

    def info(self) -> dict[str, Any]:
        return json.loads(self._native.info_json())

    def resolve_ref(self, spec: str) -> int | None:
        return self._native.resolve_ref(spec)

    def apply_delta(self, mutation: DeltaOverlay | Mapping[str, Any]) -> dict[str, Any]:
        """Transactionally apply a :class:`DeltaOverlay` (or dict) to this snapshot's live overlay."""
        raw = mutation.to_json() if isinstance(mutation, DeltaOverlay) else json.dumps(dict(mutation))
        return json.loads(self._native.apply_delta_json(raw))

    def delta_stats(self) -> dict[str, Any]:
        """Return current statistics and capacity limits for this snapshot's live overlay."""
        return json.loads(self._native.delta_stats_json())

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
        delta: DeltaOverlay | Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        nid = self._resolve_node(node)
        return json.loads(self._native.node_json(nid, include_attrs, _encode_delta(delta)))

    def search_nodes(
        self,
        query: str,
        *,
        label: str | None = None,
        limit: int = 20,
        sort_by_degree: bool = False,
        include_attrs: bool = False,
        delta: DeltaOverlay | Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        return json.loads(
            self._native.search_nodes_json(
                query, label, limit, sort_by_degree, include_attrs, _encode_delta(delta)
            )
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
        direction: str | None = None,
        hub_threshold: int | None = None,
        edge_types: Sequence[str] | None = None,
        allowed_labels: Sequence[str] | None = None,
        exclude_labels: Sequence[str] | None = None,
        predicate: EdgePredicate | Mapping[str, Any] | None = None,
        temporal: TemporalBounds | Mapping[str, Any] | None = None,
        hop_template: HopTemplate | Sequence[HopStage] | str | None = None,
        delta: DeltaOverlay | Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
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
        return json.loads(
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
        direction: str | None = None,
        hub_threshold: int | None = None,
        edge_types: Sequence[str] | None = None,
        allowed_labels: Sequence[str] | None = None,
        exclude_labels: Sequence[str] | None = None,
        predicate: EdgePredicate | Mapping[str, Any] | None = None,
        temporal: TemporalBounds | Mapping[str, Any] | None = None,
        hop_template: HopTemplate | Sequence[HopStage] | str | None = None,
        delta: DeltaOverlay | Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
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
        return json.loads(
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
        direction: str | None = None,
        hub_threshold: int | None = None,
        edge_types: Sequence[str] | None = None,
        allowed_labels: Sequence[str] | None = None,
        exclude_labels: Sequence[str] | None = None,
        predicate: EdgePredicate | Mapping[str, Any] | None = None,
        temporal: TemporalBounds | Mapping[str, Any] | None = None,
        hop_template: HopTemplate | Sequence[HopStage] | str | None = None,
        delta: DeltaOverlay | Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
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
        return json.loads(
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
        direction: str | None = None,
        hub_threshold: int | None = None,
        edge_types: Sequence[str] | None = None,
        allowed_labels: Sequence[str] | None = None,
        exclude_labels: Sequence[str] | None = None,
        predicate: EdgePredicate | Mapping[str, Any] | None = None,
        temporal: TemporalBounds | Mapping[str, Any] | None = None,
        hop_template: HopTemplate | Sequence[HopStage] | str | None = None,
        delta: DeltaOverlay | Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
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
        return json.loads(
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
        )

    def expand(
        self,
        source: NodeRef,
        *,
        depth: int = 2,
        limit: int = 200,
        profile: str | None = None,
        include_attrs: bool = False,
        direction: str | None = None,
        hub_threshold: int | None = None,
        edge_types: Sequence[str] | None = None,
        allowed_labels: Sequence[str] | None = None,
        exclude_labels: Sequence[str] | None = None,
        predicate: EdgePredicate | Mapping[str, Any] | None = None,
        temporal: TemporalBounds | Mapping[str, Any] | None = None,
        delta: DeltaOverlay | Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        opts_json = _encode_query_opts(
            direction=direction,
            hub_threshold=hub_threshold,
            edge_types=edge_types,
            allowed_labels=allowed_labels,
            exclude_labels=exclude_labels,
            predicate=predicate,
            temporal=temporal,
        )
        return json.loads(
            self._native.expand_json(
                self._resolve_node(source),
                depth,
                limit,
                profile,
                include_attrs,
                opts_json,
                _encode_delta(delta),
            )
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
        direction: str | None = None,
        hub_threshold: int | None = None,
        edge_types: Sequence[str] | None = None,
        allowed_labels: Sequence[str] | None = None,
        exclude_labels: Sequence[str] | None = None,
        predicate: EdgePredicate | Mapping[str, Any] | None = None,
        temporal: TemporalBounds | Mapping[str, Any] | None = None,
        hop_template: HopTemplate | Sequence[HopStage] | str | None = None,
        delta: DeltaOverlay | Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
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
        return json.loads(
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
        direction: str | None = None,
        hub_threshold: int | None = None,
        edge_types: Sequence[str] | None = None,
        allowed_labels: Sequence[str] | None = None,
        exclude_labels: Sequence[str] | None = None,
        predicate: EdgePredicate | Mapping[str, Any] | None = None,
        temporal: TemporalBounds | Mapping[str, Any] | None = None,
        delta: DeltaOverlay | Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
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
        return json.loads(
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
        direction: str | None = None,
        hub_threshold: int | None = None,
        edge_types: Sequence[str] | None = None,
        allowed_labels: Sequence[str] | None = None,
        exclude_labels: Sequence[str] | None = None,
        predicate: EdgePredicate | Mapping[str, Any] | None = None,
        temporal: TemporalBounds | Mapping[str, Any] | None = None,
        delta: DeltaOverlay | Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        opts_json = _encode_query_opts(
            direction=direction,
            hub_threshold=hub_threshold,
            edge_types=edge_types,
            allowed_labels=allowed_labels,
            exclude_labels=exclude_labels,
            predicate=predicate,
            temporal=temporal,
        )
        return json.loads(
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
        direction: str | None = None,
        hub_threshold: int | None = None,
        edge_types: Sequence[str] | None = None,
        allowed_labels: Sequence[str] | None = None,
        exclude_labels: Sequence[str] | None = None,
        predicate: EdgePredicate | Mapping[str, Any] | None = None,
        temporal: TemporalBounds | Mapping[str, Any] | None = None,
        delta: DeltaOverlay | Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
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
        return json.loads(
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
        )

    def components(
        self,
        *,
        top: int = 10,
        profile: str | None = None,
        direction: str | None = None,
        hub_threshold: int | None = None,
        edge_types: Sequence[str] | None = None,
        allowed_labels: Sequence[str] | None = None,
        exclude_labels: Sequence[str] | None = None,
        predicate: EdgePredicate | Mapping[str, Any] | None = None,
        temporal: TemporalBounds | Mapping[str, Any] | None = None,
        delta: DeltaOverlay | Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        opts_json = _encode_query_opts(
            direction=direction,
            hub_threshold=hub_threshold,
            edge_types=edge_types,
            allowed_labels=allowed_labels,
            exclude_labels=exclude_labels,
            predicate=predicate,
            temporal=temporal,
        )
        return json.loads(
            self._native.components_json(top, profile, opts_json, _encode_delta(delta))
        )


def _is_missing_scalar(v: Any) -> bool:
    return v is None or (isinstance(v, float) and math.isnan(v))


def _coerce_ts_cell(v: Any) -> int:
    if _is_missing_scalar(v):
        return -(1 << 63)
    if isinstance(v, datetime.datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=datetime.timezone.utc)
        return int(v.timestamp())
    if isinstance(v, datetime.date):
        dt = datetime.datetime(v.year, v.month, v.day, tzinfo=datetime.timezone.utc)
        return int(dt.timestamp())
    return int(v)


def from_arrow(
    nodes: Any,
    edges: Any,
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
        [0 if _is_missing_scalar(v) else int(v) for v in nd[code_col]]
        if code_col in nd
        else None
    )
    node_scores = (
        [float("nan") if _is_missing_scalar(v) else float(v) for v in nd[score_col]]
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
        [None if _is_missing_scalar(v) else float(v) for v in ed[weight_col]]
        if weight_col in ed
        else None
    )
    edge_timestamps = (
        [_coerce_ts_cell(v) for v in ed[ts_col]]
        if ts_col in ed
        else None
    )
    edge_amounts = (
        [float("nan") if _is_missing_scalar(v) else float(v) for v in ed[amount_col]]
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


def to_numpy(result: Mapping[str, Any]) -> dict[str, Any]:
    """Convert a `reach`, `ppr`, or `components` query result dict into NumPy arrays."""
    import numpy as np  # type: ignore[import-not-found]

    if "entries" in result:
        entries = result["entries"]
        return {
            "nodes": np.array([e["node"]["id"] for e in entries], dtype=np.uint32),
            "costs": np.array([e["cost"] for e in entries], dtype=np.float64),
            "hops": np.array([e["hops"] for e in entries], dtype=np.uint8),
        }
    if "scores" in result:
        scores = result["scores"]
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


def _iter_nodes_and_edges(result: Mapping[str, Any]) -> tuple[dict[int, dict[str, Any]], list[dict[str, Any]]]:
    nodes: dict[int, dict[str, Any]] = {}
    edges: list[dict[str, Any]] = []

    def add_path(path: Mapping[str, Any]) -> None:
        for n in path.get("nodes", []):
            nodes[int(n["id"])] = dict(n)
        for e in path.get("edges", []):
            edges.append(dict(e))

    if "path" in result:
        if result["path"]:
            add_path(result["path"])
    elif "paths" in result:
        for p in result["paths"]:
            add_path(p)
    elif "cycles" in result:
        for c in result["cycles"]:
            add_path(c)
    elif "nodes" in result and "edges" in result:
        for n in result["nodes"]:
            nodes[int(n["id"])] = dict(n)
        for e in result["edges"]:
            edges.append(dict(e))
    else:
        raise ValueError("Unsupported result dict (expected pair, yens, shortest, pattern, cycles, or expand result)")
    return nodes, edges


def to_networkx(result: Mapping[str, Any], *, multi: bool = False) -> Any:
    """Convert a path, paths, cycles, or expand result dict into a NetworkX graph.

    Returns a `networkx.DiGraph` by default, or a `networkx.MultiDiGraph` when
    ``multi=True`` to preserve parallel multi-type edges between the same node pair.
    """
    import networkx as nx  # type: ignore[import-not-found]

    nodes, edges = _iter_nodes_and_edges(result)
    graph = nx.MultiDiGraph() if multi else nx.DiGraph()
    for nid, n in nodes.items():
        attrs = {k: v for k, v in n.items() if k != "id"}
        graph.add_node(nid, **attrs)
    for e in edges:
        u, v = int(e["from"]), int(e["to"])
        if e.get("forward") is False:
            u, v = v, u
        attrs = {k: val for k, val in e.items() if k not in ("from", "to")}
        if multi:
            graph.add_edge(u, v, key=e.get("type"), **attrs)
        else:
            graph.add_edge(u, v, **attrs)
    return graph


def to_mermaid(result: Mapping[str, Any]) -> str:
    """Render a path, paths, cycles, or expand result dict as a Mermaid `graph LR` flowchart."""
    nodes, edges = _iter_nodes_and_edges(result)
    lines = ["graph LR"]
    for nid in sorted(nodes):
        n = nodes[nid]
        label = n.get("label", "Node")
        key = n.get("key", f"#{nid}")
        name = n.get("name", "")
        text = f"{label}:{key} ({name})" if name else f"{label}:{key}"
        lines.append(f'  n{nid}["{_mermaid_escape(text)}"]')
    seen: set[tuple[int, int, str]] = set()
    for e in edges:
        u, v = int(e["from"]), int(e["to"])
        if e.get("forward") is False:
            u, v = v, u
        et = _mermaid_escape(str(e.get("type", "LINK")))
        sig = (u, v, et)
        if sig in seen:
            continue
        seen.add(sig)
        lines.append(f"  n{u} -->|{et}| n{v}")
    return "\n".join(lines) + "\n"
