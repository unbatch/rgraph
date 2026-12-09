"""Strict static type definitions for ``rgraph`` (Python 3.9+ stdlib only)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Iterable, Literal, Mapping, Protocol, Sequence, TypedDict, Union

if TYPE_CHECKING:
    import networkx as nx
    import numpy as np
    from numpy.typing import NDArray

NodeRef = Union[int, str]
"""Node reference: non-negative dense integer node id, ``"Label:key"``, raw key, or ``"#id"``."""

AttrScalar = Union[str, int, float, bool]
"""Scalar attribute value accepted by :meth:`DeltaOverlay.patch_node`."""

AttrValue = Union[str, int, float, bool, None]
"""Scalar attribute value emitted in node/edge ``attrs`` dictionaries (``None`` for non-finite floats)."""

AttrMap = dict[str, AttrValue]
"""Attribute mapping attached to hydrated nodes and edges when ``include_attrs=True``."""

VerifyMode = Literal["structural", "full", "header_only"]
"""Snapshot verification depth passed to :meth:`Snapshot.open` and :meth:`Snapshot.from_bytes`."""

DirectionName = Literal[
    "undirected",
    "both",
    "outgoing",
    "out",
    "forward",
    "incoming",
    "in",
    "reverse",
    "schema",
    "mixed",
    "schema_reverse",
    "schema-reverse",
]
"""Traversal direction name accepted by query methods."""

ProfileDirection = Literal["undirected", "outgoing", "incoming", "schema", "schema_reverse"]
"""Canonical traversal direction stored in snapshot schema profiles."""

HotColScope = Literal["node", "arc", "edge"]
"""Named hot-column scope (``"edge"`` is accepted as an alias for ``"arc"``)."""

HotColType = Literal["i64", "u32", "f32", "f64"]
"""Element type of a named typed hot column."""


class _HasToPydict(Protocol):
    def to_pydict(self) -> Mapping[str, Iterable[object]]: ...


class _HasArrowCStream(Protocol):
    def __arrow_c_stream__(self, requested_schema: object = None) -> object: ...


class _HasToDictAsSeries(Protocol):
    def to_dict(self, *, as_series: bool = ...) -> Mapping[str, object]: ...


class _HasToDictOrient(Protocol):
    def to_dict(self, orient: str = ...) -> Mapping[str, object]: ...


class _HasToDictNoArgs(Protocol):
    def to_dict(self) -> Mapping[str, object]: ...


TabularInput = Union[
    Mapping[str, Iterable[object]],
    _HasToPydict,
    _HasArrowCStream,
    _HasToDictAsSeries,
    _HasToDictOrient,
    _HasToDictNoArgs,
]
"""Tabular input accepted by :func:`from_arrow` (PyArrow, Polars, Pandas, Arrow C Stream, or column dict)."""


# ---------------------------------------------------------------------------
# Wire input TypedDicts (compatible with Python 3.9+ without typing_extensions)
# ---------------------------------------------------------------------------


class _NamedHotPredicateRequired(TypedDict):
    name: str
    scope: HotColScope


_NamedHotPredicateIn = TypedDict("_NamedHotPredicateIn", {"in": list[int]}, total=False)


class NamedHotPredicateDict(_NamedHotPredicateRequired, _NamedHotPredicateIn, total=False):
    """JSON-compatible dictionary representation of a :class:`NamedHotPredicate`."""

    type: HotColType
    min: int | float
    max: int | float


class EdgePredicateDict(TypedDict, total=False):
    """JSON-compatible dictionary representation of an :class:`EdgePredicate`."""

    minTs: int
    maxTs: int
    minAmount: float
    maxAmount: float
    allowedNodeCodes: list[int]
    minNodeScore: float
    maxNodeScore: float
    named: list[NamedHotPredicateDict]


class TemporalBoundsDict(TypedDict, total=False):
    """JSON-compatible dictionary representation of :class:`TemporalBounds`."""

    monotonic: bool
    minTs: int
    maxTs: int
    minGap: int
    maxGap: int


class HopStageDict(TypedDict, total=False):
    """JSON-compatible dictionary representation of a :class:`HopStage`."""

    edgeTypes: list[str]
    targetLabels: list[str]


_DeltaEdgeEndpoints = TypedDict("_DeltaEdgeEndpoints", {"from": str, "to": str})


class DeltaAddEdgeDict(_DeltaEdgeEndpoints, total=False):
    """Wire dictionary for adding a directed edge in a :class:`DeltaOverlay`."""

    edgeType: str
    edge_type: str
    type: str
    weight: float
    timestamp: int
    amount: float


class DeltaDeleteEdgeDict(_DeltaEdgeEndpoints, total=False):
    """Wire dictionary for tombstoning an edge in a :class:`DeltaOverlay`."""

    edgeType: str
    edge_type: str
    type: str


class DeltaPatchNodeDict(TypedDict):
    """Wire dictionary for patching node attributes in a :class:`DeltaOverlay`."""

    node: str
    attrs: dict[str, AttrScalar]


class DeltaMutationDict(TypedDict, total=False):
    """Wire dictionary representation of a :class:`DeltaOverlay` mutation batch."""

    addEdges: Sequence[DeltaAddEdgeDict]
    deleteEdges: Sequence[DeltaDeleteEdgeDict]
    patchNodes: Sequence[DeltaPatchNodeDict]


class _QueryOptionsDict(TypedDict, total=False):
    direction: DirectionName
    hubThreshold: int
    edgeTypes: list[str]
    allowedLabels: list[str]
    excludeLabels: list[str]
    predicate: EdgePredicateDict
    temporal: TemporalBoundsDict
    hopTemplate: str | list[HopStageDict]


# ---------------------------------------------------------------------------
# Schema, metadata, and delta output TypedDicts
# ---------------------------------------------------------------------------


class LabelSpecDict(TypedDict):
    """Node label entry inside :class:`SchemaDict`."""

    id: int
    name: str
    penalized: bool


class _EdgeTypeSpecRequired(TypedDict):
    id: int
    name: str
    baseWeight: float
    directed: bool


class EdgeTypeSpecDict(_EdgeTypeSpecRequired, total=False):
    """Edge type entry inside :class:`SchemaDict`."""

    reverseWeight: float


class ProfileSpecDict(TypedDict):
    """Named traversal profile entry inside :class:`SchemaDict`."""

    name: str
    direction: ProfileDirection
    maxHops: int
    defaultCostCap: float
    hubThreshold: int
    exemptEndpoints: bool
    allowedTypes: int
    massLimits: int


class SchemaDict(TypedDict):
    """Embedded graph schema returned by :meth:`Snapshot.schema`."""

    degreePenaltyAlpha: float
    tieBreakEps: float
    symmetric: bool
    labels: list[LabelSpecDict]
    edgeTypes: list[EdgeTypeSpecDict]
    profiles: list[ProfileSpecDict]


class SnapshotInfoDict(TypedDict):
    """Snapshot provenance, memory footprint, and schema returned by :meth:`Snapshot.info`."""

    version: str
    dataset: str
    createdAt: int
    nodeCount: int
    edgeCount: int
    arcCount: int
    mappedBytes: int
    hotBytes: int
    totalBytes: int
    ownedBytes: int
    schema: SchemaDict


class DeltaStatsDict(TypedDict):
    """Live overlay counters and capacity limits returned by :meth:`Snapshot.delta_stats`."""

    revision: int
    addedEdges: int
    deletedEdges: int
    patchedNodes: int
    maxAddedEdges: int
    maxDeletedEdges: int
    maxPatchedNodes: int


# ---------------------------------------------------------------------------
# Query output TypedDicts (verified against rgraph-core report.rs & engine.rs)
# ---------------------------------------------------------------------------


class _NodeRequired(TypedDict):
    id: int
    label: str
    key: str
    name: str
    degree: int


class NodeDict(_NodeRequired, total=False):
    """Hydrated graph node returned by node lookups and path queries."""

    attrs: AttrMap


_HopEdgeRequired = TypedDict(
    "_HopEdgeRequired",
    {"from": int, "to": int, "type": str, "forward": bool},
)


class HopEdgeDict(_HopEdgeRequired, total=False):
    """Directed traversal hop inside a :class:`PathDict`."""

    attrs: AttrMap


class PathDict(TypedDict):
    """Weighted reconstructed path returned by path/cycle queries."""

    cost: float
    hops: int
    nodes: list[NodeDict]
    edges: list[HopEdgeDict]


class SearchStatsDict(TypedDict):
    """Work counters emitted by Bellman-Ford / reach / meet searches."""

    settled: int
    relaxed: int
    rounds: int
    cancelled: bool


class YenStatsDict(TypedDict):
    """Work counters emitted by Yen's k-shortest-paths search."""

    spurSearches: int
    candidates: int
    rejected: int
    settled: int
    relaxed: int
    budgetExhausted: bool
    pathLost: bool
    cancelled: bool


class PairResultDict(TypedDict):
    """Result returned by :meth:`Snapshot.pair`."""

    found: bool
    path: PathDict | None
    stats: SearchStatsDict


class YenResultDict(TypedDict):
    """Result returned by :meth:`Snapshot.yens`."""

    paths: list[PathDict]
    stats: YenStatsDict


class EnumerateResultDict(TypedDict):
    """Result returned by :meth:`Snapshot.shortest` and :meth:`Snapshot.pattern`."""

    paths: list[PathDict]
    truncated: bool
    cancelled: bool
    relaxed: int
    rejected: int


class _ExpandNodeRequired(TypedDict):
    id: int
    label: str
    key: str
    name: str
    degree: int
    hop: int


class ExpandNodeDict(_ExpandNodeRequired, total=False):
    """Node entry inside an :class:`ExpandResultDict` induced neighbourhood."""

    attrs: AttrMap


_ExpandEdgeRequired = TypedDict(
    "_ExpandEdgeRequired",
    {"from": int, "to": int, "type": str},
)


class ExpandEdgeDict(_ExpandEdgeRequired, total=False):
    """Induced edge entry inside an :class:`ExpandResultDict` neighbourhood."""

    attrs: AttrMap


class ExpandResultDict(TypedDict):
    """Result returned by :meth:`Snapshot.expand`."""

    nodeCount: int
    edgeCount: int
    truncated: bool
    hubsHeld: int
    nodes: list[ExpandNodeDict]
    edges: list[ExpandEdgeDict]


class ReachEntryDict(TypedDict):
    """Single reachable node entry inside :class:`ReachResultDict`."""

    node: NodeDict
    cost: float
    hops: int


class ReachResultDict(TypedDict):
    """Result returned by :meth:`Snapshot.reach`."""

    entries: list[ReachEntryDict]
    totalReached: int
    truncated: bool
    stats: SearchStatsDict


class MeetLegDict(TypedDict):
    """Per-seed leg cost and hop count inside :class:`MeetBridgeDict`."""

    seed: int
    cost: float
    hops: int


class MeetBridgeDict(TypedDict):
    """Meeting-point bridge node inside :class:`MeetResultDict`."""

    node: NodeDict
    seedsReached: int
    totalCost: float
    maxCost: float
    maxHops: int
    legs: list[MeetLegDict]


class MeetResultDict(TypedDict):
    """Result returned by :meth:`Snapshot.meet`."""

    bridges: list[MeetBridgeDict]
    totalCandidates: int
    stats: SearchStatsDict


class CyclesResultDict(TypedDict):
    """Result returned by :meth:`Snapshot.cycles`."""

    cycles: list[PathDict]
    truncated: bool
    cancelled: bool
    relaxed: int


class PprScoreDict(TypedDict):
    """Single Personalized PageRank entry inside :class:`PprResultDict`."""

    node: NodeDict
    score: float


class PprResultDict(TypedDict):
    """Result returned by :meth:`Snapshot.ppr`."""

    scores: list[PprScoreDict]
    pushes: int
    residualSum: float
    cancelled: bool


class ComponentEntryDict(TypedDict):
    """Largest weakly connected component entry inside :class:`ComponentsResultDict`."""

    root: NodeDict
    size: int


class ComponentsResultDict(TypedDict):
    """Result returned by :meth:`Snapshot.components`."""

    componentCount: int
    isolated: int
    elapsedMs: float
    largest: list[ComponentEntryDict]


GraphResultDict = Union[
    PairResultDict,
    YenResultDict,
    EnumerateResultDict,
    CyclesResultDict,
    ExpandResultDict,
]
"""Any graph-shaped query result accepted by :func:`to_networkx` and :func:`to_mermaid`."""

NumpyResultInput = Union[
    ReachResultDict,
    PprResultDict,
    ComponentsResultDict,
]
"""Any tabular query result accepted by :func:`to_numpy`."""


class ReachNumpyDict(TypedDict):
    """NumPy array bundle returned by :func:`to_numpy` for a :class:`ReachResultDict`."""

    nodes: NDArray[np.uint32]
    costs: NDArray[np.float64]
    hops: NDArray[np.uint8]


class PprNumpyDict(TypedDict):
    """NumPy array bundle returned by :func:`to_numpy` for a :class:`PprResultDict`."""

    nodes: NDArray[np.uint32]
    scores: NDArray[np.float64]


class ComponentsNumpyDict(TypedDict):
    """NumPy array bundle returned by :func:`to_numpy` for a :class:`ComponentsResultDict`."""

    roots: NDArray[np.uint32]
    sizes: NDArray[np.uint32]


NumpyResultDict = Union[ReachNumpyDict, PprNumpyDict, ComponentsNumpyDict]

if TYPE_CHECKING:
    NxDiGraph = nx.DiGraph[int]
    NxMultiDiGraph = nx.MultiDiGraph[int]
