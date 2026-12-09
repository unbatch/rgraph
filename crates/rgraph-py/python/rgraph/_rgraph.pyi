"""Type stubs for the native PyO3 extension module `rgraph._rgraph`."""

from __future__ import annotations

from typing import Final, Sequence

from ._types import VerifyMode

__version__: Final[str]

class _NativeSnapshot:
    @staticmethod
    def open(
        path: str,
        verify: bool = False,
        verify_mode: VerifyMode = "structural",
        max_dense_bytes: int | None = None,
    ) -> _NativeSnapshot: ...
    @staticmethod
    def from_bytes(
        data: bytes,
        verify: bool = False,
        verify_mode: VerifyMode = "structural",
        max_dense_bytes: int | None = None,
    ) -> _NativeSnapshot: ...
    @staticmethod
    def build_from_columns(
        node_keys: Sequence[str],
        node_labels: Sequence[str],
        node_names: Sequence[str],
        edge_srcs: Sequence[str],
        edge_dsts: Sequence[str],
        edge_types: Sequence[str],
        edge_weights: Sequence[float | None] | None = None,
        dataset: str = "arrow",
        degree_penalty_alpha: float = 0.0,
        edge_timestamps: Sequence[int] | None = None,
        edge_amounts: Sequence[float] | None = None,
        node_codes: Sequence[int] | None = None,
        node_scores: Sequence[float] | None = None,
    ) -> _NativeSnapshot: ...
    def warm(self) -> None: ...
    def warm_hybrid(self) -> None: ...
    def clear_searchers(self) -> None: ...
    def save(self, path: str) -> int: ...
    def to_bytes(self) -> bytes: ...
    @property
    def node_count(self) -> int: ...
    @property
    def edge_count(self) -> int: ...
    def schema_json(self) -> str: ...
    def info_json(self) -> str: ...
    def resolve_ref(self, spec: str) -> int | None: ...
    def apply_delta_json(self, mutation_json: str) -> str: ...
    def delta_stats_json(self) -> str: ...
    def clear_delta(self) -> None: ...
    def node_json(
        self,
        node_id: int,
        include_attrs: bool = False,
        delta_json: str | None = None,
    ) -> str: ...
    def search_nodes_json(
        self,
        query: str,
        label: str | None = None,
        limit: int = 20,
        sort_by_degree: bool = False,
        include_attrs: bool = False,
        delta_json: str | None = None,
    ) -> str: ...
    def pair_json(
        self,
        source: int,
        target: int,
        profile: str | None = None,
        max_hops: int | None = None,
        cost_cap: float | None = None,
        include_attrs: bool = False,
        opts_json: str | None = None,
        delta_json: str | None = None,
    ) -> str: ...
    def yens_json(
        self,
        source: int,
        target: int,
        k: int = 5,
        profile: str | None = None,
        max_hops: int | None = None,
        cost_cap: float | None = None,
        include_attrs: bool = False,
        opts_json: str | None = None,
        delta_json: str | None = None,
    ) -> str: ...
    def shortest_json(
        self,
        source: int,
        target: int,
        profile: str | None = None,
        min_hops: int = 1,
        max_hops: int | None = None,
        limit: int = 50,
        include_attrs: bool = False,
        opts_json: str | None = None,
        delta_json: str | None = None,
    ) -> str: ...
    def pattern_json(
        self,
        source: int,
        target: int,
        profile: str | None = None,
        min_hops: int = 1,
        max_hops: int | None = None,
        limit: int = 50,
        include_attrs: bool = False,
        opts_json: str | None = None,
        delta_json: str | None = None,
    ) -> str: ...
    def expand_json(
        self,
        source: int,
        depth: int = 2,
        limit: int = 200,
        profile: str | None = None,
        include_attrs: bool = False,
        opts_json: str | None = None,
        delta_json: str | None = None,
    ) -> str: ...
    def reach_json(
        self,
        source: int,
        profile: str | None = None,
        max_hops: int | None = None,
        cost_cap: float | None = None,
        limit: int = 200,
        include_attrs: bool = False,
        opts_json: str | None = None,
        delta_json: str | None = None,
    ) -> str: ...
    def meet_json(
        self,
        seeds: Sequence[int],
        profile: str | None = None,
        max_hops: int | None = None,
        cost_cap: float | None = None,
        min_seeds: int = 2,
        limit: int = 100,
        include_attrs: bool = False,
        opts_json: str | None = None,
        delta_json: str | None = None,
    ) -> str: ...
    def cycles_json(
        self,
        seed: int,
        profile: str | None = None,
        min_hops: int = 2,
        max_hops: int | None = None,
        cost_cap: float | None = None,
        limit: int = 50,
        include_attrs: bool = False,
        opts_json: str | None = None,
        delta_json: str | None = None,
    ) -> str: ...
    def ppr_json(
        self,
        seeds: Sequence[int],
        profile: str | None = None,
        alpha: float = 0.15,
        eps: float = 1e-4,
        limit: int = 50,
        include_attrs: bool = False,
        opts_json: str | None = None,
        delta_json: str | None = None,
    ) -> str: ...
    def components_json(
        self,
        top: int = 10,
        profile: str | None = None,
        opts_json: str | None = None,
        delta_json: str | None = None,
    ) -> str: ...
