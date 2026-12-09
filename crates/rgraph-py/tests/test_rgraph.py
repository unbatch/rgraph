"""End-to-end tests for rgraph Python bindings, Arrow/NumPy/NetworkX/Mermaid helpers."""

from __future__ import annotations

from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import networkx as nx
import numpy as np
import pyarrow as pa
import pytest
import rgraph


def _build_arrow_snapshot() -> rgraph.Snapshot:
    nodes = pa.table(
        {
            "key": ["p_alice", "p_bob", "p_carol", "org_acme", "acc_1", "iso"],
            "label": ["Person", "Person", "Person", "Organization", "Account", "Person"],
            "name": ["Alice", "Bob", "Carol", "Acme Corp", "Checking 1", "Isolated"],
        }
    )
    edges = pa.table(
        {
            "src": ["p_alice", "p_alice", "p_bob", "p_bob", "p_alice"],
            "dst": ["p_bob", "org_acme", "org_acme", "p_carol", "acc_1"],
            "type": ["KNOWS", "OWNS", "WORKS_AT", "KNOWS", "HAS_ACCOUNT"],
            "weight": [1.0, 1.2, 2.0, 1.0, 1.5],
        }
    )
    return rgraph.from_arrow(nodes, edges, dataset="py-test")


def test_arrow_roundtrip_queries_and_helpers(tmp_path: Path) -> None:
    snap = _build_arrow_snapshot()
    assert snap.node_count == 6
    assert snap.edge_count == 5
    snap.warm()

    # Save to disk + reopen zero-copy + bytes roundtrip.
    out_file = tmp_path / "sample.rgraph"
    written = snap.save(str(out_file))
    assert written > 0
    reopened = rgraph.Snapshot.open(str(out_file), verify=True)
    assert reopened.node_count == 6
    assert reopened.edge_count == 5

    raw = reopened.to_bytes()
    from_mem = rgraph.Snapshot.from_bytes(raw, verify=True)
    assert from_mem.resolve_ref("Person:p_alice") == 0
    assert from_mem.resolve_ref("missing") is None
    assert '"OWNS"' in from_mem.schema_json()

    info = from_mem.info()
    assert info["dataset"] == "py-test"

    node0 = from_mem.node("p_alice")
    assert node0["name"] == "Alice"

    hits = from_mem.search_nodes("acme", label="Organization", limit=5)
    assert len(hits) == 1 and hits[0]["key"] == "org_acme"

    pair = from_mem.pair("p_alice", "p_carol", max_hops=4, cost_cap=10.0)
    assert pair["found"] is True
    assert pair["path"] is not None
    assert pair["path"]["hops"] == 2

    yens = from_mem.yens("p_alice", "p_carol", k=2, max_hops=4, cost_cap=10.0)
    assert len(yens["paths"]) == 2

    shortest = from_mem.shortest("p_alice", "p_carol", max_hops=4)
    assert len(shortest["paths"]) == 1

    pattern = from_mem.pattern("p_alice", "p_carol", min_hops=2, max_hops=3)
    assert len(pattern["paths"]) == 2

    exp = from_mem.expand("p_alice", depth=2, limit=20)
    assert exp["nodeCount"] == 5

    reach = from_mem.reach("p_alice", max_hops=3, cost_cap=10.0)
    assert reach["totalReached"] == 4
    reach_np = rgraph.to_numpy(reach)
    assert reach_np["nodes"].dtype == np.uint32
    assert reach_np["costs"].dtype == np.float64
    assert len(reach_np["nodes"]) == 4

    meet = from_mem.meet(["p_alice", "p_carol"], max_hops=3, cost_cap=10.0)
    assert len(meet["bridges"]) >= 1

    cycles = from_mem.cycles("p_alice", min_hops=3, max_hops=4, cost_cap=10.0)
    assert len(cycles["cycles"]) >= 1

    ppr = from_mem.ppr(["p_alice"], alpha=0.15, eps=1e-4, limit=10)
    ppr_np = rgraph.to_numpy(ppr)
    assert ppr_np["scores"].dtype == np.float64
    assert len(ppr_np["nodes"]) > 0

    comp = from_mem.components(top=5)
    assert comp["componentCount"] == 2
    assert comp["isolated"] == 1
    comp_np = rgraph.to_numpy(comp)
    assert comp_np["sizes"].tolist() == [5, 1]

    # NetworkX & Mermaid helpers.
    g = rgraph.to_networkx(yens)
    assert isinstance(g, nx.DiGraph)
    assert g.number_of_nodes() >= 3
    assert g.number_of_edges() >= 2

    mmd = rgraph.to_mermaid(pair)
    assert mmd.startswith("graph LR\n")
    assert "-->|KNOWS|" in mmd


def test_gil_released_concurrent_threads() -> None:
    snap = _build_arrow_snapshot()

    def worker(i: int) -> bool:
        res = snap.pair("p_alice", "p_carol", max_hops=4, cost_cap=10.0)
        return bool(res["found"]) and i >= 0

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(worker, range(64)))
    assert all(results)


def test_edge_cases_empty_pair_pandas_arrow_stream_and_invalid_refs() -> None:
    snap = _build_arrow_snapshot()

    # Disconnected pair (path=None) must convert cleanly to empty DiGraph & Mermaid.
    unreached = snap.pair("p_alice", "iso", max_hops=4, cost_cap=10.0)
    assert unreached["found"] is False
    assert unreached["path"] is None
    empty_g = rgraph.to_networkx(unreached)
    assert empty_g.number_of_nodes() == 0
    assert empty_g.number_of_edges() == 0
    assert rgraph.to_mermaid(unreached) == "graph LR\n"

    # Reject bool and negative node IDs cleanly.
    with pytest.raises(TypeError):
        snap.node(True)
    with pytest.raises(ValueError):
        snap.node(-1)

    # Pandas-style DataFrame (default to_dict returns {col: {idx: val}}, orient="list" returns lists).
    class FakePandasDF:
        def __init__(self, cols: dict[str, list[object]]) -> None:
            self._cols = cols

        def to_dict(self, orient: str = "dict") -> Mapping[str, object]:
            if orient == "list":
                return dict(self._cols)
            return {k: dict(enumerate(v)) for k, v in self._cols.items()}

    pd_nodes = FakePandasDF({"key": ["a", "b"], "label": ["Person", "Person"], "name": ["A", "B"]})
    pd_edges = FakePandasDF({"src": ["a"], "dst": ["b"], "type": ["KNOWS"]})
    pd_snap = rgraph.from_arrow(pd_nodes, pd_edges)
    assert pd_snap.node_count == 2 and pd_snap.edge_count == 1
    assert pd_snap.pair("a", "b")["found"] is True

    # Pure Arrow C Stream producer (__arrow_c_stream__ only).
    class StreamWrapper:
        def __init__(self, table: pa.Table) -> None:
            self._table = table

        def __arrow_c_stream__(self, requested_schema: object = None) -> object:
            return self._table.__arrow_c_stream__(requested_schema)

    n_tbl = pa.table({"key": ["x", "y"], "label": ["N", "N"], "name": ["X", "Y"]})
    e_tbl = pa.table({"src": ["x"], "dst": ["y"], "type": ["E"]})
    stream_snap = rgraph.from_arrow(StreamWrapper(n_tbl), StreamWrapper(e_tbl))
    assert stream_snap.node_count == 2 and stream_snap.edge_count == 1
    assert stream_snap.pair("x", "y")["found"] is True


def test_v04_parity_predicate_temporal_hop_template_and_delta() -> None:
    nodes = pa.table(
        {
            "key": ["p0", "o1", "o2", "p3"],
            "label": ["Person", "Org", "Org", "Person"],
            "name": ["Alice", "Org1", "Org2", "Bob"],
            "code": [1, 2, 2, 1],
            "score": [0.2, 0.8, 0.9, 0.4],
        }
    )
    edges = pa.table(
        {
            "src": ["p0", "o1", "o2", "p0"],
            "dst": ["o1", "o2", "p3", "p3"],
            "type": ["OWNS", "PAYS", "OWNS", "KNOWS"],
            "weight": [1.0, 1.0, 1.0, 5.0],
            "timestamp": [1000, 1100, 1200, 500],
            "amount": [500.0, 2000.0, 5000.0, 10.0],
        }
    )
    snap = rgraph.from_arrow(nodes, edges, dataset="py-v04")

    # 1. EdgePredicate (min_amount + allowed_node_codes + min_node_score).
    pred_ok = snap.pair(
        "p0",
        "p3",
        predicate=rgraph.EdgePredicate(
            min_amount=500.0,
            allowed_node_codes=[1, 2],
            min_node_score=0.1,
        ),
    )
    assert pred_ok["found"] is True
    assert pred_ok["path"] is not None
    assert pred_ok["path"]["hops"] == 3

    pred_blocked = snap.pair("p0", "p3", predicate=rgraph.EdgePredicate(min_amount=1000.0))
    assert pred_blocked["found"] is False

    # 2. TemporalBounds (monotonic + max_gap).
    temp_ok = snap.pair(
        "p0",
        "p3",
        edge_types=["OWNS", "PAYS"],
        temporal=rgraph.TemporalBounds(monotonic=True, max_gap=150),
    )
    assert temp_ok["found"] is True
    assert temp_ok["path"] is not None
    assert temp_ok["path"]["hops"] == 3

    temp_blocked = snap.pair(
        "p0",
        "p3",
        edge_types=["OWNS", "PAYS"],
        temporal=rgraph.TemporalBounds(monotonic=True, max_gap=50),
    )
    assert temp_blocked["found"] is False

    # 3. HopTemplate (both structured HopStage list and string spec).
    tpl_stages = snap.pair(
        "p0",
        "p3",
        hop_template=rgraph.HopTemplate(
            [
                rgraph.HopStage(edge_types=["OWNS"], target_labels=["Org"]),
                rgraph.HopStage(edge_types=["PAYS"], target_labels=["Org"]),
                rgraph.HopStage(edge_types=["OWNS"], target_labels=["Person"]),
            ]
        ),
    )
    assert tpl_stages["found"] is True
    assert tpl_stages["path"] is not None
    assert tpl_stages["path"]["hops"] == 3

    tpl_str = snap.pair("p0", "p3", hop_template="OWNS:Org,PAYS:Org,OWNS:Person")
    assert tpl_str["found"] is True

    tpl_miss = snap.pair("p0", "p3", hop_template="KNOWS,KNOWS")
    assert tpl_miss["found"] is False

    # 4. DeltaOverlay: standalone per-query delta (non-mutating) AND persistent apply_delta/clear_delta.
    ephemeral = (
        rgraph.DeltaOverlay()
        .add_edge("p0", "p3", "PAYS", weight=0.25, timestamp=1500, amount=9999.0)
        .patch_node("p0", {"tier": "ephemeral"})
    )
    res_eph = snap.pair("p0", "p3", include_attrs=True, delta=ephemeral)
    assert res_eph["found"] is True
    assert res_eph["path"] is not None
    assert res_eph["path"]["hops"] == 1
    assert res_eph["path"]["nodes"][0]["attrs"]["tier"] == "ephemeral"
    # Base snapshot overlay remains empty after per-query delta.
    assert snap.delta_stats()["addedEdges"] == 0

    # Persistent overlay via apply_delta.
    stats = snap.apply_delta(
        rgraph.DeltaOverlay()
        .delete_edge("p0", "o1", "OWNS")
        .add_edge("p0", "p3", "PAYS", weight=0.5)
        .patch_node("p0", {"tier": "vip"})
    )
    assert stats["addedEdges"] == 1
    assert stats["deletedEdges"] == 1
    assert stats["patchedNodes"] == 1

    res_live = snap.pair("p0", "p3", include_attrs=True)
    assert res_live["found"] is True
    assert res_live["path"] is not None
    assert res_live["path"]["hops"] == 1
    assert res_live["path"]["nodes"][0]["attrs"]["tier"] == "vip"

    # Deleting p0->o1 OWNS breaks the OWNS,PAYS,OWNS template.
    assert snap.pair("p0", "p3", hop_template="OWNS,PAYS,OWNS")["found"] is False

    rev_before_clear = stats["revision"]
    snap.clear_delta()
    after_clear_stats = snap.delta_stats()
    assert after_clear_stats["addedEdges"] == 0
    assert after_clear_stats["revision"] > rev_before_clear
    assert snap.pair("p0", "p3", hop_template="OWNS,PAYS,OWNS")["found"] is True

    # Unsupported chronological temporal/hop_template on non-temporal queries raises ValueError (never silently ignored).
    with pytest.raises(ValueError):
        snap.reach("p0", temporal=rgraph.TemporalBounds(monotonic=True))
    with pytest.raises(ValueError):
        snap.shortest("p0", "p3", hop_template="OWNS,PAYS,OWNS")
    # Pure [min_ts, max_ts] window on reach works and filters edges properly.
    ts_reach = snap.reach("p0", temporal=rgraph.TemporalBounds(min_ts=950, max_ts=1050))
    assert ts_reach["totalReached"] >= 1

    # 5. NamedHotPredicate (dataclass & dict forms): fail-closed on missing column and reject
    #    mutually exclusive `values` (`in`) + `min_val`/`max_val`, bad scope, and inverted bounds.
    missing_dc = snap.pair(
        "p0",
        "p3",
        predicate=rgraph.EdgePredicate(
            named=[rgraph.NamedHotPredicate(name="fee", scope="arc", col_type="f64", min_val=1.0)]
        ),
    )
    assert missing_dc["found"] is False

    missing_dict = snap.pair(
        "p0",
        "p3",
        predicate=rgraph.EdgePredicate(
            named=[{"name": "tier", "scope": "node", "type": "u32", "in": [1, 2]}]
        ),
    )
    assert missing_dict["found"] is False

    with pytest.raises(ValueError):
        snap.pair(
            "p0",
            "p3",
            predicate=rgraph.EdgePredicate(
                named=[
                    rgraph.NamedHotPredicate(
                        name="tier", scope="node", col_type="u32", values=[1, 2], min_val=0
                    )
                ]
            ),
        )
    with pytest.raises(ValueError):
        snap.pair(
            "p0",
            "p3",
            predicate=rgraph.EdgePredicate(
                named=[rgraph.NamedHotPredicate(name="fee", scope="graph", col_type="f64", min_val=1.0)]  # ty: ignore[invalid-argument-type]
            ),
        )
    with pytest.raises(ValueError):
        snap.pair(
            "p0",
            "p3",
            predicate=rgraph.EdgePredicate(
                named=[
                    rgraph.NamedHotPredicate(
                        name="fee", scope="arc", col_type="f64", min_val=10.0, max_val=2.0
                    )
                ]
            ),
        )


def test_milestone_1c_verify_mode_warm_hybrid_and_searcher_controls(tmp_path: Path) -> None:
    snap = rgraph.from_arrow(
        {"key": ["a", "b", "c"], "label": ["Person", "Person", "Person"]},
        {"src": ["a", "b"], "dst": ["b", "c"], "type": ["KNOWS", "KNOWS"]},
    )
    path = tmp_path / "m1c.rgraph"
    snap.save(path)
    raw = snap.to_bytes()

    modes: tuple[rgraph.VerifyMode, ...] = ("structural", "full", "header_only")
    for mode in modes:
        s_disk = rgraph.Snapshot.open(path, verify_mode=mode, max_dense_bytes=1024 * 1024)
        s_disk.warm_hybrid()
        assert s_disk.pair("a", "c")["found"] is True
        s_disk.clear_searchers()

        s_mem = rgraph.Snapshot.from_bytes(raw, verify_mode=mode, max_dense_bytes=1024 * 1024)
        s_mem.warm_hybrid()
        assert s_mem.pair("a", "c")["found"] is True
        s_mem.clear_searchers()

    with pytest.raises(ValueError):
        rgraph.Snapshot.open(str(path), verify_mode="invalid")  # ty: ignore[invalid-argument-type]
    with pytest.raises(ValueError):
        rgraph.Snapshot.open(str(path), verify=True, verify_mode="header_only")
    with pytest.raises(ValueError):
        rgraph.Snapshot.from_bytes(raw, verify_mode="invalid")  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError):
        rgraph.Snapshot.open(str(path), max_dense_bytes=True)
    with pytest.raises(ValueError):
        rgraph.Snapshot.open(str(path), max_dense_bytes=-1)
    with pytest.raises(TypeError):
        rgraph.Snapshot.from_bytes(raw, max_dense_bytes=False)
    with pytest.raises(ValueError):
        rgraph.Snapshot.from_bytes(raw, max_dense_bytes=-16)
    s_zero = rgraph.Snapshot.open(str(path), max_dense_bytes=0)
    assert s_zero.pair("a", "c")["found"] is True
    s_zero.clear_searchers()


def test_public_type_exports() -> None:
    expected = (
        "NodeRef",
        "VerifyMode",
        "DirectionName",
        "HotColScope",
        "HotColType",
        "PairResultDict",
        "YenResultDict",
        "ExpandResultDict",
        "ReachResultDict",
        "MeetResultDict",
        "CyclesResultDict",
        "PprResultDict",
        "ComponentsResultDict",
        "SchemaDict",
        "SnapshotInfoDict",
        "DeltaStatsDict",
    )
    for name in expected:
        assert hasattr(rgraph, name), f"missing public type export {name}"
        assert name in rgraph.__all__, f"{name} missing from rgraph.__all__"



