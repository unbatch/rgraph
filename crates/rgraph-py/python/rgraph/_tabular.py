"""Internal stdlib-only tabular column extractors shared by ``rgraph.polars`` and ``rgraph.duckdb``."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import cast

from ._types import (
    ComponentsResultDict,
    CyclesResultDict,
    EnumerateResultDict,
    ExpandResultDict,
    MeetResultDict,
    NodeDict,
    PairResultDict,
    PathDict,
    PprResultDict,
    ReachResultDict,
    YenResultDict,
)


def encode_attrs_json(attrs: Mapping[str, object] | None) -> str | None:
    """Serialize an optional node/edge attribute mapping as deterministic UTF-8 JSON."""
    if not attrs:
        return None
    return json.dumps(dict(attrs), ensure_ascii=False, sort_keys=True, allow_nan=False)


def _node_by_id(nodes: list[NodeDict]) -> dict[int, NodeDict]:
    return {int(n["id"]): n for n in nodes}


def _append_path_hops(
    path: PathDict,
    *,
    path_rank: int | None,
    ranks: list[int],
    steps: list[int],
    from_ids: list[int],
    from_keys: list[str],
    from_labels: list[str],
    from_names: list[str],
    to_ids: list[int],
    to_keys: list[str],
    to_labels: list[str],
    to_names: list[str],
    edge_types: list[str],
    forwards: list[bool],
    path_costs: list[float],
    path_hops: list[int],
    attrs_jsons: list[str | None],
) -> None:
    by_id = _node_by_id(path["nodes"])
    cost = float(path["cost"])
    hops = int(path["hops"])
    for step_idx, edge in enumerate(path["edges"], start=1):
        u_id = int(edge["from"])
        v_id = int(edge["to"])
        u_node = by_id.get(u_id)
        v_node = by_id.get(v_id)
        if path_rank is not None:
            ranks.append(path_rank)
        steps.append(step_idx)
        from_ids.append(u_id)
        from_keys.append(str(u_node["key"]) if u_node is not None else f"#{u_id}")
        from_labels.append(str(u_node["label"]) if u_node is not None else "")
        from_names.append(str(u_node["name"]) if u_node is not None else "")
        to_ids.append(v_id)
        to_keys.append(str(v_node["key"]) if v_node is not None else f"#{v_id}")
        to_labels.append(str(v_node["label"]) if v_node is not None else "")
        to_names.append(str(v_node["name"]) if v_node is not None else "")
        edge_types.append(str(edge["type"]))
        forwards.append(bool(edge["forward"]))
        path_costs.append(cost)
        path_hops.append(hops)
        attrs_jsons.append(encode_attrs_json(edge.get("attrs")))


def extract_pair_columns(result: PairResultDict) -> dict[str, list[object]]:
    """Extract typed hop-level columns from a :class:`PairResultDict`."""
    ranks: list[int] = []
    steps: list[int] = []
    from_ids: list[int] = []
    from_keys: list[str] = []
    from_labels: list[str] = []
    from_names: list[str] = []
    to_ids: list[int] = []
    to_keys: list[str] = []
    to_labels: list[str] = []
    to_names: list[str] = []
    edge_types: list[str] = []
    forwards: list[bool] = []
    path_costs: list[float] = []
    path_hops: list[int] = []
    attrs_jsons: list[str | None] = []

    path = result.get("path")
    if path is not None:
        _append_path_hops(
            path,
            path_rank=None,
            ranks=ranks,
            steps=steps,
            from_ids=from_ids,
            from_keys=from_keys,
            from_labels=from_labels,
            from_names=from_names,
            to_ids=to_ids,
            to_keys=to_keys,
            to_labels=to_labels,
            to_names=to_names,
            edge_types=edge_types,
            forwards=forwards,
            path_costs=path_costs,
            path_hops=path_hops,
            attrs_jsons=attrs_jsons,
        )

    return {
        "step": cast(list[object], steps),
        "from_id": cast(list[object], from_ids),
        "from_key": cast(list[object], from_keys),
        "from_label": cast(list[object], from_labels),
        "from_name": cast(list[object], from_names),
        "to_id": cast(list[object], to_ids),
        "to_key": cast(list[object], to_keys),
        "to_label": cast(list[object], to_labels),
        "to_name": cast(list[object], to_names),
        "edge_type": cast(list[object], edge_types),
        "forward": cast(list[object], forwards),
        "path_cost": cast(list[object], path_costs),
        "path_hops": cast(list[object], path_hops),
        "attrs_json": cast(list[object], attrs_jsons),
    }


def extract_paths_columns(
    result: YenResultDict | EnumerateResultDict | CyclesResultDict,
) -> dict[str, list[object]]:
    """Extract typed hop-level columns from a multi-path or cycle result dict."""
    ranks: list[int] = []
    steps: list[int] = []
    from_ids: list[int] = []
    from_keys: list[str] = []
    from_labels: list[str] = []
    from_names: list[str] = []
    to_ids: list[int] = []
    to_keys: list[str] = []
    to_labels: list[str] = []
    to_names: list[str] = []
    edge_types: list[str] = []
    forwards: list[bool] = []
    path_costs: list[float] = []
    path_hops: list[int] = []
    attrs_jsons: list[str | None] = []

    if "paths" in result:
        raw_paths = cast("YenResultDict | EnumerateResultDict", result)["paths"]
    elif "cycles" in result:
        raw_paths = result["cycles"]
    else:
        raise ValueError("Expected a yens, shortest, pattern, or cycles result dict")

    for rank_idx, path in enumerate(raw_paths, start=1):
        _append_path_hops(
            path,
            path_rank=rank_idx,
            ranks=ranks,
            steps=steps,
            from_ids=from_ids,
            from_keys=from_keys,
            from_labels=from_labels,
            from_names=from_names,
            to_ids=to_ids,
            to_keys=to_keys,
            to_labels=to_labels,
            to_names=to_names,
            edge_types=edge_types,
            forwards=forwards,
            path_costs=path_costs,
            path_hops=path_hops,
            attrs_jsons=attrs_jsons,
        )

    return {
        "path_rank": cast(list[object], ranks),
        "step": cast(list[object], steps),
        "from_id": cast(list[object], from_ids),
        "from_key": cast(list[object], from_keys),
        "from_label": cast(list[object], from_labels),
        "from_name": cast(list[object], from_names),
        "to_id": cast(list[object], to_ids),
        "to_key": cast(list[object], to_keys),
        "to_label": cast(list[object], to_labels),
        "to_name": cast(list[object], to_names),
        "edge_type": cast(list[object], edge_types),
        "forward": cast(list[object], forwards),
        "path_cost": cast(list[object], path_costs),
        "path_hops": cast(list[object], path_hops),
        "attrs_json": cast(list[object], attrs_jsons),
    }


def extract_ppr_columns(result: PprResultDict) -> dict[str, list[object]]:
    """Extract typed columns from a :class:`PprResultDict`."""
    ranks: list[int] = []
    node_ids: list[int] = []
    labels: list[str] = []
    keys: list[str] = []
    names: list[str] = []
    degrees: list[int] = []
    scores: list[float] = []
    attrs_jsons: list[str | None] = []

    for rank_idx, entry in enumerate(result["scores"], start=1):
        node = entry["node"]
        ranks.append(rank_idx)
        node_ids.append(int(node["id"]))
        labels.append(str(node["label"]))
        keys.append(str(node["key"]))
        names.append(str(node["name"]))
        degrees.append(int(node["degree"]))
        scores.append(float(entry["score"]))
        attrs_jsons.append(encode_attrs_json(node.get("attrs")))

    return {
        "rank": cast(list[object], ranks),
        "node_id": cast(list[object], node_ids),
        "label": cast(list[object], labels),
        "key": cast(list[object], keys),
        "name": cast(list[object], names),
        "degree": cast(list[object], degrees),
        "score": cast(list[object], scores),
        "attrs_json": cast(list[object], attrs_jsons),
    }


def extract_components_columns(result: ComponentsResultDict) -> dict[str, list[object]]:
    """Extract typed columns from a :class:`ComponentsResultDict`."""
    ranks: list[int] = []
    root_ids: list[int] = []
    root_labels: list[str] = []
    root_keys: list[str] = []
    root_names: list[str] = []
    root_degrees: list[int] = []
    sizes: list[int] = []
    comp_counts: list[int] = []
    isolated_counts: list[int] = []

    comp_count = int(result["componentCount"])
    isolated = int(result["isolated"])
    for rank_idx, entry in enumerate(result["largest"], start=1):
        root = entry["root"]
        ranks.append(rank_idx)
        root_ids.append(int(root["id"]))
        root_labels.append(str(root["label"]))
        root_keys.append(str(root["key"]))
        root_names.append(str(root["name"]))
        root_degrees.append(int(root["degree"]))
        sizes.append(int(entry["size"]))
        comp_counts.append(comp_count)
        isolated_counts.append(isolated)

    return {
        "rank": cast(list[object], ranks),
        "root_id": cast(list[object], root_ids),
        "root_label": cast(list[object], root_labels),
        "root_key": cast(list[object], root_keys),
        "root_name": cast(list[object], root_names),
        "root_degree": cast(list[object], root_degrees),
        "size": cast(list[object], sizes),
        "component_count": cast(list[object], comp_counts),
        "isolated": cast(list[object], isolated_counts),
    }


def extract_expand_columns(
    result: ExpandResultDict,
) -> tuple[dict[str, list[object]], dict[str, list[object]]]:
    """Extract typed ``(nodes_cols, edges_cols)`` from an :class:`ExpandResultDict`."""
    node_ids: list[int] = []
    labels: list[str] = []
    keys: list[str] = []
    names: list[str] = []
    degrees: list[int] = []
    hops: list[int] = []
    node_attrs: list[str | None] = []

    for node in result["nodes"]:
        node_ids.append(int(node["id"]))
        labels.append(str(node["label"]))
        keys.append(str(node["key"]))
        names.append(str(node["name"]))
        degrees.append(int(node["degree"]))
        hops.append(int(node["hop"]))
        node_attrs.append(encode_attrs_json(node.get("attrs")))

    from_ids: list[int] = []
    to_ids: list[int] = []
    edge_types: list[str] = []
    edge_attrs: list[str | None] = []

    for edge in result["edges"]:
        from_ids.append(int(edge["from"]))
        to_ids.append(int(edge["to"]))
        edge_types.append(str(edge["type"]))
        edge_attrs.append(encode_attrs_json(edge.get("attrs")))

    nodes_cols = {
        "node_id": cast(list[object], node_ids),
        "label": cast(list[object], labels),
        "key": cast(list[object], keys),
        "name": cast(list[object], names),
        "degree": cast(list[object], degrees),
        "hop": cast(list[object], hops),
        "attrs_json": cast(list[object], node_attrs),
    }
    edges_cols = {
        "from_id": cast(list[object], from_ids),
        "to_id": cast(list[object], to_ids),
        "edge_type": cast(list[object], edge_types),
        "attrs_json": cast(list[object], edge_attrs),
    }
    return nodes_cols, edges_cols


def extract_reach_columns(result: ReachResultDict) -> dict[str, list[object]]:
    """Extract typed columns from a :class:`ReachResultDict`."""
    node_ids: list[int] = []
    labels: list[str] = []
    keys: list[str] = []
    names: list[str] = []
    degrees: list[int] = []
    costs: list[float] = []
    hops: list[int] = []
    attrs_jsons: list[str | None] = []

    for entry in result["entries"]:
        node = entry["node"]
        node_ids.append(int(node["id"]))
        labels.append(str(node["label"]))
        keys.append(str(node["key"]))
        names.append(str(node["name"]))
        degrees.append(int(node["degree"]))
        costs.append(float(entry["cost"]))
        hops.append(int(entry["hops"]))
        attrs_jsons.append(encode_attrs_json(node.get("attrs")))

    return {
        "node_id": cast(list[object], node_ids),
        "label": cast(list[object], labels),
        "key": cast(list[object], keys),
        "name": cast(list[object], names),
        "degree": cast(list[object], degrees),
        "cost": cast(list[object], costs),
        "hops": cast(list[object], hops),
        "attrs_json": cast(list[object], attrs_jsons),
    }


def extract_meet_columns(result: MeetResultDict) -> dict[str, list[object]]:
    """Extract typed columns from a :class:`MeetResultDict`."""
    ranks: list[int] = []
    node_ids: list[int] = []
    labels: list[str] = []
    keys: list[str] = []
    names: list[str] = []
    degrees: list[int] = []
    seeds_reached: list[int] = []
    total_costs: list[float] = []
    max_costs: list[float] = []
    max_hops: list[int] = []
    attrs_jsons: list[str | None] = []

    for rank_idx, bridge in enumerate(result["bridges"], start=1):
        node = bridge["node"]
        ranks.append(rank_idx)
        node_ids.append(int(node["id"]))
        labels.append(str(node["label"]))
        keys.append(str(node["key"]))
        names.append(str(node["name"]))
        degrees.append(int(node["degree"]))
        seeds_reached.append(int(bridge["seedsReached"]))
        total_costs.append(float(bridge["totalCost"]))
        max_costs.append(float(bridge["maxCost"]))
        max_hops.append(int(bridge["maxHops"]))
        attrs_jsons.append(encode_attrs_json(node.get("attrs")))

    return {
        "rank": cast(list[object], ranks),
        "node_id": cast(list[object], node_ids),
        "label": cast(list[object], labels),
        "key": cast(list[object], keys),
        "name": cast(list[object], names),
        "degree": cast(list[object], degrees),
        "seeds_reached": cast(list[object], seeds_reached),
        "total_cost": cast(list[object], total_costs),
        "max_cost": cast(list[object], max_costs),
        "max_hops": cast(list[object], max_hops),
        "attrs_json": cast(list[object], attrs_jsons),
    }
