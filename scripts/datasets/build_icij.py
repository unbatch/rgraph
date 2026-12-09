#!/usr/bin/env python3
"""Build an rgraph RGRAPH01 snapshot and Cloudflare R2 / S3 release bundle
from the ICIJ Offshore Leaks Database (zero third-party Python dependencies).

Usage:
    python scripts/datasets/build_icij.py --out-dir /tmp/icij-r2
    python scripts/datasets/build_icij.py --input-zip full-oldb.LATEST.zip --rgraph ./target/release/rgraph --out-dir /tmp/icij-r2
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import gzip
import hashlib
import io
import json
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
import zipfile
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Final, TypedDict, cast

ICIJ_DOWNLOAD_URL: Final[str] = "https://offshoreleaks-data.icij.org/offshoreleaks/csv/full-oldb.LATEST.zip"
USER_AGENT: Final[str] = "rgraph-dataset-etl/0.1 (+https://github.com/unbatch/rgraph)"

# Curated flagship corporate entities placed at dense node IDs #0..#5 so default
# demo queries (#0 -> #5) immediately showcase real corporate-to-corporate paths
# without exposing personal names in default queries.
FLAGSHIP_ENTITIES: Final[list[tuple[str, str]]] = [
    ("82007599", "Sturgeon Central Asia Balanced Fund Ltd."),     # #0
    ("82006901", "Katanga Mining Limited"),                       # #1
    ("82008986", "American Overseas Group Limited"),              # #2
    ("82005238", "Solon Capital Ltd."),                           # #3
    ("82000586", "United Overseas Transport and Trading Corporation Limited"),  # #4
    ("82005612", "Meridian Capital Limited"),                     # #5
]

# Edge-type ordering and base weights matching scripts/datasets/icij_schema.toml.
EDGE_TYPE_WEIGHTS: Final[dict[str, float]] = {
    "SAME_ID_AS": 0.5,
    "SAME_AS": 0.8,
    "SAME_COMPANY_AS": 1.0,
    "UBO_OF": 1.0,
    "SHAREHOLDER_OF": 1.3,
    "UNDERLYING": 1.5,
    "DIRECTOR_OF": 1.6,
    "OFFICER_OF": 2.0,
    "CONNECTED_TO": 2.2,
    "SAME_NAME_AS": 2.5,
    "HAS_INTERMEDIARY": 3.0,
    "SIMILAR": 3.0,
    "REGISTERED_ADDRESS": 3.5,
}

# Exact mapping for non-officer_of ICIJ rel_type values (all 14 raw types covered).
DIRECT_REL_MAP: Final[dict[str, tuple[str, bool]]] = {
    # raw rel_type -> (schema_edge_type, flip_orientation)
    "intermediary_of": ("HAS_INTERMEDIARY", True),  # Flip Intermediary->Entity to Entity->Intermediary
    "registered_address": ("REGISTERED_ADDRESS", False),
    "underlying": ("UNDERLYING", False),
    "same_id_as": ("SAME_ID_AS", False),
    "same_as": ("SAME_AS", False),
    "same_address_as": ("SAME_AS", False),
    "same_intermediary_as": ("SAME_AS", False),
    "same_company_as": ("SAME_COMPANY_AS", False),
    "same_name_as": ("SAME_NAME_AS", False),
    "connected_to": ("CONNECTED_TO", False),
    "similar": ("SIMILAR", False),
    "similar_company_as": ("SIMILAR", False),
    "probably_same_officer_as": ("SIMILAR", False),
}

NOTICE_TEXT: Final[str] = """\
ICIJ Offshore Leaks Database — Attribution, License & Disclaimer
================================================================

Source Dataset:
  International Consortium of Investigative Journalists (ICIJ)
  Offshore Leaks Database
  https://offshoreleaks.icij.org/

License:
  - Database: Open Database License (ODbL) v1.0
    https://opendatacommons.org/licenses/odbl/1-0/
  - Contents: Creative Commons Attribution-ShareAlike 3.0 Unported (CC BY-SA 3.0)
    https://creativecommons.org/licenses/by-sa/3.0/

ShareAlike Notice:
  This rgraph RGRAPH01 snapshot is a derived database built directly from the
  public ICIJ Offshore Leaks CSV release using scripts/datasets/build_icij.py.
  Any redistribution of this snapshot or derivatives thereof MUST preserve this
  NOTICE file, credit ICIJ, and be distributed under ODbL v1.0 / CC BY-SA 3.0.

ICIJ Disclaimer:
  There are legitimate uses for offshore companies and trusts. The inclusion of
  a person or entity in the ICIJ Offshore Leaks Database is NOT intended to
  suggest or imply that they have engaged in illegal or improper conduct.
  Please verify all information against primary public records before drawing
  conclusions.
"""


def clean_field(value: str | None) -> str:
    if not value:
        return ""
    return " ".join(value.replace("\r", " ").replace("\n", " ").replace("\x00", "").split())


def classify_officer_link(link: str) -> str:
    low = link.lower()
    if (
        "beneficial" in low
        or "ubo" in low
        or "beneficiary" in low
        or "settlor" in low
        or "protector" in low
        or "ultimate owner" in low
        or low in ("owner", "owner of")
    ):
        return "UBO_OF"
    if (
        "shareholder" in low
        or "stockholder" in low
        or "partner" in low
        or "member" in low
        or "subscriber" in low
        or "unitholder" in low
        or "owner" in low
    ):
        return "SHAREHOLDER_OF"
    if (
        "director" in low
        or "chairman" in low
        or "president" in low
        or "board" in low
        or "governor" in low
        or "trustee" in low
        or "manager" in low
    ):
        return "DIRECTOR_OF"
    return "OFFICER_OF"


def map_relationship(rel_type: str, link: str) -> tuple[str, bool, bool]:
    """Return (schema_edge_type, flip_orientation, was_unknown)."""
    rt = rel_type.strip().lower()
    if rt == "officer_of":
        return classify_officer_link(link), False, False
    mapped = DIRECT_REL_MAP.get(rt)
    if mapped is not None:
        return mapped[0], mapped[1], False
    return "CONNECTED_TO", False, True


def download_file(url: str, dest: Path) -> None:
    print(f"[download] GET {url} -> {dest}", flush=True)
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT}, method="GET")
    tmp = dest.with_suffix(dest.suffix + ".part")
    total = 0
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=180) as resp, tmp.open("wb") as out:
            while True:
                chunk = resp.read(1 << 20)
                if not chunk:
                    break
                out.write(chunk)
                total += len(chunk)
        tmp.replace(dest)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise
    dt_s = max(time.monotonic() - t0, 1e-6)
    print(f"[download] {total / (1 << 20):.2f} MiB in {dt_s:.1f}s", flush=True)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(1 << 20)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def write_sha256(path: Path, digest: str) -> Path:
    sha_path = Path(str(path) + ".sha256")
    sha_path.write_text(f"{digest}  {path.name}\n", encoding="utf-8")
    return sha_path


def gzip_file(src: Path, dst: Path) -> None:
    t0 = time.monotonic()
    tmp = dst.with_suffix(dst.suffix + ".part")
    try:
        with src.open("rb") as fin, gzip.open(tmp, "wb", compresslevel=6) as fout:
            shutil.copyfileobj(fin, fout, length=1 << 20)
        tmp.replace(dst)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise
    ratio = (dst.stat().st_size / max(src.stat().st_size, 1)) * 100.0
    print(
        f"[gzip] {src.name} ({src.stat().st_size / (1 << 20):.2f} MiB) -> "
        f"{dst.name} ({dst.stat().st_size / (1 << 20):.2f} MiB, {ratio:.1f}%) in {time.monotonic() - t0:.1f}s",
        flush=True,
    )


def find_zip_member(zf: zipfile.ZipFile, filename: str) -> str | None:
    low = filename.lower()
    for name in zf.namelist():
        if Path(name).name.lower() == low:
            return name
    return None


def extract_generated_on(zf: zipfile.ZipFile) -> str | None:
    for name in zf.namelist():
        m = re.search(r"GENERATED_ON_(\d{8})", Path(name).name)
        if m:
            raw = m.group(1)
            return f"{raw[:4]}-{raw[4:6]}-{raw[6:8]}"
    return None


class FlagshipNodeEntry(TypedDict):
    denseId: str
    ref: str
    name: str


class CuratedQueryEntry(TypedDict):
    id: str
    title: str
    endpoint: str
    cli: str
    payload: dict[str, object]


class CuratedQueriesDict(TypedDict):
    dataset: str
    policy: str
    flagshipNodes: list[FlagshipNodeEntry]
    queries: list[CuratedQueryEntry]


@dataclass
class _CollapsedEdge:
    edge_type: str
    roles: str | set[str]
    start_date: str
    end_date: str
    source_id: str


class IcijExtractStats(TypedDict):
    nodes: int
    label_counts: dict[str, int]
    dual_role_deduped: int
    duplicate_node_rows: int
    raw_edges: int
    unique_edges: int
    parallel_collapsed: int
    dangling_edges: int
    self_loops: int
    edge_type_counts: dict[str, int]
    found_flagships: dict[str, tuple[int, str]]


class FileManifestEntry(TypedDict):
    sizeBytes: int
    sha256: str


class _InspectSummary(TypedDict, total=False):
    nodeCount: int
    edgeCount: int


def build_curated_queries(found_flagships: dict[str, tuple[int, str]]) -> CuratedQueriesDict:
    """Emit 100% corporate-to-corporate curated queries for docs, demos, and smoke tests."""
    e0 = "Entity:82007599"
    e1 = "Entity:82006901"
    e2 = "Entity:82008986"
    e3 = "Entity:82005238"
    e4 = "Entity:82000586"
    e5 = "Entity:82005612"

    return {
        "dataset": "icij-offshore-leaks",
        "policy": "Corporate entities only (no natural-person names in curated demo queries).",
        "flagshipNodes": [
            {
                "denseId": f"#{found_flagships[nid][0]}",
                "ref": f"Entity:{nid}",
                "name": found_flagships[nid][1],
            }
            for nid, _ in FLAGSHIP_ENTITIES
            if nid in found_flagships
        ],
        "queries": [
            {
                "id": "corporate-pair-flagship",
                "title": "Sturgeon Central Asia Balanced Fund Ltd. -> Meridian Capital Limited (default profile)",
                "endpoint": "POST /paths/pair",
                "cli": f'rgraph path <snap> "{e0}" "{e5}" --profile default --max-hops 6 --cost-cap 18.0 --attrs',
                "payload": {
                    "source": e0,
                    "target": e5,
                    "profile": "default",
                    "maxHops": 6,
                    "costCap": 18.0,
                    "includeAttrs": True,
                },
            },
            {
                "id": "corporate-yens-flagship",
                "title": "Top-3 simple ownership/officer paths between Sturgeon Fund and Meridian Capital",
                "endpoint": "POST /paths/yens",
                "cli": f'rgraph yens <snap> "{e0}" "{e5}" -k 3 --profile ownership --max-hops 6',
                "payload": {
                    "source": e0,
                    "target": e5,
                    "k": 3,
                    "profile": "ownership",
                    "maxHops": 6,
                    "costCap": 16.0,
                    "includeAttrs": True,
                },
            },
            {
                "id": "corporate-meet-triad",
                "title": "Common governance/officer bridges linking three Bermuda corporate entities",
                "endpoint": "POST /paths/meet",
                "cli": f'rgraph meet <snap> --seeds "{e0},{e1},{e5}" --min-seeds 2 --profile ownership --max-hops 4 --limit 15',
                "payload": {
                    "seeds": [e0, e1, e5],
                    "minSeeds": 2,
                    "profile": "ownership",
                    "maxHops": 4,
                    "costCap": 14.0,
                    "limit": 15,
                    "includeAttrs": True,
                },
            },
            {
                "id": "corporate-cycles",
                "title": "Bounded simple governance cycles around Sturgeon Central Asia Balanced Fund Ltd.",
                "endpoint": "POST /paths/cycles",
                "cli": f'rgraph cycles <snap> "{e0}" --profile ownership --min-hops 2 --max-hops 4 --limit 10',
                "payload": {
                    "seed": e0,
                    "profile": "ownership",
                    "minHops": 2,
                    "maxHops": 4,
                    "costCap": 14.0,
                    "limit": 10,
                },
            },
            {
                "id": "corporate-ppr",
                "title": "Local Push Personalized PageRank proximity around Sturgeon & Katanga Mining",
                "endpoint": "POST /paths/ppr",
                "cli": f'rgraph ppr <snap> --seeds "{e0},{e1}" --profile ownership --alpha 0.15 --eps 1e-3 --limit 15',
                "payload": {
                    "seeds": [e0, e1],
                    "profile": "ownership",
                    "alpha": 0.15,
                    "eps": 1e-3,
                    "limit": 15,
                },
            },
            {
                "id": "corporate-search",
                "title": "Entity search by corporate name substring",
                "endpoint": "GET /nodes/search?q=Sturgeon&label=Entity&limit=10",
                "cli": 'rgraph find <snap> "Sturgeon" --label Entity --limit 10',
                "payload": {"q": "Sturgeon", "label": "Entity", "limit": 10},
            },
            {
                "id": "corporate-pair-secondary",
                "title": "American Overseas Group Limited -> Solon Capital Ltd.",
                "endpoint": "POST /paths/pair",
                "cli": f'rgraph path <snap> "{e2}" "{e3}" --profile ownership --max-hops 6',
                "payload": {
                    "source": e2,
                    "target": e3,
                    "profile": "ownership",
                    "maxHops": 6,
                    "costCap": 16.0,
                },
            },
            {
                "id": "corporate-pair-transport",
                "title": "United Overseas Transport and Trading Corporation Limited -> Meridian Capital Limited",
                "endpoint": "POST /paths/pair",
                "cli": f'rgraph path <snap> "{e4}" "{e5}" --profile ownership --max-hops 4',
                "payload": {
                    "source": e4,
                    "target": e5,
                    "profile": "ownership",
                    "maxHops": 4,
                    "costCap": 12.0,
                },
            },
        ],
    }


def extract_csvs(zf: zipfile.ZipFile, nodes_csv: Path, edges_csv: Path) -> IcijExtractStats:
    csv.field_size_limit(min(sys.maxsize, 10 * 1024 * 1024))
    t0 = time.monotonic()
    entities_member = find_zip_member(zf, "nodes-entities.csv")
    intermediaries_member = find_zip_member(zf, "nodes-intermediaries.csv")
    officers_member = find_zip_member(zf, "nodes-officers.csv")
    addresses_member = find_zip_member(zf, "nodes-addresses.csv")
    others_member = find_zip_member(zf, "nodes-others.csv")
    rels_member = find_zip_member(zf, "relationships.csv")

    missing = [
        name
        for name, m in [
            ("nodes-entities.csv", entities_member),
            ("nodes-intermediaries.csv", intermediaries_member),
            ("nodes-officers.csv", officers_member),
            ("nodes-addresses.csv", addresses_member),
            ("nodes-others.csv", others_member),
            ("relationships.csv", rels_member),
        ]
        if m is None
    ]
    if missing:
        raise RuntimeError(f"ICIJ archive missing required files: {', '.join(missing)}")
    assert entities_member is not None
    assert intermediaries_member is not None
    assert officers_member is not None
    assert addresses_member is not None
    assert others_member is not None
    assert rels_member is not None

    # 1. Collect flagship Entity rows so they occupy dense IDs #0..#5.
    flagship_set = {nid for nid, _ in FLAGSHIP_ENTITIES}
    flagship_rows: dict[str, dict[str, str]] = {}
    with zf.open(entities_member) as raw:
        reader = csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
        for row in reader:
            nid = (row.get("node_id") or "").strip()
            if nid in flagship_set:
                flagship_rows[nid] = row
                if len(flagship_rows) == len(flagship_set):
                    break

    node_label: dict[str, str] = {}
    label_counts: Counter[str] = Counter()
    dual_role_deduped = 0
    duplicate_node_rows = 0
    found_flagships: dict[str, tuple[int, str]] = {}
    dense_idx = 0

    node_header = [
        "key",
        "label",
        "name",
        "jurisdiction",
        "countries",
        "country_codes",
        "status",
        "incorporation_date",
        "service_provider",
        "source_id",
    ]

    with nodes_csv.open("w", encoding="utf-8", newline="") as nf:
        writer = csv.writer(nf)
        writer.writerow(node_header)

        def emit_node(
            nid: str,
            label: str,
            name: str,
            jurisdiction: str = "",
            countries: str = "",
            country_codes: str = "",
            status: str = "",
            incorporation_date: str = "",
            service_provider: str = "",
            source_id: str = "",
        ) -> bool:
            nonlocal dense_idx
            if not nid or nid in node_label:
                return False
            node_label[nid] = label
            label_counts[label] += 1
            writer.writerow(
                [
                    nid,
                    label,
                    clean_field(name),
                    clean_field(jurisdiction),
                    clean_field(countries),
                    clean_field(country_codes),
                    clean_field(status),
                    clean_field(incorporation_date),
                    clean_field(service_provider),
                    clean_field(source_id),
                ]
            )
            dense_idx += 1
            return True

        # Emit flagship corporate entities first in exact order (#0..#5).
        for nid, expected_name in FLAGSHIP_ENTITIES:
            flagship_row = flagship_rows.get(nid)
            if flagship_row is None:
                print(f"[warn] flagship entity {nid} ({expected_name}) not found in archive", file=sys.stderr)
                continue
            assigned = dense_idx
            actual_name = clean_field(flagship_row.get("name")) or expected_name
            if emit_node(
                nid=nid,
                label="Entity",
                name=actual_name,
                jurisdiction=flagship_row.get("jurisdiction_description") or flagship_row.get("jurisdiction") or "",
                countries=flagship_row.get("countries") or "",
                country_codes=flagship_row.get("country_codes") or "",
                status=flagship_row.get("status") or "",
                incorporation_date=flagship_row.get("incorporation_date") or "",
                service_provider=flagship_row.get("service_provider") or "",
                source_id=flagship_row.get("sourceID") or "",
            ):
                found_flagships[nid] = (assigned, actual_name)

        # Emit Intermediaries BEFORE Officers so dual-role Intermediary/Officer
        # node_id collisions retain Intermediary (penalized = true).
        with zf.open(intermediaries_member) as raw:
            reader = csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
            for row in reader:
                nid = (row.get("node_id") or "").strip()
                if not emit_node(
                    nid=nid,
                    label="Intermediary",
                    name=row.get("name") or "",
                    countries=row.get("countries") or "",
                    country_codes=row.get("country_codes") or "",
                    status=row.get("status") or "",
                    source_id=row.get("sourceID") or "",
                ):
                    duplicate_node_rows += 1

        # Remaining Entities.
        with zf.open(entities_member) as raw:
            reader = csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
            for row in reader:
                nid = (row.get("node_id") or "").strip()
                if nid in found_flagships:
                    continue
                if not emit_node(
                    nid=nid,
                    label="Entity",
                    name=row.get("name") or row.get("original_name") or "",
                    jurisdiction=row.get("jurisdiction_description") or row.get("jurisdiction") or "",
                    countries=row.get("countries") or "",
                    country_codes=row.get("country_codes") or "",
                    status=row.get("status") or "",
                    incorporation_date=row.get("incorporation_date") or "",
                    service_provider=row.get("service_provider") or "",
                    source_id=row.get("sourceID") or "",
                ):
                    duplicate_node_rows += 1

        # Officers (skipping dual-role IDs already emitted as Intermediary).
        with zf.open(officers_member) as raw:
            reader = csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
            for row in reader:
                nid = (row.get("node_id") or "").strip()
                if nid in node_label:
                    if node_label[nid] == "Intermediary":
                        dual_role_deduped += 1
                    else:
                        duplicate_node_rows += 1
                    continue
                emit_node(
                    nid=nid,
                    label="Officer",
                    name=row.get("name") or "",
                    countries=row.get("countries") or "",
                    country_codes=row.get("country_codes") or "",
                    source_id=row.get("sourceID") or "",
                )

        # Addresses (fall back to address text when name is empty).
        with zf.open(addresses_member) as raw:
            reader = csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
            for row in reader:
                nid = (row.get("node_id") or "").strip()
                addr_name = row.get("address") or row.get("name") or ""
                if not emit_node(
                    nid=nid,
                    label="Address",
                    name=addr_name,
                    countries=row.get("countries") or "",
                    country_codes=row.get("country_codes") or "",
                    source_id=row.get("sourceID") or "",
                ):
                    duplicate_node_rows += 1

        # Others.
        with zf.open(others_member) as raw:
            reader = csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
            for row in reader:
                nid = (row.get("node_id") or "").strip()
                if not emit_node(
                    nid=nid,
                    label="Other",
                    name=row.get("name") or "",
                    jurisdiction=row.get("jurisdiction_description") or row.get("jurisdiction") or "",
                    countries=row.get("countries") or "",
                    country_codes=row.get("country_codes") or "",
                    incorporation_date=row.get("incorporation_date") or "",
                    source_id=row.get("sourceID") or "",
                ):
                    duplicate_node_rows += 1

    print(
        f"[nodes] wrote {dense_idx:,} unique nodes in {time.monotonic() - t0:.1f}s "
        f"(dual-role Intermediary/Officer deduped: {dual_role_deduped:,}, labels: {dict(label_counts)})",
        flush=True,
    )

    # 2. Stream relationships.csv, flip intermediary_of -> HAS_INTERMEDIARY,
    #    and collapse parallel oriented (u, v) edges to lowest-weight edge type
    #    with `; `-joined unique raw `link` values in `roles`.
    t1 = time.monotonic()
    raw_edges = 0
    dangling_edges = 0
    self_loops = 0
    parallel_collapsed = 0
    unknown_rel_types: Counter[str] = Counter()

    collapsed: dict[tuple[str, str], _CollapsedEdge] = {}

    with zf.open(rels_member) as raw:
        reader = csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
        for row in reader:
            raw_edges += 1
            u = (row.get("node_id_start") or "").strip()
            v = (row.get("node_id_end") or "").strip()
            if not u or not v or u not in node_label or v not in node_label:
                dangling_edges += 1
                continue
            rt = (row.get("rel_type") or "").strip()
            link = clean_field(row.get("link"))
            et, flip, was_unknown = map_relationship(rt, link)
            if was_unknown:
                unknown_rel_types[rt] += 1
            if flip:
                u, v = v, u
            if u == v:
                self_loops += 1
                continue

            start_date = clean_field(row.get("start_date"))
            end_date = clean_field(row.get("end_date"))
            source_id = clean_field(row.get("sourceID"))

            key = (u, v)
            existing = collapsed.get(key)
            if existing is None:
                collapsed[key] = _CollapsedEdge(et, link, start_date, end_date, source_id)
            else:
                parallel_collapsed += 1
                if EDGE_TYPE_WEIGHTS[et] < EDGE_TYPE_WEIGHTS[existing.edge_type]:
                    existing.edge_type = et
                if link:
                    prev_roles = existing.roles
                    if not prev_roles:
                        existing.roles = link
                    elif isinstance(prev_roles, str):
                        if link != prev_roles:
                            existing.roles = {prev_roles, link}
                    else:
                        prev_roles.add(link)
                if start_date and (not existing.start_date or start_date < existing.start_date):
                    existing.start_date = start_date
                if end_date and (not existing.end_date or end_date > existing.end_date):
                    existing.end_date = end_date
                if source_id and not existing.source_id:
                    existing.source_id = source_id

    if unknown_rel_types:
        print(f"[warn] unmapped raw rel_type values mapped to CONNECTED_TO: {dict(unknown_rel_types)}", file=sys.stderr)

    edge_type_counts: Counter[str] = Counter()
    with edges_csv.open("w", encoding="utf-8", newline="") as ef:
        writer = csv.writer(ef)
        writer.writerow(["src", "dst", "type", "roles", "start_date", "end_date", "source_id"])
        for (u, v), rec in collapsed.items():
            if isinstance(rec.roles, set):
                roles_str = "; ".join(sorted(rec.roles))
            else:
                roles_str = rec.roles
            edge_type_counts[rec.edge_type] += 1
            writer.writerow(
                [
                    f"{node_label[u]}:{u}",
                    f"{node_label[v]}:{v}",
                    rec.edge_type,
                    roles_str,
                    rec.start_date,
                    rec.end_date,
                    rec.source_id,
                ]
            )

    unique_edges = len(collapsed)
    del collapsed
    print(
        f"[edges] processed {raw_edges:,} raw -> {unique_edges:,} unique edges in {time.monotonic() - t1:.1f}s "
        f"(collapsed: {parallel_collapsed:,}, dangling: {dangling_edges:,}, self-loops: {self_loops:,})",
        flush=True,
    )

    return {
        "nodes": dense_idx,
        "label_counts": dict(label_counts),
        "dual_role_deduped": dual_role_deduped,
        "duplicate_node_rows": duplicate_node_rows,
        "raw_edges": raw_edges,
        "unique_edges": unique_edges,
        "parallel_collapsed": parallel_collapsed,
        "dangling_edges": dangling_edges,
        "self_loops": self_loops,
        "edge_type_counts": dict(edge_type_counts),
        "found_flagships": found_flagships,
    }


def run_cmd(cmd: list[str], capture: bool = False) -> str:
    print(f"[exec] {' '.join(cmd)}", flush=True)
    proc = subprocess.run(cmd, check=True, text=True, capture_output=capture)
    return proc.stdout if capture else ""


def main() -> int:
    parser = argparse.ArgumentParser(description="Build an rgraph RGRAPH01 bundle from the ICIJ Offshore Leaks archive.")
    parser.add_argument("--input-zip", type=Path, default=None, help="Path to local full-oldb.LATEST.zip (downloads if omitted)")
    parser.add_argument(
        "--schema",
        type=Path,
        default=Path(__file__).resolve().with_name("icij_schema.toml"),
        help="Path to icij_schema.toml",
    )
    parser.add_argument("--rgraph", type=str, default="rgraph", help="Path to the rgraph CLI binary")
    parser.add_argument("--out-dir", type=Path, required=True, help="Output directory for snapshot and R2 bundle artifacts")
    parser.add_argument("--dataset", type=str, default="icij-offshore-leaks", help="Dataset name embedded in RGRAPH01 header")
    parser.add_argument("--keep-csv", action="store_true", help="Keep intermediate nodes.csv and edges.csv in out-dir")
    parser.add_argument("--no-gzip", action="store_true", help="Skip generating .rgraph.gz archive")
    args = parser.parse_args()

    out_dir: Path = args.out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    schema_path: Path = args.schema.resolve()
    if not schema_path.is_file():
        print(f"error: schema file not found: {schema_path}", file=sys.stderr)
        return 2

    work_dir = out_dir if args.keep_csv else Path(tempfile.mkdtemp(prefix="rgraph-icij-"))
    try:
        if args.input_zip is not None:
            zip_path = args.input_zip.resolve()
            if not zip_path.is_file():
                print(f"error: input zip not found: {zip_path}", file=sys.stderr)
                return 2
        else:
            zip_path = work_dir / "full-oldb.LATEST.zip"
            download_file(ICIJ_DOWNLOAD_URL, zip_path)

        nodes_csv = work_dir / "icij_nodes.csv"
        edges_csv = work_dir / "icij_edges.csv"

        with zipfile.ZipFile(zip_path, "r") as zf:
            generated_on = extract_generated_on(zf)
            stats = extract_csvs(zf, nodes_csv, edges_csv)

        snap_path = out_dir / f"{args.dataset}.rgraph"
        t_imp = time.monotonic()
        run_cmd(
            [
                args.rgraph,
                "import",
                "--nodes",
                str(nodes_csv),
                "--edges",
                str(edges_csv),
                "--schema",
                str(schema_path),
                "--string-cols",
                "key,incorporation_date,start_date,end_date",
                "--skip-dangling",
                "--dataset",
                args.dataset,
                "--out",
                str(snap_path),
            ]
        )
        print(f"[import] completed in {time.monotonic() - t_imp:.1f}s", flush=True)

        inspect_json_raw = run_cmd([args.rgraph, "inspect", str(snap_path), "--verify", "--json"], capture=True)
        inspect_info = cast(_InspectSummary, json.loads(inspect_json_raw))
        print(
            f"[verify] RGRAPH01 verified: {inspect_info.get('nodeCount', 0):,} nodes, "
            f"{inspect_info.get('edgeCount', 0):,} edges",
            flush=True,
        )

        # Write NOTICE.txt and curated-queries.json.
        notice_path = out_dir / "NOTICE.txt"
        notice_path.write_text(NOTICE_TEXT, encoding="utf-8")

        curated_path = out_dir / "curated-queries.json"
        curated_obj = build_curated_queries(stats["found_flagships"])
        curated_path.write_text(json.dumps(curated_obj, indent=2) + "\n", encoding="utf-8")

        # Checksums and optional gzip.
        snap_sha = sha256_file(snap_path)
        write_sha256(snap_path, snap_sha)
        files_manifest: dict[str, FileManifestEntry] = {
            snap_path.name: {
                "sizeBytes": snap_path.stat().st_size,
                "sha256": snap_sha,
            },
            notice_path.name: {
                "sizeBytes": notice_path.stat().st_size,
                "sha256": sha256_file(notice_path),
            },
            curated_path.name: {
                "sizeBytes": curated_path.stat().st_size,
                "sha256": sha256_file(curated_path),
            },
        }

        if not args.no_gzip:
            gz_path = out_dir / f"{args.dataset}.rgraph.gz"
            gzip_file(snap_path, gz_path)
            gz_sha = sha256_file(gz_path)
            write_sha256(gz_path, gz_sha)
            files_manifest[gz_path.name] = {
                "sizeBytes": gz_path.stat().st_size,
                "sha256": gz_sha,
            }

        manifest = {
            "schemaVersion": 1,
            "dataset": args.dataset,
            "upstream": {
                "name": "ICIJ Offshore Leaks Database",
                "url": ICIJ_DOWNLOAD_URL,
                "generatedOn": generated_on,
                "license": "ODbL-1.0 / CC-BY-SA-3.0",
            },
            "builtAt": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "graph": {
                "nodeCount": inspect_info.get("nodeCount", stats["nodes"]),
                "edgeCount": inspect_info.get("edgeCount", stats["unique_edges"]),
                "labels": stats["label_counts"],
                "edgeTypes": stats["edge_type_counts"],
                "etlStats": {
                    "dualRoleIntermediaryOfficerDeduped": stats["dual_role_deduped"],
                    "rawRelationships": stats["raw_edges"],
                    "parallelEdgesCollapsed": stats["parallel_collapsed"],
                    "danglingEdgesSkipped": stats["dangling_edges"],
                    "selfLoopsSkipped": stats["self_loops"],
                },
            },
            "flagshipNodes": curated_obj["flagshipNodes"],
            "files": files_manifest,
        }
        manifest_path = out_dir / "manifest.json"
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

        print(f"[done] R2 bundle ready in {out_dir}", flush=True)
        for fname, info in files_manifest.items():
            print(f"  - {fname}: {info['sizeBytes'] / (1 << 20):.2f} MiB  sha256={info['sha256']}")
        return 0
    finally:
        if not args.keep_csv and work_dir.exists():
            shutil.rmtree(work_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
