#!/usr/bin/env python3
"""Build an rgraph RGRAPH01 snapshot and Cloudflare R2 / S3 release bundle
from the EU TED (Tenders Electronic Daily) 2023 Contract Award Notices archive
(zero third-party Python dependencies).

Usage:
    python scripts/datasets/build_eu_ted.py --out-dir /tmp/eu-ted-r2
    python scripts/datasets/build_eu_ted.py --input-zip ted-2023.zip --rgraph ./target/release/rgraph --out-dir /tmp/eu-ted-r2
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import gzip
import hashlib
import io
import json
import math
import re
import shutil
import subprocess
import sys
import tempfile
import time
import unicodedata
import urllib.request
import zipfile
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Final, TypedDict, cast

EU_TED_DOWNLOAD_URL: Final[str] = "https://data.europa.eu/api/hub/store/data/ted-contract-award-notices-2023.zip"
USER_AGENT: Final[str] = "rgraph-dataset-etl/0.1 (+https://github.com/unbatch/rgraph)"

NOTICE_TEXT: Final[str] = """\
EU TED (Tenders Electronic Daily) 2023 Contract Award Notices — Reuse Notice
============================================================================

Source Dataset:
  Publications Office of the European Union — Tenders Electronic Daily (TED)
  Contract Award Notices 2023 Open Data CSV
  https://data.europa.eu/api/hub/store/data/ted-contract-award-notices-2023.zip

License & Reuse Policy:
  European Commission Reuse Notice (Commission Decision 2011/833/EU of 12
  December 2011 on the reuse of Commission documents):
  https://eur-lex.europa.eu/eli/dec/2011/833/oj

  Reuse is authorised provided the source is acknowledged, the original meaning
  or message of the documents is not distorted, and the Publications Office /
  European Union is not held liable for any consequence stemming from reuse.
"""


def clean_field(value: str | None) -> str:
    if not value:
        return ""
    return " ".join(value.replace("\r", " ").replace("\n", " ").replace("\x00", "").split())


def normalize_id_token(raw: str) -> str:
    return re.sub(r"[^A-Z0-9]+", "", raw.upper())


def make_org_key(prefix: str, country: str, national_id: str, name: str) -> str:
    cc = normalize_id_token(country)[:2] or "XX"
    nid = normalize_id_token(national_id)
    if len(nid) >= 4:
        return f"{prefix}_{cc}_{nid[:48]}"
    norm_name = re.sub(r"\s+", " ", name.strip().upper())
    digest = hashlib.sha1(f"{cc}|{norm_name}".encode()).hexdigest()[:16]
    return f"{prefix}_{cc}_H{digest}"


# ---------------------------------------------------------------------------
# Optional rmatch probabilistic Entity Resolution (--rmatch)
# ---------------------------------------------------------------------------

EU_TED_ER_MODEL_TOML = """\
name = "eu_ted_org_er"
link_mode = "dedupe"
id_column = "key"
display_column = "name"
prior_lambda = 0.0002
match_threshold = 0.92
review_threshold = 0.75
anti_chaining = true
anti_chaining_cut_threshold = 0.80
anti_chaining_missing_edge_penalty = 0.20

[[blocking]]
kind = "equi"
name = "cc_name_core_exact"
max_block_size = 200
fields = [
  { column = "country", normalizer = "lower_trim" },
  { column = "name_core", normalizer = "lower_trim" },
]

[[blocking]]
kind = "equi"
name = "cc_town_core8"
max_block_size = 200
fields = [
  { column = "country", normalizer = "lower_trim" },
  { column = "town_core", normalizer = "lower_trim" },
  { column = "name_core", normalizer = "lower_trim", prefix_len = 8 },
]

[[comparisons]]
name = "country"
column = "country"
normalizer = "lower_trim"
comparator = "exact"
cannot_link_on_mismatch = true
[[comparisons.levels]]
label = "same_country"
threshold = 1.0
m = 0.995
u = 0.12
[[comparisons.levels]]
label = "diff_country"
m = 0.005
u = 0.88

[[comparisons]]
name = "national_id"
column = "national_id"
normalizer = "id_alnum"
comparator = "exact"
cannot_link_on_mismatch = true
[[comparisons.levels]]
label = "exact_id"
threshold = 1.0
m = 0.95
u = 0.00001
[[comparisons.levels]]
label = "diff_id"
m = 0.05
u = 0.99999

[[comparisons]]
name = "name_digits"
column = "name_digits"
normalizer = "lower_trim"
comparator = "exact"
cannot_link_on_mismatch = true
[[comparisons.levels]]
label = "same_digits"
threshold = 1.0
m = 0.96
u = 0.85
[[comparisons.levels]]
label = "diff_digits"
m = 0.04
u = 0.15

[[comparisons]]
name = "name_prefix"
column = "name_prefix"
normalizer = "lower_trim"
comparator = "damerau_levenshtein"
[[comparisons.levels]]
label = "same_prefix"
threshold = 0.90
m = 0.94
u = 0.04
[[comparisons.levels]]
label = "diff_prefix"
m = 0.06
u = 0.96
cannot_link = true

[[comparisons]]
name = "name_core"
column = "name_core"
normalizer = "lower_trim"
comparator = "damerau_levenshtein"
[[comparisons.levels]]
label = "exact_core"
threshold = 0.995
m = 0.76
u = 0.00003
tf_adjustment = true
tf_weight = 0.65
[[comparisons.levels]]
label = "typo_core"
threshold = 0.92
m = 0.20
u = 0.00025
[[comparisons.levels]]
label = "diff_core"
m = 0.04
u = 0.99972
cannot_link = true

[[comparisons]]
name = "town_core"
column = "town_core"
normalizer = "lower_trim"
comparator = "jaro_winkler"
[[comparisons.levels]]
label = "same_town"
threshold = 0.84
m = 0.88
u = 0.015
tf_adjustment = true
tf_weight = 0.45
[[comparisons.levels]]
label = "diff_town"
m = 0.12
u = 0.985
cannot_link = true
"""

DUMMY_NIDS = {
    "NONE", "NULL", "BRAK", "NICHT", "UNKNOWN", "NONAPPLICABLE",
    "NOTAPPLICABLE", "NA", "ND", "NIE", "KEINE", "AUCUN",
}

SPECIAL_FOLD = str.maketrans({
    "ł": "l", "Ł": "l",
    "đ": "d", "Đ": "d",
    "ø": "o", "Ø": "o",
    "ß": "ss",
    "æ": "ae", "Æ": "ae",
    "œ": "oe", "Œ": "oe",
    "þ": "th", "Þ": "th",
    "\u03c2": "\u03c3",
})

EU_LEGAL_PHRASE_RE = re.compile(
    "|".join(
        [
            r"\bspolka z ograniczona odpowiedzialnoscia spolka komandytowa\b",
            r"\bspolka z ograniczona odpowiedzialnoscia sp k\b",
            r"\bspolka z ograniczona odpowiedzialnoscia\b",
            r"\bsp z o o sp k\b",
            r"\bsp z o o\b",
            r"\bsp z oo\b",
            r"\bspolka akcyjna\b",
            r"\bspolka jawna\b",
            r"\bspolka komandytowa\b",
            r"\bspolka cywilna\b",
            r"\bspolka partnerska\b",
            r"\bsp j\b",
            r"\bsp k\b",
            r"\bsp c\b",
            r"\bsp p\b",
            r"\bsocieta per azioni\b",
            r"\bsocieta a responsabilita limitata\b",
            r"\bsociete par actions simplifiee\b",
            r"\bsociete a responsabilite limitee\b",
            r"\bsociete anonyme\b",
            r"\bsociedad anonima\b",
            r"\bsociedad limitada\b",
            r"\bgmbh co kg\b",
            r"\bgmbh co ohg\b",
            r"\bspol s r o\b",
            r"\bs r o\b",
            r"\bs p a\b",
            r"\bs r l s\b",
            r"\bs r l\b",
            r"\bs a s u\b",
            r"\bs a s\b",
            r"\bs a r l\b",
            r"\bs a u\b",
            r"\bs a\b",
            r"\bs l u\b",
            r"\bs l\b",
            r"\ba s\b",
            r"\bd o o\b",
            r"\bd d\b",
            r"\be v\b",
            r"\bs n c\b",
            r"\bs c\b",
            r"\bb v\b",
            r"\bn v\b",
        ]
    )
)

EU_LEGAL_SINGLE_TOKENS = {
    "gmbh", "mbh", "ag", "kg", "ohg", "gbr", "ug", "ev", "eg",
    "sa", "sau", "sas", "sasu", "sarl", "eurl", "snc", "selarl",
    "spa", "srl", "srls", "sapa", "sl", "slu", "sll", "slp",
    "sro", "as", "doo", "kft", "zrt", "nyrt", "bt",
    "oy", "oyj", "ab", "aps", "uab", "sia", "ou", "eood", "ood",
    "bv", "nv", "cv", "vof", "ltd", "limited", "llc", "llp", "plc", "inc", "corp",
    "spzoo", "spj", "spk",
    "еоод", "оод", "ад", "еад", "дззд", "ет",
    "αε", "επε", "οε", "εε", "ικε", "αεβε", "αβεε",
}

CONSORTIUM_ROLE_RE = re.compile(
    r"(?:\b(?:lider|partner|czlonek|pelnomocnik)\s+konsorcjum\b|\bkonsorcjum\s+(?:lider|partner)\b)$"
)
CEDEX_RE = re.compile(r"\bcedex(?:\s+\w+)*$")
POSTAL_TOKEN_RE = re.compile(r"\b(?:[a-z]{1,2}\s*)?\d{2,6}(?:-\d{2,4})?\b")


def clean_national_id(raw: str) -> str:
    """Scrub placeholder/dummy national IDs so rmatch does not false-veto missing registrations."""
    tok = normalize_id_token(raw)
    if len(tok) < 4 or tok in DUMMY_NIDS or len(set(tok)) == 1 or not any(c.isdigit() for c in tok):
        return ""
    return tok[:48]


def fold_eu_text(text: str) -> str:
    """Fold Latin diacritics & Greek/Cyrillic accents while preserving non-Latin alphabets."""
    s = text.translate(SPECIAL_FOLD)
    s = unicodedata.normalize("NFKD", s)
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    s = s.lower().replace("\u03c2", "\u03c3")
    s = "".join(ch if ch.isalnum() else " " for ch in s)
    return " ".join(s.split())


def normalize_eu_org_name(name: str) -> tuple[str, str, str]:
    """Return (name_core, name_prefix, name_digits) for high-precision EU organization matching."""
    folded = fold_eu_text(name)
    if len(folded) < 3:
        return "", "", ""
    s = CONSORTIUM_ROLE_RE.sub("", folded).strip()
    s = EU_LEGAL_PHRASE_RE.sub(" ", s)
    tokens = [t for t in s.split() if t not in EU_LEGAL_SINGLE_TOKENS]
    core = " ".join(tokens) if tokens else folded
    if len(core) < 4:
        core = folded
    digits = " ".join(re.findall(r"\d+", core))
    prefix = core[:24].strip()
    return core, prefix, digits


def normalize_eu_town(town: str) -> str:
    s = fold_eu_text(town)
    if not s:
        return ""
    s = CEDEX_RE.sub("", s).strip()
    s = POSTAL_TOKEN_RE.sub(" ", s)
    return " ".join(s.split())


def resolve_org_pool_rmatch(
    orgs: dict[str, tuple[str, str, str, str, str]],
    role_name: str,
    work_dir: Path,
    rmatch_bin: str,
    model_path: Path | None,
    budget_mb: int,
) -> tuple[dict[str, str], dict[str, int], dict[str, str], list[list[str]], float, float]:
    """Deduplicate an org map via `rmatch dedupe --external`.

    Returns:
        (remap, variant_counts, display_name_overrides, merged_clusters, rmatch_sec, total_sec)
    """
    if len(orgs) < 2:
        remap = {k: k for k in orgs}
        counts = {k: 1 for k in orgs}
        return remap, counts, {}, [], 0.0, 0.0

    t_all = time.monotonic()
    in_csv = work_dir / f"rmatch_{role_name}_in.csv"
    cl_csv = work_dir / f"rmatch_{role_name}_clusters.csv"
    effective_model = model_path
    if effective_model is None:
        effective_model = work_dir / f"rmatch_{role_name}_model.toml"
        effective_model.write_text(EU_TED_ER_MODEL_TOML, encoding="utf-8")

    with in_csv.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["key", "name", "name_core", "name_prefix", "name_digits", "country", "town_core", "national_id"])
        for k, (name, cc, town, nid, _extra) in orgs.items():
            core, prefix, digits = normalize_eu_org_name(name)
            tcore = normalize_eu_town(town)
            w.writerow([k, name, core, prefix, digits, cc, tcore, clean_national_id(nid)])

    cmd = [
        rmatch_bin,
        "dedupe",
        "--external",
        "--input",
        str(in_csv),
        "--model",
        str(effective_model),
        "--out-clusters",
        str(cl_csv),
        "--memory-budget-mb",
        str(budget_mb),
    ]
    print(f"[rmatch:{role_name}] {' '.join(cmd)}", flush=True)
    t_run = time.monotonic()
    proc = subprocess.run(cmd, text=True, capture_output=True)
    rmatch_sec = time.monotonic() - t_run
    if proc.returncode != 0:
        raise RuntimeError(
            f"rmatch dedupe failed for {role_name} (exit {proc.returncode}):\n"
            f"{proc.stderr.strip() or proc.stdout.strip()}"
        )
    for line in proc.stdout.splitlines():
        if line.startswith("done"):
            print(f"[rmatch:{role_name}] {line}", flush=True)

    clusters: dict[int, list[str]] = defaultdict(list)
    with cl_csv.open("r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            clusters[int(row["cluster_id"])].append(row["record_key"])

    remap: dict[str, str] = {}
    variant_counts: dict[str, int] = {}
    display_overrides: dict[str, str] = {}
    merged_clusters: list[list[str]] = []

    def has_consortium_suffix(raw_name: str) -> bool:
        return bool(CONSORTIUM_ROLE_RE.search(fold_eu_text(raw_name)))

    for keys in clusters.values():
        if len(keys) == 1:
            k = keys[0]
            remap[k] = k
            variant_counts[k] = 1
            continue

        def canon_sort_key(k: str) -> tuple[int, int, int, int, str]:
            name, _cc, town, nid, _ex = orgs[k]
            return (
                0 if clean_national_id(nid) else 1,
                0 if town else 1,
                1 if has_consortium_suffix(name) else 0,
                -len(name),
                k,
            )

        ordered = sorted(keys, key=canon_sort_key)
        canon = ordered[0]
        for k in ordered:
            remap[k] = canon
        variant_counts[canon] = len(ordered)
        # If the ID-bearing canonical record carried a tender-specific consortium suffix,
        # prefer a clean member's name for display.
        if has_consortium_suffix(orgs[canon][0]):
            for alt in ordered[1:]:
                if not has_consortium_suffix(orgs[alt][0]):
                    display_overrides[canon] = orgs[alt][0]
                    break
        merged_clusters.append(ordered)

    # Safety fallback in case any input key was not echoed
    for k in orgs:
        if k not in remap:
            remap[k] = k
            variant_counts[k] = 1

    total_sec = time.monotonic() - t_all
    return remap, variant_counts, display_overrides, merged_clusters, rmatch_sec, total_sec


def parse_eur(row: dict[str, str]) -> float:
    for col in ("AWARD_VALUE_EURO_FIN_1", "AWARD_VALUE_EURO", "AWARD_EST_VALUE_EURO", "VALUE_EURO_FIN_1", "VALUE_EURO"):
        raw = (row.get(col) or "").strip()
        if not raw:
            continue
        try:
            val = float(raw.replace(",", "."))
            if math.isfinite(val) and val > 0.0:
                return val
        except ValueError:
            continue
    return 0.0


def eur_to_weight(total_eur: float) -> float:
    """Convert aggregated EUR contract value into a strictly positive rgraph edge weight.

    Larger contract volumes receive lower weights so high-value procurement
    relationships are prioritized in shortest-path traversal.
    """
    if not math.isfinite(total_eur) or total_eur <= 0.0:
        return 2.0
    w = 3.5 / (1.0 + 0.35 * math.log10(1.0 + total_eur))
    return round(max(0.25, min(3.5, w)), 4)


def download_file_get(url: str, dest: Path) -> None:
    """Download using HTTP GET (never HEAD — data.europa.eu store serves via GET)."""
    print(f"[download] GET {url} -> {dest}", flush=True)
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT}, method="GET")
    tmp = dest.with_suffix(dest.suffix + ".part")
    total = 0
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=240) as resp, tmp.open("wb") as out:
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
    with src.open("rb") as fin, gzip.open(tmp, "wb", compresslevel=6) as fout:
        shutil.copyfileobj(fin, fout, length=1 << 20)
    tmp.replace(dst)
    ratio = (dst.stat().st_size / max(src.stat().st_size, 1)) * 100.0
    print(
        f"[gzip] {src.name} ({src.stat().st_size / (1 << 20):.2f} MiB) -> "
        f"{dst.name} ({dst.stat().st_size / (1 << 20):.2f} MiB, {ratio:.1f}%) in {time.monotonic() - t0:.1f}s",
        flush=True,
    )


def run_cmd(cmd: list[str], capture: bool = False) -> str:
    print(f"[exec] {' '.join(cmd)}", flush=True)
    proc = subprocess.run(cmd, check=True, text=True, capture_output=capture)
    return proc.stdout if capture else ""


NUTS_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Z]{2}[A-Z0-9]{0,3}$")


@dataclass
class _AwardAgg:
    total_eur: float
    award_count: int
    single_bid_count: int
    eu_funds_count: int
    last_dt: str


class EntityResolutionStats(TypedDict):
    engine: str
    model: str
    buyersBefore: int
    buyersAfter: int
    buyersCollapsed: int
    buyerMergedClusters: int
    suppliersBefore: int
    suppliersAfter: int
    suppliersCollapsed: int
    supplierMergedClusters: int
    awardsBefore: int
    awardsAfter: int
    awardsConsolidated: int
    suppliersGainingCrossBuyerLinks: int
    newlyRevealedMultiBuyerSuppliers: int
    rmatchElapsedSec: float
    totalErElapsedSec: float


class TedExtractStats(TypedDict):
    rows_read: int
    rows_skipped: int
    label_counts: dict[str, int]
    edge_type_counts: dict[str, int]
    entity_resolution: EntityResolutionStats | None


class FileManifestEntry(TypedDict):
    sizeBytes: int
    sha256: str


class _InspectSummary(TypedDict, total=False):
    nodeCount: int
    edgeCount: int


def parse_nuts_codes(raw_nuts: str, fallback_country: str) -> list[str]:
    """Split EU TED TAL_LOCATION_NUTS (comma/semicolon/whitespace or '---' delimited)
    into unique valid NUTS region codes."""
    seen: set[str] = set()
    codes: list[str] = []
    for tok in re.split(r"---|[,;\s]+", raw_nuts):
        code = tok.strip().upper()
        if code and NUTS_RE.match(code) and code not in seen:
            seen.add(code)
            codes.append(code)
    if not codes and fallback_country and NUTS_RE.match(fallback_country):
        codes.append(fallback_country)
    return codes


def extract_ted_csvs(
    zf: zipfile.ZipFile,
    nodes_csv: Path,
    edges_csv: Path,
    max_rows: int | None,
    *,
    rmatch_bin: str | None = None,
    rmatch_model: Path | None = None,
    rmatch_budget_mb: int = 256,
    work_dir: Path | None = None,
) -> TedExtractStats:
    csv.field_size_limit(min(sys.maxsize, 10 * 1024 * 1024))
    t0 = time.monotonic()
    csv_members = [
        n
        for n in zf.namelist()
        if n.lower().endswith(".csv")
        and not n.startswith("__MACOSX/")
        and not Path(n).name.startswith("._")
    ]
    if not csv_members:
        raise RuntimeError("EU TED zip archive contains no CSV files")
    member = csv_members[0]

    # Node maps: key -> metadata tuple
    buyers: dict[str, tuple[str, str, str, str, str]] = {}     # key -> (name, country, town, national_id, activity)
    suppliers: dict[str, tuple[str, str, str, str, str]] = {}  # key -> (name, country, town, national_id, sme)
    sectors: dict[str, str] = {}                               # cpv_code -> label name
    regions: dict[str, str] = {}                               # nuts_code -> label name

    # Edge maps:
    awards: dict[tuple[str, str], _AwardAgg] = {}
    # (sup_a, sup_b) with sup_a < sup_b -> co_award_count
    co_awards: Counter[tuple[str, str]] = Counter()
    # (owner_ref, sector_key) -> count
    in_sector: Counter[tuple[str, str]] = Counter()
    # (owner_ref, region_key) -> count
    in_region: Counter[tuple[str, str]] = Counter()

    rows_read = 0
    rows_skipped = 0

    with zf.open(member) as raw:
        reader = csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
        for row in reader:
            if max_rows is not None and rows_read >= max_rows:
                break
            rows_read += 1

            if (row.get("CANCELLED") or "").strip() == "1":
                rows_skipped += 1
                continue

            cae_name = clean_field(row.get("CAE_NAME"))
            win_names_raw = row.get("WIN_NAME") or ""
            if not cae_name or not win_names_raw.strip():
                rows_skipped += 1
                continue

            # Split multi-entity fields delimited by '---' in EU TED CSV exports.
            cae_name_primary = clean_field(cae_name.split("---")[0])
            cae_cc = clean_field((row.get("ISO_COUNTRY_CODE") or "").split("---")[0])[:2].upper()
            cae_nid = clean_field((row.get("CAE_NATIONALID") or "").split("---")[0])
            cae_town = clean_field((row.get("CAE_TOWN") or "").split("---")[0])
            cae_act = clean_field(row.get("MAIN_ACTIVITY"))
            if not cae_name_primary:
                rows_skipped += 1
                continue

            buyer_key = make_org_key("B", cae_cc, cae_nid, cae_name_primary)
            if buyer_key not in buyers:
                buyers[buyer_key] = (cae_name_primary, cae_cc, cae_town, cae_nid, cae_act)

            raw_win_slots = [(idx, clean_field(x)) for idx, x in enumerate(win_names_raw.split("---"))]
            valid_winners = [(idx, name) for idx, name in raw_win_slots if name]
            if not valid_winners:
                rows_skipped += 1
                continue
            win_nids = [clean_field(x) for x in (row.get("WIN_NATIONALID") or "").split("---")]
            win_ccs = [clean_field(x)[:2].upper() for x in (row.get("WIN_COUNTRY_CODE") or "").split("---")]
            win_towns = [clean_field(x) for x in (row.get("WIN_TOWN") or "").split("---")]
            win_smes = [clean_field(x) for x in (row.get("B_CONTRACTOR_SME") or "").split("---")]

            eur_val = parse_eur(row)
            eur_share = eur_val / len(valid_winners) if eur_val > 0.0 else 0.0
            single_bid = 1 if (row.get("NUMBER_OFFERS") or "").strip() == "1" else 0
            eu_funds = 1 if (row.get("B_EU_FUNDS") or "").strip().upper() == "Y" else 0
            dt_award = clean_field(row.get("DT_AWARD") or row.get("DT_DISPATCH"))

            cpv_raw = re.sub(r"[^0-9]", "", (row.get("CPV") or ""))
            cpv_code = cpv_raw[:4] if len(cpv_raw) >= 4 else cpv_raw
            if cpv_code:
                sectors.setdefault(cpv_code, f"CPV {cpv_code}")
                in_sector[(f"Buyer:{buyer_key}", cpv_code)] += 1

            nuts_list = parse_nuts_codes(row.get("TAL_LOCATION_NUTS") or "", cae_cc)
            for nuts in nuts_list[:3]:
                regions.setdefault(nuts, f"NUTS {nuts}")
                in_region[(f"Buyer:{buyer_key}", nuts)] += 1

            lot_suppliers: list[str] = []
            for idx, wname in valid_winners:
                wnid = win_nids[idx] if idx < len(win_nids) else ""
                wcc = win_ccs[idx] if idx < len(win_ccs) and win_ccs[idx] else cae_cc
                wtown = win_towns[idx] if idx < len(win_towns) else ""
                wsme = win_smes[idx] if idx < len(win_smes) else ""
                sup_key = make_org_key("S", wcc, wnid, wname)
                if sup_key not in suppliers:
                    suppliers[sup_key] = (wname, wcc, wtown, wnid, wsme)
                lot_suppliers.append(sup_key)

                pair = (buyer_key, sup_key)
                agg = awards.get(pair)
                if agg is None:
                    awards[pair] = _AwardAgg(eur_share, 1, single_bid, eu_funds, dt_award)
                else:
                    agg.total_eur += eur_share
                    agg.award_count += 1
                    agg.single_bid_count += single_bid
                    agg.eu_funds_count += eu_funds
                    if dt_award and not agg.last_dt:
                        agg.last_dt = dt_award

                if cpv_code:
                    in_sector[(f"Supplier:{sup_key}", cpv_code)] += 1
                if nuts_list:
                    in_region[(f"Supplier:{sup_key}", nuts_list[0])] += 1

            # Undirected CO_AWARDED edges between consortium co-winners (cap at 12 per lot to avoid clique blowup).
            uniq_sups = sorted(set(lot_suppliers))[:12]
            for i in range(len(uniq_sups)):
                for j in range(i + 1, len(uniq_sups)):
                    co_awards[(uniq_sups[i], uniq_sups[j])] += 1

    er_stats: EntityResolutionStats | None = None
    buyer_variants: dict[str, int] | None = None
    supplier_variants: dict[str, int] | None = None

    if rmatch_bin:
        er_work = work_dir or nodes_csv.parent
        buyers_before = len(buyers)
        suppliers_before = len(suppliers)
        awards_before = len(awards)

        sup_buyers_before: dict[str, set[str]] = defaultdict(set)
        for bk, sk in awards:
            sup_buyers_before[sk].add(bk)

        b_remap, buyer_variants, b_names, b_merged, b_rm_s, b_tot_s = resolve_org_pool_rmatch(
            buyers, "buyers", er_work, rmatch_bin, rmatch_model, rmatch_budget_mb
        )
        s_remap, supplier_variants, s_names, s_merged, s_rm_s, s_tot_s = resolve_org_pool_rmatch(
            suppliers, "suppliers", er_work, rmatch_bin, rmatch_model, rmatch_budget_mb
        )

        buyers_er: dict[str, tuple[str, str, str, str, str]] = {}
        for old_k in buyers:
            ck = b_remap[old_k]
            if ck not in buyers_er:
                name, cc, town, nid, act = buyers[ck]
                buyers_er[ck] = (b_names.get(ck, name), cc, town, nid, act)

        suppliers_er: dict[str, tuple[str, str, str, str, str]] = {}
        for old_k in suppliers:
            ck = s_remap[old_k]
            if ck not in suppliers_er:
                name, cc, town, nid, sme = suppliers[ck]
                suppliers_er[ck] = (s_names.get(ck, name), cc, town, nid, sme)

        awards_er: dict[tuple[str, str], _AwardAgg] = {}
        for (bk, sk), award in awards.items():
            nbk, nsk = b_remap[bk], s_remap[sk]
            agg = awards_er.get((nbk, nsk))
            if agg is None:
                awards_er[(nbk, nsk)] = _AwardAgg(
                    award.total_eur,
                    award.award_count,
                    award.single_bid_count,
                    award.eu_funds_count,
                    award.last_dt,
                )
            else:
                agg.total_eur += award.total_eur
                agg.award_count += award.award_count
                agg.single_bid_count += award.single_bid_count
                agg.eu_funds_count += award.eu_funds_count
                if award.last_dt and (not agg.last_dt or award.last_dt > agg.last_dt):
                    agg.last_dt = award.last_dt

        co_awards_er: Counter[tuple[str, str]] = Counter()
        for (sa, sb), cnt in co_awards.items():
            nsa, nsb = s_remap[sa], s_remap[sb]
            if nsa != nsb:
                co_awards_er[(nsa, nsb) if nsa < nsb else (nsb, nsa)] += cnt

        in_sector_er: Counter[tuple[str, str]] = Counter()
        for (owner_ref, cpv), cnt in in_sector.items():
            lbl, key = owner_ref.split(":", 1)
            nk = b_remap[key] if lbl == "Buyer" else s_remap[key]
            in_sector_er[(f"{lbl}:{nk}", cpv)] += cnt

        in_region_er: Counter[tuple[str, str]] = Counter()
        for (owner_ref, nuts), cnt in in_region.items():
            lbl, key = owner_ref.split(":", 1)
            nk = b_remap[key] if lbl == "Buyer" else s_remap[key]
            in_region_er[(f"{lbl}:{nk}", nuts)] += cnt

        sup_buyers_after: dict[str, set[str]] = defaultdict(set)
        for bk, sk in awards_er:
            sup_buyers_after[sk].add(bk)
        gained_cross_buyer = 0
        new_multi_buyer = 0
        for grp in s_merged:
            canon = grp[0]
            max_before = max((len(sup_buyers_before[k]) for k in grp), default=0)
            after_n = len(sup_buyers_after[canon])
            if after_n > max_before:
                gained_cross_buyer += 1
            if max_before == 1 and after_n >= 2:
                new_multi_buyer += 1

        buyers = buyers_er
        suppliers = suppliers_er
        awards = awards_er
        co_awards = co_awards_er
        in_sector = in_sector_er
        in_region = in_region_er

        er_stats = {
            "engine": "rmatch",
            "model": rmatch_model.name if rmatch_model is not None else "eu_ted_org_er",
            "buyersBefore": buyers_before,
            "buyersAfter": len(buyers),
            "buyersCollapsed": buyers_before - len(buyers),
            "buyerMergedClusters": len(b_merged),
            "suppliersBefore": suppliers_before,
            "suppliersAfter": len(suppliers),
            "suppliersCollapsed": suppliers_before - len(suppliers),
            "supplierMergedClusters": len(s_merged),
            "awardsBefore": awards_before,
            "awardsAfter": len(awards),
            "awardsConsolidated": awards_before - len(awards),
            "suppliersGainingCrossBuyerLinks": gained_cross_buyer,
            "newlyRevealedMultiBuyerSuppliers": new_multi_buyer,
            "rmatchElapsedSec": round(b_rm_s + s_rm_s, 3),
            "totalErElapsedSec": round(b_tot_s + s_tot_s, 3),
        }
        print(
            f"[rmatch] resolved in {b_rm_s + s_rm_s:.2f}s (total ER {b_tot_s + s_tot_s:.2f}s): "
            f"Buyers -{er_stats['buyersCollapsed']:,}, Suppliers -{er_stats['suppliersCollapsed']:,}, "
            f"AWARDED_TO -{er_stats['awardsConsolidated']:,}, "
            f"+{new_multi_buyer:,} newly revealed multi-buyer contractors",
            flush=True,
        )

    # Write nodes.csv
    with nodes_csv.open("w", encoding="utf-8", newline="") as nf:
        w = csv.writer(nf)
        if rmatch_bin and buyer_variants is not None and supplier_variants is not None:
            w.writerow(["key", "label", "name", "country", "town", "national_id", "activity", "sme", "merged_variants"])
            for k, (name, cc, town, nid, act) in buyers.items():
                mv = buyer_variants.get(k, 1)
                w.writerow([k, "Buyer", name, cc, town, nid, act, "", mv if mv > 1 else ""])
            for k, (name, cc, town, nid, sme) in suppliers.items():
                mv = supplier_variants.get(k, 1)
                w.writerow([k, "Supplier", name, cc, town, nid, "", sme, mv if mv > 1 else ""])
            for k, name in sectors.items():
                w.writerow([k, "Sector", name, "", "", "", "", "", ""])
            for k, name in regions.items():
                w.writerow([k, "Region", name, k[:2], "", "", "", "", ""])
        else:
            w.writerow(["key", "label", "name", "country", "town", "national_id", "activity", "sme"])
            for k, (name, cc, town, nid, act) in buyers.items():
                w.writerow([k, "Buyer", name, cc, town, nid, act, ""])
            for k, (name, cc, town, nid, sme) in suppliers.items():
                w.writerow([k, "Supplier", name, cc, town, nid, "", sme])
            for k, name in sectors.items():
                w.writerow([k, "Sector", name, "", "", "", "", ""])
            for k, name in regions.items():
                w.writerow([k, "Region", name, k[:2], "", "", "", ""])

    # Write edges.csv with explicit per-edge weights on AWARDED_TO.
    with edges_csv.open("w", encoding="utf-8", newline="") as ef:
        w = csv.writer(ef)
        w.writerow(["src", "dst", "type", "weight", "total_eur", "awards", "single_bid_awards", "eu_funds_awards", "award_date"])
        for (bk, sk), award in awards.items():
            weight = eur_to_weight(award.total_eur)
            w.writerow(
                [
                    f"Buyer:{bk}",
                    f"Supplier:{sk}",
                    "AWARDED_TO",
                    f"{weight:.4f}",
                    f"{award.total_eur:.2f}" if award.total_eur > 0 else "",
                    award.award_count,
                    award.single_bid_count,
                    award.eu_funds_count,
                    award.last_dt,
                ]
            )
        for (sa, sb), cnt in co_awards.items():
            w.writerow([f"Supplier:{sa}", f"Supplier:{sb}", "CO_AWARDED", "", "", cnt, "", "", ""])
        for (owner_ref, cpv), cnt in in_sector.items():
            w.writerow([owner_ref, f"Sector:{cpv}", "IN_SECTOR", "", "", cnt, "", "", ""])
        for (owner_ref, nuts), cnt in in_region.items():
            w.writerow([owner_ref, f"Region:{nuts}", "IN_REGION", "", "", cnt, "", "", ""])

    label_counts = {
        "Buyer": len(buyers),
        "Supplier": len(suppliers),
        "Sector": len(sectors),
        "Region": len(regions),
    }
    edge_counts = {
        "AWARDED_TO": len(awards),
        "CO_AWARDED": len(co_awards),
        "IN_SECTOR": len(in_sector),
        "IN_REGION": len(in_region),
    }
    print(
        f"[ted] parsed {rows_read:,} rows ({rows_skipped:,} skipped) -> "
        f"{sum(label_counts.values()):,} nodes, {sum(edge_counts.values()):,} edges in {time.monotonic() - t0:.1f}s",
        flush=True,
    )
    return {
        "rows_read": rows_read,
        "rows_skipped": rows_skipped,
        "label_counts": label_counts,
        "edge_type_counts": edge_counts,
        "entity_resolution": er_stats,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Build an rgraph RGRAPH01 bundle from EU TED 2023 Contract Award Notices.")
    parser.add_argument("--input-zip", type=Path, default=None, help="Path to local ted-2023.zip (downloads via HTTP GET if omitted)")
    parser.add_argument(
        "--schema",
        type=Path,
        default=Path(__file__).resolve().with_name("eu_ted_schema.toml"),
        help="Path to eu_ted_schema.toml",
    )
    parser.add_argument("--rgraph", type=str, default="rgraph", help="Path to the rgraph CLI binary")
    parser.add_argument(
        "--rmatch",
        type=str,
        default=None,
        help="Optional path to the rmatch CLI binary for Buyer/Supplier entity resolution before graph assembly",
    )
    parser.add_argument(
        "--rmatch-model",
        type=Path,
        default=None,
        help="Optional custom rmatch TOML model path (defaults to the built-in calibrated eu_ted_org_er model)",
    )
    parser.add_argument(
        "--rmatch-budget-mb",
        type=int,
        default=256,
        help="Memory budget in MiB for rmatch dedupe --external (default: 256)",
    )
    parser.add_argument("--out-dir", type=Path, required=True, help="Output directory for snapshot and R2 bundle artifacts")
    parser.add_argument("--dataset", type=str, default="eu-ted-2023", help="Dataset name embedded in RGRAPH01 header")
    parser.add_argument("--max-rows", type=int, default=None, help="Optional row limit for quick local testing")
    parser.add_argument("--keep-csv", action="store_true", help="Keep intermediate CSVs (and rmatch clusters when enabled) in out-dir")
    parser.add_argument("--no-gzip", action="store_true", help="Skip generating .rgraph.gz archive")
    args = parser.parse_args()

    out_dir: Path = args.out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    schema_path: Path = args.schema.resolve()
    if not schema_path.is_file():
        print(f"error: schema file not found: {schema_path}", file=sys.stderr)
        return 2
    rmatch_model_path: Path | None = None
    if args.rmatch_model is not None:
        if not args.rmatch:
            print("error: --rmatch-model requires --rmatch", file=sys.stderr)
            return 2
        rmatch_model_path = args.rmatch_model.resolve()
        if not rmatch_model_path.is_file():
            print(f"error: rmatch model file not found: {rmatch_model_path}", file=sys.stderr)
            return 2
    if args.rmatch_budget_mb < 16:
        print("error: --rmatch-budget-mb must be >= 16", file=sys.stderr)
        return 2

    work_dir = out_dir if args.keep_csv else Path(tempfile.mkdtemp(prefix="rgraph-euted-"))
    try:
        if args.input_zip is not None:
            zip_path = args.input_zip.resolve()
            if not zip_path.is_file():
                print(f"error: input zip not found: {zip_path}", file=sys.stderr)
                return 2
        else:
            zip_path = work_dir / "ted-contract-award-notices-2023.zip"
            download_file_get(EU_TED_DOWNLOAD_URL, zip_path)

        nodes_csv = work_dir / "ted_nodes.csv"
        edges_csv = work_dir / "ted_edges.csv"

        with zipfile.ZipFile(zip_path, "r") as zf:
            stats = extract_ted_csvs(
                zf,
                nodes_csv,
                edges_csv,
                args.max_rows,
                rmatch_bin=args.rmatch,
                rmatch_model=rmatch_model_path,
                rmatch_budget_mb=args.rmatch_budget_mb,
                work_dir=work_dir,
            )

        snap_path = out_dir / f"{args.dataset}.rgraph"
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
                "key,national_id,award_date",
                "--skip-dangling",
                "--dataset",
                args.dataset,
                "--out",
                str(snap_path),
            ]
        )

        inspect_json_raw = run_cmd([args.rgraph, "inspect", str(snap_path), "--verify", "--json"], capture=True)
        inspect_info = cast(_InspectSummary, json.loads(inspect_json_raw))
        print(
            f"[verify] RGRAPH01 verified: {inspect_info.get('nodeCount', 0):,} nodes, "
            f"{inspect_info.get('edgeCount', 0):,} edges",
            flush=True,
        )

        notice_path = out_dir / "NOTICE.txt"
        notice_path.write_text(NOTICE_TEXT, encoding="utf-8")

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

        graph_manifest: dict[str, object] = {
            "nodeCount": inspect_info.get("nodeCount", sum(stats["label_counts"].values())),
            "edgeCount": inspect_info.get("edgeCount", sum(stats["edge_type_counts"].values())),
            "labels": stats["label_counts"],
            "edgeTypes": stats["edge_type_counts"],
            "etlStats": {
                "rowsRead": stats["rows_read"],
                "rowsSkipped": stats["rows_skipped"],
            },
        }
        if stats.get("entity_resolution") is not None:
            graph_manifest["entityResolution"] = stats["entity_resolution"]

        manifest = {
            "schemaVersion": 1,
            "dataset": args.dataset,
            "upstream": {
                "name": "EU TED Contract Award Notices 2023",
                "url": EU_TED_DOWNLOAD_URL,
                "license": "EC Reuse Notice (Decision 2011/833/EU)",
            },
            "builtAt": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "graph": graph_manifest,
            "files": files_manifest,
        }
        manifest_path = out_dir / "manifest.json"
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

        print(f"[done] R2 bundle ready in {out_dir}", flush=True)
        return 0
    finally:
        if not args.keep_csv and work_dir.exists():
            shutil.rmtree(work_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
