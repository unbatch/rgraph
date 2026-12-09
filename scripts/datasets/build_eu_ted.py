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
import urllib.request
import zipfile
from collections import Counter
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
    digest = hashlib.sha1(f"{cc}|{norm_name}".encode("utf-8")).hexdigest()[:16]
    return f"{prefix}_{cc}_H{digest}"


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


class TedExtractStats(TypedDict):
    rows_read: int
    rows_skipped: int
    label_counts: dict[str, int]
    edge_type_counts: dict[str, int]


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

    # Write nodes.csv
    with nodes_csv.open("w", encoding="utf-8", newline="") as nf:
        w = csv.writer(nf)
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
    parser.add_argument("--out-dir", type=Path, required=True, help="Output directory for snapshot and R2 bundle artifacts")
    parser.add_argument("--dataset", type=str, default="eu-ted-2023", help="Dataset name embedded in RGRAPH01 header")
    parser.add_argument("--max-rows", type=int, default=None, help="Optional row limit for quick local testing")
    parser.add_argument("--keep-csv", action="store_true", help="Keep intermediate CSVs in out-dir")
    parser.add_argument("--no-gzip", action="store_true", help="Skip generating .rgraph.gz archive")
    args = parser.parse_args()

    out_dir: Path = args.out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    schema_path: Path = args.schema.resolve()
    if not schema_path.is_file():
        print(f"error: schema file not found: {schema_path}", file=sys.stderr)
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
            stats = extract_ted_csvs(zf, nodes_csv, edges_csv, args.max_rows)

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

        manifest = {
            "schemaVersion": 1,
            "dataset": args.dataset,
            "upstream": {
                "name": "EU TED Contract Award Notices 2023",
                "url": EU_TED_DOWNLOAD_URL,
                "license": "EC Reuse Notice (Decision 2011/833/EU)",
            },
            "builtAt": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "graph": {
                "nodeCount": inspect_info.get("nodeCount", sum(stats["label_counts"].values())),
                "edgeCount": inspect_info.get("edgeCount", sum(stats["edge_type_counts"].values())),
                "labels": stats["label_counts"],
                "edgeTypes": stats["edge_type_counts"],
                "etlStats": {
                    "rowsRead": stats["rows_read"],
                    "rowsSkipped": stats["rows_skipped"],
                },
            },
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
