# Open Datasets & R2/S3 Bundles

Public verified `RGRAPH01` snapshots hosted on Cloudflare R2 (`https://data.unbatch.dev/rgraph/`) plus stdlib-only Python 3 ETL pipelines for reproducing corporate and procurement builds from upstream archives.

> **Repository policy:** Never commit raw upstream archives or `.rgraph` binaries into Git. Write outputs to an untracked directory (such as `./r2_ready/`) and upload bundles to object storage.

## Hosted R2 Catalog

| Dataset | Nodes | Edges | `.rgraph.gz` | `.rgraph` | Format / Hot CSR | License | Manifest |
|---|---:|---:|---:|---:|---|---|---|
| `cc-2026-host` | 250,557,393 | 2,195,482,268 | 13.20 GiB | 24.49 GiB | Compressed CSR (`15.14 GiB` hot) | Common Crawl Terms | [`manifest.json`](https://data.unbatch.dev/rgraph/cc-2026-host/latest/manifest.json) |
| `cc-2026-domain` | 145,593,231 | 1,664,605,536 | 10.95 GiB | 21.60 GiB | Flat CSR (`16.72 GiB` hot) | Common Crawl Terms | [`manifest.json`](https://data.unbatch.dev/rgraph/cc-2026-domain/latest/manifest.json) |
| `icij-offshore-leaks` | 2,016,523 | 2,900,530 | 88.72 MiB | 412.29 MiB | Flat CSR | ODbL v1.0 / CC BY-SA 3.0 | [`manifest.json`](https://data.unbatch.dev/rgraph/icij-offshore-leaks/latest/manifest.json) |
| `eu-ted-2023` | 307,542 | 1,524,563 | 32.56 MiB | 140.17 MiB | Flat CSR | EC Decision 2011/833/EU | [`manifest.json`](https://data.unbatch.dev/rgraph/eu-ted-2023/latest/manifest.json) |

---

## Hosted Snapshots

### Common Crawl 2026 Hostgraph (`cc-2026-host`, Compressed `RGRAPH01`)

- **Scale**: 250,557,393 host nodes, 2,195,482,268 directed `LINK` edges, 4,390,964,536 CSR arcs (`24.49 GiB` `.rgraph`, `13.20 GiB` `.rgraph.gz`, `15.14 GiB` compressed hot CSR vs `23.48 GiB` flat).
- **Bucket layout (`https://data.unbatch.dev/rgraph/cc-2026-host/latest/`)**: `cc-2026-host.rgraph.gz`, `.sha256` checksums, `NOTICE.txt`, and `manifest.json`.
- **SHA-256 (`.rgraph.gz`)**: `e08c23df031d82b3e9c02a5cc0a766bcc7b2400a25895d302120abd2f72d3a36`

```bash
./scripts/fetch-dataset.sh \
  --url "https://data.unbatch.dev/rgraph/cc-2026-host/latest/cc-2026-host.rgraph.gz" \
  --sha256 "e08c23df031d82b3e9c02a5cc0a766bcc7b2400a25895d302120abd2f72d3a36" \
  --out ./data/cc-2026-host.rgraph

# 8 GiB host (hybrid NVMe) or 64 GiB host (--storage-mode ram --reload-strategy evict_then_warm)
./target/release/rgraphd \
  --snapshot ./data/cc-2026-host.rgraph \
  --manifest-url "https://data.unbatch.dev/rgraph/cc-2026-host/latest/manifest.json" \
  --storage-mode hybrid --dense-permits 0 --trusted-open \
  --allow-anonymous
```

### Common Crawl 2026 Domain (`cc-2026-domain`)

- **Scale**: 145,593,231 domain nodes, 1,664,605,536 directed edges, 3,329,211,072 CSR arcs (`21.60 GiB` `.rgraph`, `10.95 GiB` `.rgraph.gz`, `16.72 GiB` hot CSR).
- **Bucket layout (`https://data.unbatch.dev/rgraph/cc-2026-domain/latest/`)**: `cc-2026-domain.rgraph.gz`, `.sha256` checksums, `NOTICE.txt`, and `manifest.json`.
- **SHA-256 (`.rgraph.gz`)**: `1c75f4556fcd6e46178326be32e6ecb64ae83c321b23230050b3293d626f6b51`

**Linux / macOS:**

```bash
./scripts/fetch-dataset.sh \
  --url "https://data.unbatch.dev/rgraph/cc-2026-domain/latest/cc-2026-domain.rgraph.gz" \
  --sha256 "1c75f4556fcd6e46178326be32e6ecb64ae83c321b23230050b3293d626f6b51" \
  --out ./data/cc-2026-domain.rgraph
```

**Windows (PowerShell):**

```powershell
.\scripts\fetch-dataset.ps1 `
  -Url "https://data.unbatch.dev/rgraph/cc-2026-domain/latest/cc-2026-domain.rgraph.gz" `
  -Sha256 "1c75f4556fcd6e46178326be32e6ecb64ae83c321b23230050b3293d626f6b51" `
  -Out .\data\cc-2026-domain.rgraph
```

**Live `manifest.json` sync in `rgraphd`** (or Docker via `RGRAPH_SNAPSHOT_URL` + `RGRAPH_SNAPSHOT_SHA256`):

```bash
./target/release/rgraphd \
  --snapshot ./data/cc-2026-domain.rgraph \
  --manifest-url "https://data.unbatch.dev/rgraph/cc-2026-domain/latest/manifest.json" \
  --sync-interval-secs 3600 \
  --allow-anonymous
```

### ICIJ Offshore Leaks (`icij-offshore-leaks`)

- **Scale**: 2,016,523 nodes, 2,900,530 collapsed edges (`412.29 MiB` `.rgraph`, `88.72 MiB` `.rgraph.gz`).
- **Bucket layout (`https://data.unbatch.dev/rgraph/icij-offshore-leaks/latest/`)**: `icij-offshore-leaks.rgraph.gz`, `.sha256` checksums, `curated-queries.json`, `NOTICE.txt`, and `manifest.json`.
- **SHA-256 (`.rgraph.gz`)**: `3d69fd0d74751dfcbfdcbc756b172c2b46384f5383a11b613c8faceef7298fe5`

```bash
./scripts/fetch-dataset.sh \
  --url "https://data.unbatch.dev/rgraph/icij-offshore-leaks/latest/icij-offshore-leaks.rgraph.gz" \
  --sha256 "3d69fd0d74751dfcbfdcbc756b172c2b46384f5383a11b613c8faceef7298fe5" \
  --out ./data/icij-offshore-leaks.rgraph

./target/release/rgraphd \
  --snapshot ./data/icij-offshore-leaks.rgraph \
  --manifest-url "https://data.unbatch.dev/rgraph/icij-offshore-leaks/latest/manifest.json" \
  --sync-interval-secs 3600 \
  --allow-anonymous
```

### EU TED 2023 Contract Award Notices (`eu-ted-2023`)

- **Scale**: 307,542 nodes, 1,524,563 edges (`140.17 MiB` `.rgraph`, `32.56 MiB` `.rgraph.gz`).
- **Bucket layout (`https://data.unbatch.dev/rgraph/eu-ted-2023/latest/`)**: `eu-ted-2023.rgraph.gz`, `.sha256` checksums, `NOTICE.txt`, and `manifest.json`.
- **SHA-256 (`.rgraph.gz`)**: `20688e5ad71b01079a66f6c61f1aad98422e1c6d089a5e651bbe189563c49e7a`

```bash
./scripts/fetch-dataset.sh \
  --url "https://data.unbatch.dev/rgraph/eu-ted-2023/latest/eu-ted-2023.rgraph.gz" \
  --sha256 "20688e5ad71b01079a66f6c61f1aad98422e1c6d089a5e651bbe189563c49e7a" \
  --out ./data/eu-ted-2023.rgraph

./target/release/rgraphd \
  --snapshot ./data/eu-ted-2023.rgraph \
  --manifest-url "https://data.unbatch.dev/rgraph/eu-ted-2023/latest/manifest.json" \
  --sync-interval-secs 3600 \
  --allow-anonymous
```

See [`docs/service.md`](../../docs/service.md#r2--s3-manifestjson-sync-puller-adminsync) for per-dataset `[graphs.*]` sync settings and SSRF/redirect controls.

---

## Local ETL Pipelines

### ICIJ Offshore Leaks (`icij-offshore-leaks`)

- **Upstream**: `https://offshoreleaks-data.icij.org/offshoreleaks/csv/full-oldb.LATEST.zip` (2,016,523 nodes, 2,900,530 collapsed edges)
- **Files**: [`build_icij.py`](build_icij.py) and [`icij_schema.toml`](icij_schema.toml)
- **License**: **ODbL v1.0** (database) and **CC BY-SA 3.0** (contents). Public redistributions must include the generated `NOTICE.txt`.
- **Modeling**:
  - 5 labels (`Entity`, `Officer`, `Intermediary` penalized, `Address` penalized, `Other`); deduplicates 1,139 dual-role IDs keeping `Intermediary`.
  - Flips raw `intermediary_of` (`Intermediary -> Entity`) to `HAS_INTERMEDIARY` (`Entity -> Intermediary`) so `mass_limits = { REGISTERED_ADDRESS = 30, HAS_INTERMEDIARY = 50 }` caps mega-agents on destination endpoints.
  - Maps 14 raw `rel_type` values to 13 edge types (7 directed, 6 undirected), collapsing parallel edges to lowest weight while preserving raw `link` values in `; `-joined `roles`.
  - Places curated corporate flagship nodes at `#0` (`Entity:82007599`) through `#5` (`Entity:82005612`).

```bash
python3 scripts/datasets/build_icij.py \
  --rgraph ./target/release/rgraph \
  --out-dir ./r2_ready/icij-offshore-leaks

# Reuse a previously downloaded archive:
python3 scripts/datasets/build_icij.py \
  --input-zip ./full-oldb.LATEST.zip \
  --rgraph ./target/release/rgraph \
  --out-dir ./r2_ready/icij-offshore-leaks
```

### EU TED 2023 Contract Award Notices (`eu-ted-2023`)

- **Upstream**: `https://data.europa.eu/api/hub/store/data/ted-contract-award-notices-2023.zip` (fetched via HTTP `GET`, not `HEAD`)
- **Files**: [`build_eu_ted.py`](build_eu_ted.py) and [`eu_ted_schema.toml`](eu_ted_schema.toml)
- **License**: European Commission Reuse Notice (**Decision 2011/833/EU**).
- **Modeling**:
  - 4 labels: `Buyer` (penalized), `Supplier`, `Sector` (CPV, penalized), `Region` (NUTS, penalized).
  - `AWARDED_TO` (`Buyer -> Supplier`) assigns an explicit EUR-volume weight `w = clamp(3.5 / (1 + 0.35 * log10(1 + total_eur)), 0.25, 3.5)` (`2.0` if `total_eur <= 0`).
  - Multi-winner rows (`---`-delimited) emit undirected `CO_AWARDED` edges; buyers and suppliers link to `Sector` (`IN_SECTOR`) and `Region` (`IN_REGION`).
  - **Optional `rmatch` Entity Resolution (`--rmatch`)**: passes extracted `Buyer` and `Supplier` pools through [`rmatch`](https://github.com/unbatch/rmatch) (`dedupe --external`) using a calibrated high-precision EU organization model (hard `cannot-link` vetoes on distinct country, valid national ID, numeric tokens, and differing towns; Unicode-safe diacritic/Greek/Cyrillic folding and EU legal-form stripping; anti-chaining correlation clustering). Consolidates duplicate `AWARDED_TO` EUR totals/weights, annotates merged nodes with `merged_variants`, and records `graph.entityResolution` metrics in `manifest.json`. On the full EU TED 2023 archive (`1,098,451` rows), `--rmatch` collapses **37,863** duplicate org nodes (`3,130` buyers + `34,733` suppliers) in **~1.1 s** of `rmatch` runtime, consolidates **14,948** duplicate `AWARDED_TO` edges, shrinks the verified snapshot from `140.18 MiB` (`307,553` nodes) to `130.91 MiB` (`269,690` nodes), and uncovers **7,894** previously disconnected single-buyer suppliers as multi-buyer contractors.

```bash
python3 scripts/datasets/build_eu_ted.py \
  --rgraph ./target/release/rgraph \
  --out-dir ./r2_ready/eu-ted-2023

# With optional rmatch entity resolution (requires rmatch CLI binary):
python3 scripts/datasets/build_eu_ted.py \
  --rgraph ./target/release/rgraph \
  --rmatch /path/to/rmatch \
  --out-dir ./r2_ready/eu-ted-2023-er

# Local smoke test (--max-rows is supported by build_eu_ted.py only):
python3 scripts/datasets/build_eu_ted.py \
  --rgraph ./target/release/rgraph \
  --out-dir ./r2_ready/eu-ted-smoke \
  --max-rows 25000
```

---

## Uploading Custom Bundles to R2 / S3

```bash
# AWS CLI (S3-compatible R2 endpoint)
aws s3 sync ./r2_ready/icij-offshore-leaks/ \
  s3://<bucket>/rgraph/icij-offshore-leaks/latest/ \
  --endpoint-url "https://<account_id>.r2.cloudflarestorage.com" \
  --exclude "*.rgraph"

# rclone (configured remote `r2`)
rclone sync ./r2_ready/icij-offshore-leaks/ \
  r2:<bucket>/rgraph/icij-offshore-leaks/latest/ \
  --exclude "*.rgraph"
```

Omit `--exclude "*.rgraph"` if you also host the uncompressed snapshot for range-read clients.

## Documentation

[Docs: Open Datasets & R2](https://docs.unbatch.dev/rgraph/open-datasets-and-r2/) · [HTTP Service & Sync](../../docs/service.md#r2--s3-manifestjson-sync-puller-adminsync)
