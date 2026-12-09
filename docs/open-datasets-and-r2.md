# Open Datasets & R2

`rgraph` hosts public, verified `RGRAPH01` snapshots on Cloudflare R2 (`https://data.unbatch.dev/rgraph/`) and ships stdlib-only Python 3 ETL scripts in `scripts/datasets/` for reproducing each build from upstream archives.

Do not commit raw upstream archives or `.rgraph` binaries into Git. Build artifacts in an untracked directory (for example `./r2_ready/`) and upload them to object storage.

## Hosted R2 Catalog

| Dataset | Nodes | Edges | `.rgraph.gz` | `.rgraph` | Format / Hot CSR | License | Manifest |
|---|---:|---:|---:|---:|---|---|---|
| [`cc-2026-host`](#1-common-crawl-2026-hostgraph-cc-2026-host) | 250,557,393 | 2,195,482,268 | 13.20 GiB | 24.49 GiB | Compressed CSR (`15.14 GiB` hot) | Common Crawl Terms | [`manifest.json`](https://data.unbatch.dev/rgraph/cc-2026-host/latest/manifest.json) |
| [`cc-2026-domain`](#2-common-crawl-2026-domain-hostgraph-cc-2026-domain) | 145,593,231 | 1,664,605,536 | 10.95 GiB | 21.60 GiB | Flat CSR (`16.72 GiB` hot) | Common Crawl Terms | [`manifest.json`](https://data.unbatch.dev/rgraph/cc-2026-domain/latest/manifest.json) |
| [`icij-offshore-leaks`](#3-icij-offshore-leaks-icij-offshore-leaks) | 2,016,523 | 2,900,530 | 88.72 MiB | 412.29 MiB | Flat CSR | ODbL v1.0 / CC BY-SA 3.0 | [`manifest.json`](https://data.unbatch.dev/rgraph/icij-offshore-leaks/latest/manifest.json) |
| [`eu-ted-2023`](#4-eu-ted-2023-contract-award-notices-eu-ted-2023) | 307,542 | 1,524,563 | 32.56 MiB | 140.17 MiB | Flat CSR | EC Decision 2011/833/EU | [`manifest.json`](https://data.unbatch.dev/rgraph/eu-ted-2023/latest/manifest.json) |

## 1. Common Crawl 2026 Hostgraph (`cc-2026-host`)

- **Scale**: 250,557,393 host nodes, 2,195,482,268 directed `LINK` edges, 4,390,964,536 CSR arcs (crosses `u32::MAX` CSR offsets).
- **Sizes**: `13.20 GiB` compressed (`.rgraph.gz`), `24.49 GiB` uncompressed compressed-CSR `.rgraph` (`15.14 GiB` hot CSR vs `23.48 GiB` flat — `-8.34 GiB` saved), `60 KiB` Roaring `LabelIndex`, `3.73 MiB` `KeyRadixIndex`.
- **Hosted URL**: `https://data.unbatch.dev/rgraph/cc-2026-host/latest/cc-2026-host.rgraph.gz`
- **Manifest**: `https://data.unbatch.dev/rgraph/cc-2026-host/latest/manifest.json`
- **SHA-256 (`.rgraph.gz`)**: `e08c23df031d82b3e9c02a5cc0a766bcc7b2400a25895d302120abd2f72d3a36`
- **Requires**: `rgraph v0.1.2+` (compressed `RGRAPH01` CSR).

### Download and Serve (8 GiB, 16 GiB, or 64 GiB RAM)

```bash
./scripts/fetch-dataset.sh \
  --url "https://data.unbatch.dev/rgraph/cc-2026-host/latest/cc-2026-host.rgraph.gz" \
  --sha256 "e08c23df031d82b3e9c02a5cc0a766bcc7b2400a25895d302120abd2f72d3a36" \
  --out ./data/cc-2026-host.rgraph

# 8 GiB RAM host (hybrid NVMe mode, ~63 ms boot, 51 MiB private heap)
./target/release/rgraphd \
  --snapshot ./data/cc-2026-host.rgraph \
  --storage-mode hybrid --dense-permits 0 --trusted-open \
  --memory-limit-mb 8192 --allow-anonymous

# 64 GiB RAM host (100% resident in RAM, 1x-RAM evict_then_warm reload)
./target/release/rgraphd \
  --snapshot ./data/cc-2026-host.rgraph \
  --manifest-url "https://data.unbatch.dev/rgraph/cc-2026-host/latest/manifest.json" \
  --storage-mode ram --reload-strategy evict_then_warm --trusted-open \
  --memory-limit-mb 65536 --allow-anonymous
```

## 2. Common Crawl 2026 Domain Hostgraph (`cc-2026-domain`)

- **Scale**: 145,593,231 domain nodes, 1,664,605,536 directed edges, 3,329,211,072 CSR arcs.
- **Sizes**: `10.95 GiB` compressed (`.rgraph.gz`), `21.60 GiB` uncompressed (`.rgraph`), `16.72 GiB` hot CSR RAM, `51 KiB` compressed Roaring `LabelIndex`.
- **Hosted URL**: `https://data.unbatch.dev/rgraph/cc-2026-domain/latest/cc-2026-domain.rgraph.gz`
- **Manifest**: `https://data.unbatch.dev/rgraph/cc-2026-domain/latest/manifest.json`
- **SHA-256 (`.rgraph.gz`)**: `1c75f4556fcd6e46178326be32e6ecb64ae83c321b23230050b3293d626f6b51`

### Download and Verify

Linux / macOS:

```bash
./scripts/fetch-dataset.sh \
  --url "https://data.unbatch.dev/rgraph/cc-2026-domain/latest/cc-2026-domain.rgraph.gz" \
  --sha256 "1c75f4556fcd6e46178326be32e6ecb64ae83c321b23230050b3293d626f6b51" \
  --out ./data/cc-2026-domain.rgraph
```

Windows (PowerShell):

```powershell
.\scripts\fetch-dataset.ps1 `
  -Url "https://data.unbatch.dev/rgraph/cc-2026-domain/latest/cc-2026-domain.rgraph.gz" `
  -Sha256 "1c75f4556fcd6e46178326be32e6ecb64ae83c321b23230050b3293d626f6b51" `
  -Out .\data\cc-2026-domain.rgraph
```

Auto-sync directly inside `rgraphd`:

```bash
./target/release/rgraphd \
  --snapshot ./data/cc-2026-domain.rgraph \
  --manifest-url "https://data.unbatch.dev/rgraph/cc-2026-domain/latest/manifest.json" \
  --sync-interval-secs 3600 \
  --allow-anonymous
```

## 3. ICIJ Offshore Leaks (`icij-offshore-leaks`)

- **Scale**: 2,016,523 nodes, 2,900,530 collapsed edges (Panama, Paradise, Pandora, Offshore, and Bahamas Leaks).
- **Sizes**: `88.72 MiB` compressed (`.rgraph.gz`), `412.29 MiB` uncompressed (`.rgraph`).
- **Hosted URL**: `https://data.unbatch.dev/rgraph/icij-offshore-leaks/latest/icij-offshore-leaks.rgraph.gz`
- **Manifest**: `https://data.unbatch.dev/rgraph/icij-offshore-leaks/latest/manifest.json`
- **Curated Queries**: `https://data.unbatch.dev/rgraph/icij-offshore-leaks/latest/curated-queries.json`
- **SHA-256 (`.rgraph.gz`)**: `3d69fd0d74751dfcbfdcbc756b172c2b46384f5383a11b613c8faceef7298fe5`
- **Upstream**: `https://offshoreleaks-data.icij.org/offshoreleaks/csv/full-oldb.LATEST.zip`
- **Files**: `scripts/datasets/build_icij.py` and `scripts/datasets/icij_schema.toml`.
- **License**: **ODbL v1.0** (database) and **CC BY-SA 3.0** (contents). Public bundles ship `NOTICE.txt`.

### Download or Auto-Sync

Linux / macOS:

```bash
./scripts/fetch-dataset.sh \
  --url "https://data.unbatch.dev/rgraph/icij-offshore-leaks/latest/icij-offshore-leaks.rgraph.gz" \
  --sha256 "3d69fd0d74751dfcbfdcbc756b172c2b46384f5383a11b613c8faceef7298fe5" \
  --out ./data/icij-offshore-leaks.rgraph
```

Windows (PowerShell):

```powershell
.\scripts\fetch-dataset.ps1 `
  -Url "https://data.unbatch.dev/rgraph/icij-offshore-leaks/latest/icij-offshore-leaks.rgraph.gz" `
  -Sha256 "3d69fd0d74751dfcbfdcbc756b172c2b46384f5383a11b613c8faceef7298fe5" `
  -Out .\data\icij-offshore-leaks.rgraph
```

Auto-sync directly inside `rgraphd`:

```bash
./target/release/rgraphd \
  --snapshot ./data/icij-offshore-leaks.rgraph \
  --manifest-url "https://data.unbatch.dev/rgraph/icij-offshore-leaks/latest/manifest.json" \
  --sync-interval-secs 3600 \
  --allow-anonymous
```

### Reproduce Locally

Key transforms:
- Deduplicates 1,139 dual-role IDs appearing in both `nodes-intermediaries.csv` and `nodes-officers.csv`, keeping `Intermediary` so `penalized = true` stays intact.
- Flips raw `intermediary_of` (`Intermediary -> Entity`) to `HAS_INTERMEDIARY` (`Entity -> Intermediary`) so `mass_limits = { REGISTERED_ADDRESS = 30, HAS_INTERMEDIARY = 50 }` caps mega-agents on destination endpoints.
- Maps 14 raw `rel_type` values to 13 edge types (7 directed, 6 undirected), collapsing parallel edges to lowest weight while preserving raw roles in `; `-joined `roles`.
- Places curated corporate flagship nodes at `#0` (`Entity:82007599`) through `#5` (`Entity:82005612`).

```bash
python3 scripts/datasets/build_icij.py \
  --rgraph ./target/release/rgraph \
  --out-dir ./r2_ready/icij-offshore-leaks
```

## 4. EU TED 2023 Contract Award Notices (`eu-ted-2023`)

- **Scale**: 307,542 nodes, 1,524,563 edges (45,785 buyers, 258,744 suppliers, 1,199 CPV sectors, 1,814 NUTS regions).
- **Sizes**: `32.56 MiB` compressed (`.rgraph.gz`), `140.17 MiB` uncompressed (`.rgraph`).
- **Hosted URL**: `https://data.unbatch.dev/rgraph/eu-ted-2023/latest/eu-ted-2023.rgraph.gz`
- **Manifest**: `https://data.unbatch.dev/rgraph/eu-ted-2023/latest/manifest.json`
- **SHA-256 (`.rgraph.gz`)**: `20688e5ad71b01079a66f6c61f1aad98422e1c6d089a5e651bbe189563c49e7a`
- **Upstream**: `https://data.europa.eu/api/hub/store/data/ted-contract-award-notices-2023.zip` (downloaded via HTTP `GET`).
- **Files**: `scripts/datasets/build_eu_ted.py` and `scripts/datasets/eu_ted_schema.toml`.
- **License**: European Commission Reuse Notice (**Decision 2011/833/EU**).

### Download or Auto-Sync

Linux / macOS:

```bash
./scripts/fetch-dataset.sh \
  --url "https://data.unbatch.dev/rgraph/eu-ted-2023/latest/eu-ted-2023.rgraph.gz" \
  --sha256 "20688e5ad71b01079a66f6c61f1aad98422e1c6d089a5e651bbe189563c49e7a" \
  --out ./data/eu-ted-2023.rgraph
```

Windows (PowerShell):

```powershell
.\scripts\fetch-dataset.ps1 `
  -Url "https://data.unbatch.dev/rgraph/eu-ted-2023/latest/eu-ted-2023.rgraph.gz" `
  -Sha256 "20688e5ad71b01079a66f6c61f1aad98422e1c6d089a5e651bbe189563c49e7a" `
  -Out .\data\eu-ted-2023.rgraph
```

Auto-sync directly inside `rgraphd`:

```bash
./target/release/rgraphd \
  --snapshot ./data/eu-ted-2023.rgraph \
  --manifest-url "https://data.unbatch.dev/rgraph/eu-ted-2023/latest/manifest.json" \
  --sync-interval-secs 3600 \
  --allow-anonymous
```

### Reproduce Locally

Key transforms:
- 4 labels: `Buyer`, `Supplier`, `Sector` (CPV), `Region` (NUTS).
- `AWARDED_TO` (`Buyer -> Supplier`) assigns an explicit weight from aggregated EUR contract volume: `w = clamp(3.5 / (1 + 0.35 * log10(1 + total_eur)), 0.25, 3.5)` (`2.0` if `total_eur <= 0`).
- Multi-winner contracts emit undirected `CO_AWARDED` edges; buyers and suppliers link to `Sector` (`IN_SECTOR`) and `Region` (`IN_REGION`).

```bash
python3 scripts/datasets/build_eu_ted.py \
  --rgraph ./target/release/rgraph \
  --out-dir ./r2_ready/eu-ted-2023

# Smoke test (25k rows; --max-rows is supported by build_eu_ted.py only)
python3 scripts/datasets/build_eu_ted.py \
  --rgraph ./target/release/rgraph \
  --out-dir ./r2_ready/eu-ted-smoke \
  --max-rows 25000
```

## Uploading Bundles to Cloudflare R2 / S3

```bash
aws s3 sync ./r2_ready/icij-offshore-leaks/ \
  s3://<bucket>/rgraph/icij-offshore-leaks/latest/ \
  --endpoint-url "https://<account_id>.r2.cloudflarestorage.com" \
  --exclude "*.rgraph"
```
