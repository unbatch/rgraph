# Open Dataset ETL Pipelines & S3 / Cloudflare R2 Bundles

This directory contains zero-pip-dependency Python 3 ETL pipelines and declarative `rgraph` schemas for building verified `RGRAPH01` snapshots ready to publish to **Cloudflare R2** or **Amazon S3**.

> **Repository policy:** Never commit raw source archives or compiled `.rgraph` binary snapshots into Git. Always write build artifacts to an external folder (e.g. `./r2_ready/...` or `/tmp/r2_ready/...`) and upload the bundle to object storage.

---

## 1. ICIJ Offshore Leaks Database (`icij-offshore-leaks`)

- **Upstream:** `https://offshoreleaks-data.icij.org/offshoreleaks/csv/full-oldb.LATEST.zip`
- **Scale:** ~2.02M nodes, ~2.90M collapsed edges (Panama, Paradise, Pandora, Offshore, Bahamas Leaks)
- **Schema:** [`icij_schema.toml`](icij_schema.toml)
- **ETL script:** [`build_icij.py`](build_icij.py)
- **License:** **ODbL v1.0** (database) + **CC BY-SA 3.0** (contents). Any public redistribution MUST ship the generated `NOTICE.txt` (attribution, ShareAlike terms, and ICIJ's official disclaimer).

### Modeling Highlights

1. **5 Labels:** `Entity`, `Officer`, `Intermediary` (`penalized = true`), `Address` (`penalized = true`), `Other`.
2. **Dual-Role Deduplication:** ~1,139 `node_id` values appear in both `nodes-intermediaries.csv` and `nodes-officers.csv`. `build_icij.py` emits `Intermediary` rows first and drops colliding `Officer` duplicates so these hubs retain `penalized = true`.
3. **`mass_limits` Orientation Flip:** `rgraph` applies `mass_limits` to the target (far) endpoint of each stored edge. Raw ICIJ `intermediary_of` edges (`Intermediary -> Entity`) are flipped to `HAS_INTERMEDIARY` (`Entity -> Intermediary`), allowing `mass_limits = { REGISTERED_ADDRESS = 30, HAS_INTERMEDIARY = 50 }` in the `default` profile to suppress mega-agents and virtual-office hubs.
4. **13 Edge Types & Parallel Collapse:** All 14 raw `rel_type` values map into 7 directed (`UBO_OF`, `SHAREHOLDER_OF`, `DIRECTOR_OF`, `OFFICER_OF`, `UNDERLYING`, `HAS_INTERMEDIARY`, `REGISTERED_ADDRESS`) and 6 undirected (`SAME_ID_AS`, `SAME_AS`, `SAME_COMPANY_AS`, `SAME_NAME_AS`, `CONNECTED_TO`, `SIMILAR`) edge types. Parallel oriented `(u, v)` edges collapse to the lowest-weight edge type while aggregating unique raw `link` descriptions into `; `-joined `roles`.
5. **Corporate Flagship Ordering:** Curated corporate entities occupy dense IDs `#0` (`Entity:82007599`, *Sturgeon Central Asia Balanced Fund Ltd.*) through `#5` (`Entity:82005612`, *Meridian Capital Limited*). All generated queries in `curated-queries.json` are 100% corporate-to-corporate.

### Build Command

```bash
python3 scripts/datasets/build_icij.py \
  --rgraph ./target/release/rgraph \
  --out-dir ./r2_ready/icij-offshore-leaks
```

Or reuse a previously downloaded zip archive:

```bash
python3 scripts/datasets/build_icij.py \
  --input-zip ./full-oldb.LATEST.zip \
  --rgraph ./target/release/rgraph \
  --out-dir ./r2_ready/icij-offshore-leaks
```

---

## 2. EU TED 2023 Contract Award Notices (`eu-ted-2023`)

- **Upstream:** `https://data.europa.eu/api/hub/store/data/ted-contract-award-notices-2023.zip` *(downloaded via HTTP `GET`, not `HEAD`)*
- **Schema:** [`eu_ted_schema.toml`](eu_ted_schema.toml)
- **ETL script:** [`build_eu_ted.py`](build_eu_ted.py)
- **License:** European Commission Reuse Notice (**Decision 2011/833/EU**).

### Modeling Highlights

- **4 Labels:** `Buyer` (`penalized = true`), `Supplier`, `Sector` (CPV code, `penalized = true`), `Region` (NUTS code, `penalized = true`).
- **Value-Weighted Procurement Edges:** `AWARDED_TO` (`Buyer -> Supplier`) sets an explicit per-edge weight derived from aggregated EUR award volume: `w = clamp(3.5 / (1 + 0.35 * log10(1 + total_eur)), 0.25, 3.5)`. Higher-value contract flows produce lower traversal costs.
- **Consortia & Context:** Joint-award rows (`---`-delimited winners) emit undirected `CO_AWARDED` edges between co-winners; buyers and suppliers link to `Sector` (`IN_SECTOR`) and `Region` (`IN_REGION`) capped by `mass_limits`.

### Build Command

```bash
python3 scripts/datasets/build_eu_ted.py \
  --rgraph ./target/release/rgraph \
  --out-dir ./r2_ready/eu-ted-2023

# Quick local smoke build (note: --max-rows is supported only by build_eu_ted.py)
python3 scripts/datasets/build_eu_ted.py \
  --rgraph ./target/release/rgraph \
  --out-dir ./r2_ready/eu-ted-smoke \
  --max-rows 25000
```

---

## 3. Cloudflare R2 / S3 Bucket Layout, Upload & `rgraphd` Live Sync

Recommended public (read-only) bucket structure (`https://datasets.example.com/rgraph/`):

```text
rgraph/
  icij-offshore-leaks/
    latest/
      icij-offshore-leaks.rgraph.gz
      icij-offshore-leaks.rgraph.gz.sha256
      icij-offshore-leaks.rgraph.sha256
      NOTICE.txt
      curated-queries.json
      manifest.json
  eu-ted-2023/
    latest/
      eu-ted-2023.rgraph.gz
      eu-ted-2023.rgraph.gz.sha256
      eu-ted-2023.rgraph.sha256
      NOTICE.txt
      manifest.json
```

### Upload with `rclone` or AWS CLI (S3-Compatible R2 Endpoint)

```bash
# Option A: AWS CLI pointed at Cloudflare R2 S3 endpoint
aws s3 sync ./r2_ready/icij-offshore-leaks/ \
  s3://<bucket>/rgraph/icij-offshore-leaks/latest/ \
  --endpoint-url "https://<account_id>.r2.cloudflarestorage.com" \
  --exclude "*.rgraph"

# Option B: rclone (configured remote `r2`)
rclone sync ./r2_ready/icij-offshore-leaks/ \
  r2:<bucket>/rgraph/icij-offshore-leaks/latest/ \
  --exclude "*.rgraph"
```

*(Omit `--exclude "*.rgraph"` if you also want to host the uncompressed snapshot for direct range-read / HTTP streaming clients.)*

### Auto-Sync Directly with `rgraphd --manifest-url`

`rgraphd` natively consumes the `manifest.json` files emitted by `build_icij.py` and `build_eu_ted.py` for zero-downtime verified updates (SHA-256 + gzip decompression + `RGRAPH01` checksum verification + atomic hot-swap):

```bash
./target/release/rgraphd \
  --snapshot ./data/icij.rgraph \
  --manifest-url "https://<public-r2-domain>/rgraph/icij-offshore-leaks/latest/manifest.json" \
  --sync-interval-secs 300 \
  --allow-anonymous
```

See [`docs/service.md`](../../docs/service.md#r2--s3-manifestjson-sync-puller-adminsync) for per-dataset `[graphs.*]` sync configuration and SSRF / `file://` security controls.

### Fetch & Verify Manually on Any Host

Linux / macOS:

```bash
./scripts/fetch-dataset.sh \
  --url "https://<public-r2-domain>/rgraph/icij-offshore-leaks/latest/icij-offshore-leaks.rgraph.gz" \
  --sha256 "<expected-sha256>" \
  --out ./data/graph.rgraph
```

Windows (PowerShell):

```powershell
.\scripts\fetch-dataset.ps1 `
  -Url "https://<public-r2-domain>/rgraph/icij-offshore-leaks/latest/icij-offshore-leaks.rgraph.gz" `
  -Sha256 "<expected-sha256>" `
  -Out .\data\graph.rgraph
```

Or launch `rgraphd` in Docker directly against an R2/S3 URL:

```bash
RGRAPH_SNAPSHOT_URL="https://<public-r2-domain>/rgraph/icij-offshore-leaks/latest/icij-offshore-leaks.rgraph.gz" \
RGRAPH_SNAPSHOT_SHA256="<expected-sha256>" \
docker compose up --build
```
