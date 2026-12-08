# Open Dataset ETL Pipelines and R2/S3 Bundles

Stdlib-only Python 3 ETL scripts and declarative schemas for building verified `RGRAPH01` snapshots ready to host on Cloudflare R2 or Amazon S3.

> **Repository policy:** Do not commit raw upstream archives or `.rgraph` binaries into Git. Write build outputs to an untracked directory such as `./r2_ready/` or `/tmp/r2_ready/` and upload to object storage.

---

## 1. ICIJ Offshore Leaks (`icij-offshore-leaks`)

- **Upstream**: `https://offshoreleaks-data.icij.org/offshoreleaks/csv/full-oldb.LATEST.zip`
- **Scale**: ~2.02M nodes, ~2.90M collapsed edges (Panama, Paradise, Pandora, Offshore, and Bahamas Leaks)
- **Schema**: [`icij_schema.toml`](icij_schema.toml)
- **ETL script**: [`build_icij.py`](build_icij.py)
- **License**: **ODbL v1.0** (database) and **CC BY-SA 3.0** (contents). Public redistributions must include the generated `NOTICE.txt` (attribution, ShareAlike terms, and ICIJ's disclaimer).

### Schema and Transform Details

1. **5 labels**: `Entity`, `Officer`, `Intermediary` (`penalized = true`), `Address` (`penalized = true`), `Other`.
2. **Dual-role deduplication**: ~1,139 `node_id` values appear in both `nodes-intermediaries.csv` and `nodes-officers.csv`. `build_icij.py` emits `Intermediary` rows first and drops colliding `Officer` rows so those hubs keep `penalized = true`.
3. **`mass_limits` orientation flip**: `rgraph` checks `mass_limits` on the destination endpoint of each stored edge. Raw `intermediary_of` edges (`Intermediary -> Entity`) are flipped to `HAS_INTERMEDIARY` (`Entity -> Intermediary`), letting `mass_limits = { REGISTERED_ADDRESS = 30, HAS_INTERMEDIARY = 50 }` cap mega-agents and virtual-office hubs.
4. **13 edge types and parallel collapse**: 14 raw `rel_type` strings map to 7 directed (`UBO_OF`, `SHAREHOLDER_OF`, `DIRECTOR_OF`, `OFFICER_OF`, `UNDERLYING`, `HAS_INTERMEDIARY`, `REGISTERED_ADDRESS`) and 6 undirected (`SAME_ID_AS`, `SAME_AS`, `SAME_COMPANY_AS`, `SAME_NAME_AS`, `CONNECTED_TO`, `SIMILAR`) types. Parallel `(u, v)` edges keep the lowest-weight edge type and aggregate raw `link` strings into `; `-joined `roles`.
5. **Corporate flagship IDs**: curated corporate entities are assigned dense IDs `#0` (`Entity:82007599`, *Sturgeon Central Asia Balanced Fund Ltd.*) through `#5` (`Entity:82005612`, *Meridian Capital Limited*). Every entry in `curated-queries.json` is corporate-to-corporate.

### Build

```bash
python3 scripts/datasets/build_icij.py \
  --rgraph ./target/release/rgraph \
  --out-dir ./r2_ready/icij-offshore-leaks
```

Reuse a local zip archive:

```bash
python3 scripts/datasets/build_icij.py \
  --input-zip ./full-oldb.LATEST.zip \
  --rgraph ./target/release/rgraph \
  --out-dir ./r2_ready/icij-offshore-leaks
```

---

## 2. EU TED 2023 Contract Award Notices (`eu-ted-2023`)

- **Upstream**: `https://data.europa.eu/api/hub/store/data/ted-contract-award-notices-2023.zip` (fetched via HTTP `GET`, not `HEAD`)
- **Schema**: [`eu_ted_schema.toml`](eu_ted_schema.toml)
- **ETL script**: [`build_eu_ted.py`](build_eu_ted.py)
- **License**: European Commission Reuse Notice (**Decision 2011/833/EU**).

### Schema and Transform Details

- **4 labels**: `Buyer` (`penalized = true`), `Supplier`, `Sector` (CPV code, `penalized = true`), `Region` (NUTS code, `penalized = true`).
- **EUR-weighted procurement edges**: `AWARDED_TO` (`Buyer -> Supplier`) assigns an explicit edge weight derived from aggregated EUR volume: `w = clamp(3.5 / (1 + 0.35 * log10(1 + total_eur)), 0.25, 3.5)` (falling back to `2.0` if `total_eur <= 0`). Larger awards yield lower traversal costs.
- **Consortia and context**: multi-winner rows (`---`-delimited) emit undirected `CO_AWARDED` edges between co-winners; buyers and suppliers link to `Sector` (`IN_SECTOR`) and `Region` (`IN_REGION`) capped by `mass_limits`.

### Build

```bash
python3 scripts/datasets/build_eu_ted.py \
  --rgraph ./target/release/rgraph \
  --out-dir ./r2_ready/eu-ted-2023

# Local smoke build (--max-rows is supported by build_eu_ted.py only)
python3 scripts/datasets/build_eu_ted.py \
  --rgraph ./target/release/rgraph \
  --out-dir ./r2_ready/eu-ted-smoke \
  --max-rows 25000
```

---

## 3. Cloudflare R2 Distribution (`data.unbatch.dev`)

Public read-only bucket layout at `https://data.unbatch.dev/rgraph/`:

```text
rgraph/
  cc-2026-domain/
    latest/
      cc-2026-domain.rgraph.gz          # 10.95 GiB (145.6M nodes / 3.33B CSR arcs)
      cc-2026-domain.rgraph.gz.sha256
      cc-2026-domain.rgraph.sha256
      NOTICE.txt
      manifest.json
```

### Live Sync with `rgraphd`

`rgraphd` consumes `manifest.json` directly (verifying SHA-256, decompressing gzip under size caps, checking `RGRAPH01` checksums, and hot-swapping atomically):

```bash
./target/release/rgraphd \
  --snapshot ./data/cc-2026-domain.rgraph \
  --manifest-url "https://data.unbatch.dev/rgraph/cc-2026-domain/latest/manifest.json" \
  --sync-interval-secs 3600 \
  --allow-anonymous
```

See [`docs/service.md`](../../docs/service.md#r2--s3-manifestjson-sync-puller-adminsync) for per-dataset `[graphs.*]` sync configuration and SSRF/redirect controls.

### Manual Fetch and Verify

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

Docker Compose against the hosted R2 snapshot:

```bash
RGRAPH_SNAPSHOT_URL="https://data.unbatch.dev/rgraph/cc-2026-domain/latest/cc-2026-domain.rgraph.gz" \
RGRAPH_SNAPSHOT_SHA256="1c75f4556fcd6e46178326be32e6ecb64ae83c321b23230050b3293d626f6b51" \
docker compose up --build
```

### Upload Custom Bundles to R2

```bash
# AWS CLI against Cloudflare R2 S3 endpoint
aws s3 sync ./r2_ready/icij-offshore-leaks/ \
  s3://<bucket>/rgraph/icij-offshore-leaks/latest/ \
  --endpoint-url "https://<account_id>.r2.cloudflarestorage.com" \
  --exclude "*.rgraph"

# rclone (configured remote `r2`)
rclone sync ./r2_ready/icij-offshore-leaks/ \
  r2:<bucket>/rgraph/icij-offshore-leaks/latest/ \
  --exclude "*.rgraph"
```

Omit `--exclude "*.rgraph"` if you also want to serve the uncompressed file directly.
