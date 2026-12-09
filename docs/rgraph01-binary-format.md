# RGRAPH01 Binary Format

`RGRAPH01` packs an entire queryable snapshot into one little-endian binary file mapped via `mmap` (or held in an `Arc<[u8]>` / `Vec<u8>` buffer for `wasm32`, FFI, and Python `from_bytes`).

## File Envelope

```text
[0..8]      magic = b"RGRAPH01"
[8..12]     format_version = 1 (u32 LE)
[12..16]    flags (u32 LE):
              low  16 bits = INCOMPAT_FLAGS_MASK:
                bit 0  = INCOMPAT_FLAG_COMPRESSED_CSR (StreamVByte-4 + RLE CSR; unknown bits rejected)
              high 16 bits = COMPAT_FLAGS_MASK:
                bit 16 = COMPAT_FLAG_SORTED_CSR       (rows sorted by (etype, adj))
                bit 17 = COMPAT_FLAG_CHECKSUM_CRC32C  (CRC32C instead of FNV-1a-64)
[16..20]    node_count (u32 LE)
[20..28]    edge_count (u64 LE)
[28..36]    created_at (i64 LE, Unix seconds)
[36..40]    section_count (u32 LE, max 256)
[40..44]    dataset_len (u32 LE)
[44..44+d]  dataset UTF-8 string
[pad to 8]
[directory] section_count * 40-byte entries:
              kind: u32, elem_size: u32, offset: u64, elem_len: u64,
              checksum: u64, section_flags: u64
[hdr_cksum] 8-byte u64 LE CRC32C or FNV-1a-64 over [0..directory_end]
[pad to 64]
[sections]  payloads written at 64-byte aligned offsets
```

## Header Checksum and Section Flags

- **Unconditional header verification**: `parse_header` always verifies the trailing 8-byte checksum covering `[0..directory_end]`, even when `verify = false` is passed. Modified offsets, counts, flags, or dataset labels fail immediately before any section is mapped.
- **Forward compatibility**: `SECTION_OPTIONAL = 1 << 0` in `section_flags` allows older readers to skip unrecognized optional sections. Unknown required sections (without `SECTION_OPTIONAL`) and duplicate `SectionKind` entries are rejected.
- **Checksums (`hash.rs`)**: writers default to Castagnoli CRC32C (`12.00 GiB/s` with runtime SSE4.2 dispatch on `x86_64`, slice-by-8 fallback on ARM64 and `wasm32`). Optional `FNV-1a-64` remains supported.

## Hot vs. Cold Sections

### Hot Sections (Prefaulted on `Snapshot::warm()`)

`Graph::prefault()` warms hot arrays sequentially per array across 4 parallel threads (splitting regions `>= 64 MiB` across chunks):

| Section | Type | Footprint | Notes |
|---|---|---:|---|
| `csr.off` | `u32` or `u64` | `(N + 1) * 4` B | Adaptive: widens to `u64` (`8 B/node`) when `2M > u32::MAX` (~4.29B arcs) |
| `csr.adj` | `u32` | `8 * M` B | Target `NodeId` (`2M` half-arcs) |
| `csr.etype` | `u8` | `2 * M` B | Bits `0..5`: edge type (`0..63`); bit `7`: `FORWARD` flag |
| `node.label` | `u8` | `N` B | Label ID (`0` = `Unknown`, `1..=255` named) |
| `node.penalty` | Optional `f32` | `4 * N` B (or `0` B) | Precomputed logarithmic degree penalty; omitted (`elem_len == 0`) when `alpha == 0.0` |
| Optional `node.deg` | `u32` | `4 * N` B | Omitted (`0 B`) unless explicit degree overrides exist or compressed CSR omits `csr.off` (`2M > 4.29B`) |
| Compressed `CsrCompOff` (`36`) + `CsrCompData` (`37`) | `u32`/`u64` + `u8` | `~2.6–2.8 B/arc` | StreamVByte-4 + LEB128 delta coding with `(etype, dir)` RLE and 256-arc hub skip tables (`-36%` hot RAM on web graphs) |
| Optional `csr.arc_weights` | `f32` | `8 * M` B | Explicit per-edge weights (`NaN` uses schema weight) |
| `CsrArcTimestamps` (`29`) | `i64` | `16 * M` B | Built-in hot timestamps (`i64::MIN` = missing) |
| `CsrArcAmounts` (`30`) | `f64` | `16 * M` B | Built-in hot amounts (`f64::NAN` = missing) |
| `NodeHotCodes` (`31`) | `u32` | `4 * N` B | Built-in category/jurisdiction codes (`0` = unset) |
| `NodeHotScores` (`32`) | `f32` | `4 * N` B | Built-in node risk/relevance scores (`f32::NAN` = unset) |
| `HotColManifest` (`33`) + `HotColData` (`34`) | Typed | `elem * len` | Extensible named columns (`HotColScope::{Node, Arc}`, `HotColType::{I64, U32, F32, F64}`) |

Base hot footprint without optional weights or hot columns is **`9 * N + 10 * M` bytes** (or `13 * N + 10 * M` with explicit `node.deg`).

### Cold Sections (`MADV_RANDOM`, Demand-Paged)

Cold sections are advised `MADV_RANDOM` on Unix during `Snapshot::warm()` and fault only when resolving keys or hydrating attributes:

- Embedded `Schema` (labels, edge types, weights, profiles)
- UTF-8 node keys + sorted `(fnv1a_64(key), node_id)` lookup index
- UTF-8 display names + offset table
- Deduplicated string-dictionary `NodeAttrs` and orientation-aware `EdgeAttrs`
- Optional `LabelIndex` (`35`): zero-copy 16-bit Roaring-style Array, Bitset, and Run containers (`owned_bytes() == 0` when mapped) accelerating label-filtered `top_degree_nodes` and `search_nodes`
- Optional `KeyRadixIndex` (`38`): 4 KiB page-fence table (`u64` every 512 entries in `keys.hashes`, `3.73 MiB` for 250.6M nodes) bounding cold key resolution to `<= 1` NVMe page I/O
- Optional `GraphStats` (`41`): 16-byte section persisting `min_explicit_weight` for `< 1 ms` `VerifyMode::HeaderOnly` opens

Section `28` (`MetadataJson`) is reserved as an optional UTF-8 slot: if an external file includes it, verified open checks UTF-8 validity, though `rgraph` writers do not emit it.

## Verification, Atomic Writes, and `refresh`

- **Verification modes (`OpenOptions` / `VerifyMode`)**:
  - `VerifyMode::Full` (`open_snapshot_verified(..., true)` / `rgraph inspect --verify`): checks magic, version, incompatible flags, alignment, parallel CRC32C / FNV-1a-64 checksums, and all structural invariants.
  - `VerifyMode::Structural` (default `open_snapshot`): verifies header/directory checksum and structural safety invariants without hashing payloads.
  - `VerifyMode::HeaderOnly` (`--trusted-open` / `trusted_open = true`): verifies header/directory checksum, bounds, alignment, schema, and index directories in `O(1)` (`< 1 ms`, zero data pages faulted) for pre-verified snapshots.
- **Atomic writes**: writers write to a sibling `.tmp` file, flush and `sync_all()`, atomically rename into place, and remove `.tmp` on error.
- **Incremental `refresh_snapshot_edges`**: clones untouched cold sections in `O(1)` (`Region<T>::clone` via `Arc::clone`), preserves node IDs, keys, names, explicit degrees, hot node columns, and `NodeAttrs`, and replaces edges and cold `EdgeAttrs` for selected edge types. Untouched edge types retain their built-in hot edge columns; newly replaced edges receive missing sentinels (`i64::MIN`, `f64::NAN`) in built-in hot edge columns (all columns remain available in cold `EdgeAttrs`).
