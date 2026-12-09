/*
 * rgraph C-ABI header (ABI version 1).
 *
 * Flat, callback-free interface designed for C/C++, Go (purego / syscall.NewLazyDLL),
 * and any dynamic FFI loader.
 *
 * Memory & Ownership:
 *   - Every non-NULL `char *` returned by an `rgraph_*_json` function is a UTF-8 JSON
 *     string allocated by Rust and MUST be freed with `rgraph_free_string()`.
 *   - Every non-NULL `RgraphSnapshot *`, `RgraphSearcher *`, or `RgraphCancelToken *`
 *     MUST be freed with its matching `rgraph_*_close` / `rgraph_*_free` function.
 *   - `rgraph_last_error()` returns a BORROWED thread-local pointer; callers MUST NOT
 *     free it with `rgraph_free_string()`.
 *
 * Thread-Safety Contracts:
 *   - `RgraphSnapshot`: Safe for concurrent read-only queries AND concurrent CDC delta
 *     operations (`rgraph_snapshot_delta_*`) across OS threads (internally synchronized
 *     via an `RwLock<Arc<DeltaOverlay>>`). Callers MUST ensure no thread is using the
 *     snapshot before calling `rgraph_snapshot_close()`.
 *   - `RgraphSearcher`: NOT thread-safe. Owns mutable per-query scratch/arena buffers and
 *     MUST NOT be shared concurrently across threads. Allocate one per worker thread or
 *     check out exclusively from a pool.
 *   - `RgraphCancelToken`: `rgraph_cancel_trigger()` is lock-free (`AtomicBool`) and safe
 *     to call from any thread while a query using the token is in flight. Callers MUST NOT
 *     call `rgraph_cancel_free()` until all queries referencing the token have returned.
 */

#ifndef RGRAPH_H
#define RGRAPH_H

#include <stddef.h>
#include <stdint.h>

#ifndef RGRAPH_WARN_UNUSED
#if defined(__GNUC__) || defined(__clang__)
#define RGRAPH_WARN_UNUSED __attribute__((warn_unused_result))
#elif defined(_MSC_VER)
#include <sal.h>
#define RGRAPH_WARN_UNUSED _Check_return_
#else
#define RGRAPH_WARN_UNUSED
#endif
#endif

#ifdef __cplusplus
extern "C" {
#endif

#define RGRAPH_ABI_VERSION 1u

#define RGRAPH_VERIFY_STRUCTURAL 0u
#define RGRAPH_VERIFY_FULL 1u
#define RGRAPH_VERIFY_HEADER_ONLY 2u

/*
 * Typed verification-mode enum mirroring RGRAPH_VERIFY_* constants.
 * Pass cast to `uint8_t` into `rgraph_snapshot_open_with_mode()` to preserve C-ABI v1 layout.
 */
typedef enum RgraphVerifyMode {
    RGRAPH_VERIFY_MODE_STRUCTURAL = 0,
    RGRAPH_VERIFY_MODE_FULL = 1,
    RGRAPH_VERIFY_MODE_HEADER_ONLY = 2
} RgraphVerifyMode;

typedef struct RgraphSnapshot RgraphSnapshot;
typedef struct RgraphSearcher RgraphSearcher;
typedef struct RgraphCancelToken RgraphCancelToken;

/* ABI & Error Handling */
uint32_t rgraph_abi_version(void);
/*
 * Return the last UTF-8 error message recorded on the calling OS thread, or NULL if none.
 * The returned pointer is a borrowed thread-local pointer valid until the next `rgraph_*`
 * call on the same OS thread. Callers MUST NOT pass this pointer to `rgraph_free_string()`.
 */
const char *rgraph_last_error(void);
/* Free a UTF-8 JSON string returned by any `rgraph_*_json` function. No-op on NULL. */
void rgraph_free_string(char *ptr);

/* Snapshot Lifecycle */
RGRAPH_WARN_UNUSED RgraphSnapshot *rgraph_snapshot_open(const char *path, uint8_t verify);
/*
 * Open an RGRAPH01 snapshot file with an explicit verification mode (RgraphVerifyMode / RGRAPH_VERIFY_*):
 *   0 = Structural (default), 1 = Full (checksums + structural), 2 = HeaderOnly (<1ms trusted open).
 * Returns NULL on error (see `rgraph_last_error()`).
 */
RGRAPH_WARN_UNUSED RgraphSnapshot *rgraph_snapshot_open_with_mode(const char *path, uint8_t verify_mode);
RGRAPH_WARN_UNUSED RgraphSnapshot *rgraph_snapshot_open_bytes(const uint8_t *data, size_t len, uint8_t verify);
void rgraph_snapshot_warm(const RgraphSnapshot *snap);
/*
 * Hybrid NVMe/RAM warmup: advise random access on large CSR sections and prefault only tiny
 * index metadata (KeyRadixIndex + LabelIndex headers).
 */
void rgraph_snapshot_warm_hybrid(const RgraphSnapshot *snap);
void rgraph_snapshot_close(RgraphSnapshot *snap);
uint32_t rgraph_snapshot_node_count(const RgraphSnapshot *snap);
uint64_t rgraph_snapshot_edge_count(const RgraphSnapshot *snap);

/* Metadata & Node Lookup */
RGRAPH_WARN_UNUSED char *rgraph_snapshot_info_json(const RgraphSnapshot *snap);
RGRAPH_WARN_UNUSED char *rgraph_snapshot_schema_json(const RgraphSnapshot *snap);
/*
 * Resolve "Label:key", a raw key, or "#id" to a dense NodeId (>= 0), or -1 if not found or on error.
 * Because -1 is ambiguous between "not found" and an error (e.g. NULL pointer or invalid UTF-8),
 * callers MUST inspect `rgraph_last_error()`: NULL means "not found", non-NULL means error.
 */
int64_t rgraph_snapshot_resolve_ref(const RgraphSnapshot *snap, const char *spec);
RGRAPH_WARN_UNUSED char *rgraph_snapshot_node_json(const RgraphSnapshot *snap, uint32_t node_id, uint8_t include_attrs);
/*
 * Case-insensitive substring search over node keys and display names, returning a JSON array.
 * Nullable parameters: `query` (NULL or "" matches all / top-degree), `label` (NULL or "" disables
 * label filtering), and `cancel` (NULL disables cooperative cancellation).
 */
RGRAPH_WARN_UNUSED char *rgraph_snapshot_search_nodes_json(
    const RgraphSnapshot *snap,
    const char *query,
    const char *label,
    uint32_t limit,
    uint8_t sort_by_degree,
    uint8_t include_attrs,
    const RgraphCancelToken *cancel
);

/*
 * CDC Delta Overlay (thread-safe transactional overlay on RgraphSnapshot).
 *
 * `rgraph_snapshot_delta_apply_json`: `delta_json` is a non-NULL UTF-8 JSON object accepting
 * optional keys `addEdges` (`[{from, to, edgeType, weight?, timestamp?, amount?}]`),
 * `deleteEdges` (`[{from, to, edgeType}]`), and `patchNodes` (`[{node, attrs}]`).
 * Applies atomically and returns allocated DeltaStats JSON (free with `rgraph_free_string()`),
 * or returns NULL on validation/capacity error without modifying the overlay.
 *
 * `rgraph_snapshot_delta_stats_json`: Returns allocated DeltaStats JSON, or NULL on error.
 *
 * `rgraph_snapshot_delta_clear`: Removes all delta edges, tombstones, and node attribute patches.
 * Returns 0 on success or -1 on error (see `rgraph_last_error()`).
 */
RGRAPH_WARN_UNUSED char *rgraph_snapshot_delta_apply_json(const RgraphSnapshot *snap, const char *delta_json);
RGRAPH_WARN_UNUSED char *rgraph_snapshot_delta_stats_json(const RgraphSnapshot *snap);
int32_t rgraph_snapshot_delta_clear(const RgraphSnapshot *snap);

/* Searcher Arena & Cooperative Cancellation */
RGRAPH_WARN_UNUSED RgraphSearcher *rgraph_searcher_new(uint32_t node_count);
void rgraph_searcher_free(RgraphSearcher *searcher);
/* Control whether sc may spill from its sparse table into paged dense storage (allow != 0). */
void rgraph_searcher_set_allow_dense_spill(RgraphSearcher *sc, uint8_t allow);
/* Override the sparse table slot ceiling on sc (<16 disables sparse; >=16 rounded down to power of 2). */
void rgraph_searcher_set_sparse_max_cap(RgraphSearcher *sc, size_t cap);
/* Bound total paged dense arena memory (page_dir + page_pool) on sc in bytes. */
void rgraph_searcher_set_max_dense_bytes(RgraphSearcher *sc, size_t max_bytes);
/* Reset transient state, free paged dense allocations, and trim scratch buffers on sc. */
void rgraph_searcher_release(RgraphSearcher *sc);
/* Return current resident heap bytes held by sc (0 if sc is NULL). */
size_t rgraph_searcher_resident_bytes(const RgraphSearcher *sc);

RGRAPH_WARN_UNUSED RgraphCancelToken *rgraph_cancel_new(void);
/* Lock-free cancellation trigger; safe to invoke from any thread while a query is running. */
void rgraph_cancel_trigger(const RgraphCancelToken *cancel);
void rgraph_cancel_free(RgraphCancelToken *cancel);

/*
 * Graph Queries (nullable parameters: `opts_json` may be NULL or "" for defaults; `cancel` may be NULL).
 * All functions below return an allocated UTF-8 JSON string (MUST be freed with `rgraph_free_string()`)
 * or NULL on error (see `rgraph_last_error()`).
 * Supported opts_json keys: profile, direction (undirected|outgoing|incoming|schema|schema_reverse),
 * maxHops, minHops, costCap, limit, maxCandidates, budget, usePotential, includeAttrs,
 * hubThreshold (or hubDegree), allowedTypes, edgeTypes (string[]), allowedLabels (string[]),
 * excludeLabels (string[]), minSeeds, alpha, eps, maxPushes,
 * minTs, maxTs, minAmount, maxAmount, allowedNodeCodes (u32[]), minNodeScore, maxNodeScore,
 * predicate ({..., named: [{name, scope, type, min, max, in}]}), namedPredicates,
 * temporal ({monotonic, minTs, maxTs, minGap, maxGap}) or flat monotonic/minGap/maxGap,
 * hopTemplate ("TYPE:Label,..." or [{edgeTypes, targetLabels}]).
 */
RGRAPH_WARN_UNUSED char *rgraph_pair_json(
    const RgraphSnapshot *snap,
    RgraphSearcher *searcher,
    uint32_t source,
    uint32_t target,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

RGRAPH_WARN_UNUSED char *rgraph_yens_json(
    const RgraphSnapshot *snap,
    RgraphSearcher *searcher,
    uint32_t source,
    uint32_t target,
    uint32_t k,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

RGRAPH_WARN_UNUSED char *rgraph_shortest_json(
    const RgraphSnapshot *snap,
    uint32_t source,
    uint32_t target,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

RGRAPH_WARN_UNUSED char *rgraph_pattern_json(
    const RgraphSnapshot *snap,
    uint32_t source,
    uint32_t target,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

RGRAPH_WARN_UNUSED char *rgraph_expand_json(
    const RgraphSnapshot *snap,
    uint32_t source,
    uint8_t depth,
    uint32_t limit,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

RGRAPH_WARN_UNUSED char *rgraph_reach_json(
    const RgraphSnapshot *snap,
    RgraphSearcher *searcher,
    uint32_t source,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

RGRAPH_WARN_UNUSED char *rgraph_meet_json(
    const RgraphSnapshot *snap,
    RgraphSearcher *searcher,
    const uint32_t *seeds,
    size_t seed_len,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

RGRAPH_WARN_UNUSED char *rgraph_cycles_json(
    const RgraphSnapshot *snap,
    uint32_t seed,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

RGRAPH_WARN_UNUSED char *rgraph_ppr_json(
    const RgraphSnapshot *snap,
    const uint32_t *seeds,
    size_t seed_len,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

RGRAPH_WARN_UNUSED char *rgraph_components_json(
    const RgraphSnapshot *snap,
    uint32_t top,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

#ifdef __cplusplus
}
#endif

#endif /* RGRAPH_H */
