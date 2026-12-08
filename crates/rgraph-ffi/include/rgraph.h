/*
 * rgraph C-ABI header (ABI version 1).
 *
 * Flat, callback-free interface designed for C/C++, Go (purego / syscall.NewLazyDLL),
 * and any dynamic FFI loader. All returned char* strings are UTF-8 JSON allocated by
 * Rust and MUST be freed via rgraph_free_string().
 */

#ifndef RGRAPH_H
#define RGRAPH_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define RGRAPH_ABI_VERSION 1u

#define RGRAPH_VERIFY_STRUCTURAL 0u
#define RGRAPH_VERIFY_FULL 1u
#define RGRAPH_VERIFY_HEADER_ONLY 2u

typedef struct RgraphSnapshot RgraphSnapshot;
typedef struct RgraphSearcher RgraphSearcher;
typedef struct RgraphCancelToken RgraphCancelToken;

/* ABI & Error Handling */
uint32_t rgraph_abi_version(void);
const char *rgraph_last_error(void);
void rgraph_free_string(char *ptr);

/* Snapshot Lifecycle */
RgraphSnapshot *rgraph_snapshot_open(const char *path, uint8_t verify);
/*
 * Open an RGRAPH01 snapshot file with an explicit verification mode:
 *   0 = Structural (default), 1 = Full (checksums + structural), 2 = HeaderOnly (<1ms trusted open).
 */
RgraphSnapshot *rgraph_snapshot_open_with_mode(const char *path, uint8_t verify_mode);
RgraphSnapshot *rgraph_snapshot_open_bytes(const uint8_t *data, size_t len, uint8_t verify);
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
char *rgraph_snapshot_info_json(const RgraphSnapshot *snap);
char *rgraph_snapshot_schema_json(const RgraphSnapshot *snap);
int64_t rgraph_snapshot_resolve_ref(const RgraphSnapshot *snap, const char *spec);
char *rgraph_snapshot_node_json(const RgraphSnapshot *snap, uint32_t node_id, uint8_t include_attrs);
char *rgraph_snapshot_search_nodes_json(
    const RgraphSnapshot *snap,
    const char *query,
    const char *label,
    uint32_t limit,
    uint8_t sort_by_degree,
    uint8_t include_attrs,
    const RgraphCancelToken *cancel
);

/* CDC Delta Overlay (thread-safe transactional overlay on RgraphSnapshot) */
char *rgraph_snapshot_delta_apply_json(const RgraphSnapshot *snap, const char *delta_json);
char *rgraph_snapshot_delta_stats_json(const RgraphSnapshot *snap);
int32_t rgraph_snapshot_delta_clear(const RgraphSnapshot *snap);

/* Searcher Arena & Cooperative Cancellation */
RgraphSearcher *rgraph_searcher_new(uint32_t node_count);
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

RgraphCancelToken *rgraph_cancel_new(void);
void rgraph_cancel_trigger(const RgraphCancelToken *cancel);
void rgraph_cancel_free(RgraphCancelToken *cancel);

/*
 * Graph Queries (opts_json is nullable UTF-8 JSON; cancel is nullable).
 * Supported opts_json keys: profile, direction (undirected|outgoing|incoming|schema|schema_reverse),
 * maxHops, minHops, costCap, limit, maxCandidates, budget, usePotential, includeAttrs,
 * hubThreshold (or hubDegree), allowedTypes, edgeTypes (string[]), allowedLabels (string[]),
 * excludeLabels (string[]), minSeeds, alpha, eps, maxPushes,
 * minTs, maxTs, minAmount, maxAmount, allowedNodeCodes (u32[]), minNodeScore, maxNodeScore,
 * predicate ({..., named: [{name, scope, type, min, max, in}]}), namedPredicates,
 * temporal ({monotonic, minTs, maxTs, minGap, maxGap}) or flat monotonic/minGap/maxGap,
 * hopTemplate ("TYPE:Label,..." or [{edgeTypes, targetLabels}]).
 */
char *rgraph_pair_json(
    const RgraphSnapshot *snap,
    RgraphSearcher *searcher,
    uint32_t source,
    uint32_t target,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

char *rgraph_yens_json(
    const RgraphSnapshot *snap,
    RgraphSearcher *searcher,
    uint32_t source,
    uint32_t target,
    uint32_t k,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

char *rgraph_shortest_json(
    const RgraphSnapshot *snap,
    uint32_t source,
    uint32_t target,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

char *rgraph_pattern_json(
    const RgraphSnapshot *snap,
    uint32_t source,
    uint32_t target,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

char *rgraph_expand_json(
    const RgraphSnapshot *snap,
    uint32_t source,
    uint8_t depth,
    uint32_t limit,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

char *rgraph_reach_json(
    const RgraphSnapshot *snap,
    RgraphSearcher *searcher,
    uint32_t source,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

char *rgraph_meet_json(
    const RgraphSnapshot *snap,
    RgraphSearcher *searcher,
    const uint32_t *seeds,
    size_t seed_len,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

char *rgraph_cycles_json(
    const RgraphSnapshot *snap,
    uint32_t seed,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

char *rgraph_ppr_json(
    const RgraphSnapshot *snap,
    const uint32_t *seeds,
    size_t seed_len,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

char *rgraph_components_json(
    const RgraphSnapshot *snap,
    uint32_t top,
    const char *opts_json,
    const RgraphCancelToken *cancel
);

#ifdef __cplusplus
}
#endif

#endif /* RGRAPH_H */
