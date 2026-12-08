//go:build unix && cgo

package rgraph

/*
#cgo linux LDFLAGS: -ldl
#include <dlfcn.h>
#include <stdint.h>
#include <stdlib.h>

typedef uint32_t (*fn_abi_version_t)(void);
typedef const char *(*fn_last_error_t)(void);
typedef void (*fn_free_string_t)(char *);
typedef void *(*fn_snapshot_open_t)(const char *, uint8_t);
typedef void *(*fn_snapshot_open_with_mode_t)(const char *, uint8_t);
typedef void *(*fn_snapshot_open_bytes_t)(const uint8_t *, size_t, uint8_t);
typedef void (*fn_snapshot_warm_t)(const void *);
typedef void (*fn_snapshot_warm_hybrid_t)(const void *);
typedef void (*fn_snapshot_close_t)(void *);
typedef uint32_t (*fn_snapshot_node_count_t)(const void *);
typedef uint64_t (*fn_snapshot_edge_count_t)(const void *);
typedef char *(*fn_snapshot_info_t)(const void *);
typedef char *(*fn_snapshot_schema_t)(const void *);
typedef int64_t (*fn_snapshot_resolve_t)(const void *, const char *);
typedef char *(*fn_snapshot_node_t)(const void *, uint32_t, uint8_t);
typedef char *(*fn_snapshot_search_t)(const void *, const char *, const char *, uint32_t, uint8_t, uint8_t, const void *);
typedef char *(*fn_delta_apply_t)(const void *, const char *);
typedef char *(*fn_delta_stats_t)(const void *);
typedef int32_t (*fn_delta_clear_t)(const void *);
typedef void *(*fn_searcher_new_t)(uint32_t);
typedef void (*fn_searcher_free_t)(void *);
typedef void (*fn_searcher_set_allow_dense_spill_t)(void *, uint8_t);
typedef void (*fn_searcher_set_sparse_max_cap_t)(void *, size_t);
typedef void (*fn_searcher_set_max_dense_bytes_t)(void *, size_t);
typedef void (*fn_searcher_release_t)(void *);
typedef size_t (*fn_searcher_resident_bytes_t)(const void *);
typedef void *(*fn_cancel_new_t)(void);
typedef void (*fn_cancel_trigger_t)(const void *);
typedef void (*fn_cancel_free_t)(void *);
typedef char *(*fn_pair_t)(const void *, void *, uint32_t, uint32_t, const char *, const void *);
typedef char *(*fn_yens_t)(const void *, void *, uint32_t, uint32_t, uint32_t, const char *, const void *);
typedef char *(*fn_shortest_t)(const void *, uint32_t, uint32_t, const char *, const void *);
typedef char *(*fn_pattern_t)(const void *, uint32_t, uint32_t, const char *, const void *);
typedef char *(*fn_expand_t)(const void *, uint32_t, uint8_t, uint32_t, const char *, const void *);
typedef char *(*fn_reach_t)(const void *, void *, uint32_t, const char *, const void *);
typedef char *(*fn_meet_t)(const void *, void *, const uint32_t *, size_t, const char *, const void *);
typedef char *(*fn_cycles_t)(const void *, uint32_t, const char *, const void *);
typedef char *(*fn_ppr_t)(const void *, const uint32_t *, size_t, const char *, const void *);
typedef char *(*fn_components_t)(const void *, uint32_t, const char *, const void *);

static uint32_t call_abi_version(void *f) { return ((fn_abi_version_t)f)(); }
static const char *call_last_error(void *f) { return ((fn_last_error_t)f)(); }
static void call_free_string(void *f, char *p) { ((fn_free_string_t)f)(p); }
static uintptr_t call_snapshot_open(void *f, const char *p, uint8_t v) { return (uintptr_t)((fn_snapshot_open_t)f)(p, v); }
static uintptr_t call_snapshot_open_with_mode(void *f, const char *p, uint8_t m) { return (uintptr_t)((fn_snapshot_open_with_mode_t)f)(p, m); }
static uintptr_t call_snapshot_open_bytes(void *f, const uint8_t *d, size_t n, uint8_t v) { return (uintptr_t)((fn_snapshot_open_bytes_t)f)(d, n, v); }
static void call_snapshot_warm(void *f, uintptr_t s) { ((fn_snapshot_warm_t)f)((const void *)s); }
static void call_snapshot_warm_hybrid(void *f, uintptr_t s) { ((fn_snapshot_warm_hybrid_t)f)((const void *)s); }
static void call_snapshot_close(void *f, uintptr_t s) { ((fn_snapshot_close_t)f)((void *)s); }
static uint32_t call_snapshot_node_count(void *f, uintptr_t s) { return ((fn_snapshot_node_count_t)f)((const void *)s); }
static uint64_t call_snapshot_edge_count(void *f, uintptr_t s) { return ((fn_snapshot_edge_count_t)f)((const void *)s); }
static char *call_snapshot_info(void *f, uintptr_t s) { return ((fn_snapshot_info_t)f)((const void *)s); }
static char *call_snapshot_schema(void *f, uintptr_t s) { return ((fn_snapshot_schema_t)f)((const void *)s); }
static int64_t call_snapshot_resolve(void *f, uintptr_t s, const char *spec) { return ((fn_snapshot_resolve_t)f)((const void *)s, spec); }
static char *call_snapshot_node(void *f, uintptr_t s, uint32_t id, uint8_t a) { return ((fn_snapshot_node_t)f)((const void *)s, id, a); }
static char *call_snapshot_search(void *f, uintptr_t s, const char *q, const char *l, uint32_t lim, uint8_t sd, uint8_t a, uintptr_t c) {
    return ((fn_snapshot_search_t)f)((const void *)s, q, l, lim, sd, a, (const void *)c);
}
static char *call_delta_apply(void *f, uintptr_t s, const char *d) { return ((fn_delta_apply_t)f)((const void *)s, d); }
static char *call_delta_stats(void *f, uintptr_t s) { return ((fn_delta_stats_t)f)((const void *)s); }
static int32_t call_delta_clear(void *f, uintptr_t s) { return ((fn_delta_clear_t)f)((const void *)s); }
static uintptr_t call_searcher_new(void *f, uint32_t n) { return (uintptr_t)((fn_searcher_new_t)f)(n); }
static void call_searcher_free(void *f, uintptr_t sc) { ((fn_searcher_free_t)f)((void *)sc); }
static void call_searcher_set_allow_dense_spill(void *f, uintptr_t sc, uint8_t a) { ((fn_searcher_set_allow_dense_spill_t)f)((void *)sc, a); }
static void call_searcher_set_sparse_max_cap(void *f, uintptr_t sc, size_t c) { ((fn_searcher_set_sparse_max_cap_t)f)((void *)sc, c); }
static void call_searcher_set_max_dense_bytes(void *f, uintptr_t sc, size_t b) { ((fn_searcher_set_max_dense_bytes_t)f)((void *)sc, b); }
static void call_searcher_release(void *f, uintptr_t sc) { ((fn_searcher_release_t)f)((void *)sc); }
static size_t call_searcher_resident_bytes(void *f, uintptr_t sc) { return ((fn_searcher_resident_bytes_t)f)((const void *)sc); }
static uintptr_t call_cancel_new(void *f) { return (uintptr_t)((fn_cancel_new_t)f)(); }
static void call_cancel_trigger(void *f, uintptr_t c) { ((fn_cancel_trigger_t)f)((const void *)c); }
static void call_cancel_free(void *f, uintptr_t c) { ((fn_cancel_free_t)f)((void *)c); }
static char *call_pair(void *f, uintptr_t s, uintptr_t sc, uint32_t a, uint32_t b, const char *o, uintptr_t c) {
    return ((fn_pair_t)f)((const void *)s, (void *)sc, a, b, o, (const void *)c);
}
static char *call_yens(void *f, uintptr_t s, uintptr_t sc, uint32_t a, uint32_t b, uint32_t k, const char *o, uintptr_t c) {
    return ((fn_yens_t)f)((const void *)s, (void *)sc, a, b, k, o, (const void *)c);
}
static char *call_shortest(void *f, uintptr_t s, uint32_t a, uint32_t b, const char *o, uintptr_t c) {
    return ((fn_shortest_t)f)((const void *)s, a, b, o, (const void *)c);
}
static char *call_pattern(void *f, uintptr_t s, uint32_t a, uint32_t b, const char *o, uintptr_t c) {
    return ((fn_pattern_t)f)((const void *)s, a, b, o, (const void *)c);
}
static char *call_expand(void *f, uintptr_t s, uint32_t a, uint8_t d, uint32_t lim, const char *o, uintptr_t c) {
    return ((fn_expand_t)f)((const void *)s, a, d, lim, o, (const void *)c);
}
static char *call_reach(void *f, uintptr_t s, uintptr_t sc, uint32_t a, const char *o, uintptr_t c) {
    return ((fn_reach_t)f)((const void *)s, (void *)sc, a, o, (const void *)c);
}
static char *call_meet(void *f, uintptr_t s, uintptr_t sc, const uint32_t *seeds, size_t n, const char *o, uintptr_t c) {
    return ((fn_meet_t)f)((const void *)s, (void *)sc, seeds, n, o, (const void *)c);
}
static char *call_cycles(void *f, uintptr_t s, uint32_t seed, const char *o, uintptr_t c) {
    return ((fn_cycles_t)f)((const void *)s, seed, o, (const void *)c);
}
static char *call_ppr(void *f, uintptr_t s, const uint32_t *seeds, size_t n, const char *o, uintptr_t c) {
    return ((fn_ppr_t)f)((const void *)s, seeds, n, o, (const void *)c);
}
static char *call_components(void *f, uintptr_t s, uint32_t top, const char *o, uintptr_t c) {
    return ((fn_components_t)f)((const void *)s, top, o, (const void *)c);
}
*/
import "C"

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"unsafe"
)

const expectedABIVersion = 1

type unixLib struct {
	handle            unsafe.Pointer
	abiVersion        unsafe.Pointer
	lastError         unsafe.Pointer
	freeString        unsafe.Pointer
	snapshotOpen                unsafe.Pointer
	snapshotOpenWithMode        unsafe.Pointer
	snapshotOpenBytes           unsafe.Pointer
	snapshotWarm                unsafe.Pointer
	snapshotWarmHybrid          unsafe.Pointer
	snapshotClose               unsafe.Pointer
	snapshotNodeCount           unsafe.Pointer
	snapshotEdgeCount           unsafe.Pointer
	snapshotInfo                unsafe.Pointer
	snapshotSchema              unsafe.Pointer
	snapshotResolve             unsafe.Pointer
	snapshotNode                unsafe.Pointer
	snapshotSearch              unsafe.Pointer
	deltaApply                  unsafe.Pointer
	deltaStats                  unsafe.Pointer
	deltaClearProc              unsafe.Pointer
	pSearcherNew                unsafe.Pointer
	pSearcherFree               unsafe.Pointer
	pSearcherSetAllowDenseSpill unsafe.Pointer
	pSearcherSetSparseMaxCap    unsafe.Pointer
	pSearcherSetMaxDenseBytes   unsafe.Pointer
	pSearcherRelease            unsafe.Pointer
	pSearcherResidentBytes      unsafe.Pointer
	pCancelNew        unsafe.Pointer
	pCancelTrigger    unsafe.Pointer
	pCancelFree       unsafe.Pointer
	pair              unsafe.Pointer
	yens              unsafe.Pointer
	shortest          unsafe.Pointer
	pattern           unsafe.Pointer
	expand            unsafe.Pointer
	reach             unsafe.Pointer
	meet              unsafe.Pointer
	cycles            unsafe.Pointer
	ppr               unsafe.Pointer
	components        unsafe.Pointer
}

var (
	defaultLibMu sync.Mutex
	defaultLib   ffiLib
)

func loadDefaultLib() (ffiLib, error) {
	defaultLibMu.Lock()
	defer defaultLibMu.Unlock()
	if defaultLib != nil {
		return defaultLib, nil
	}
	lib, err := loadLibrary(os.Getenv("RGRAPH_FFI_LIB"))
	if err != nil {
		return nil, err
	}
	defaultLib = lib
	return lib, nil
}

// LoadLibrary loads a specific librgraph_ffi shared library path as the package default.
func LoadLibrary(path string) error {
	lib, err := loadLibrary(path)
	if err != nil {
		return err
	}
	defaultLibMu.Lock()
	defaultLib = lib
	defaultLibMu.Unlock()
	return nil
}

func sym(handle unsafe.Pointer, name string) (unsafe.Pointer, error) {
	cn := C.CString(name)
	defer C.free(unsafe.Pointer(cn))
	p := C.dlsym(handle, cn)
	if p == nil {
		return nil, fmt.Errorf("rgraph: missing symbol %s", name)
	}
	return p, nil
}

func loadLibrary(explicitPath string) (ffiLib, error) {
	libName := "librgraph_ffi.so"
	if runtime.GOOS == "darwin" {
		libName = "librgraph_ffi.dylib"
	}
	candidates := []string{}
	if explicitPath != "" {
		candidates = append(candidates, explicitPath)
	} else {
		candidates = append(candidates,
			libName,
			filepath.Join("..", "..", "target", "release", libName),
			filepath.Join("..", "..", "target", "debug", libName),
		)
	}

	var handle unsafe.Pointer
	var lastDlErr string
	func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		for _, cand := range candidates {
			if strings.IndexByte(cand, 0) >= 0 {
				lastDlErr = "library path contains interior NUL byte"
				continue
			}
			cp := C.CString(cand)
			h := C.dlopen(cp, C.RTLD_NOW|C.RTLD_LOCAL)
			C.free(unsafe.Pointer(cp))
			if h != nil {
				handle = h
				return
			}
			if e := C.dlerror(); e != nil {
				lastDlErr = C.GoString(e)
			}
		}
	}()
	if handle == nil {
		if lastDlErr != "" {
			return nil, fmt.Errorf("rgraph: failed to dlopen %s (set RGRAPH_FFI_LIB): %s", libName, lastDlErr)
		}
		return nil, fmt.Errorf("rgraph: failed to dlopen %s (set RGRAPH_FFI_LIB)", libName)
	}

	l := &unixLib{handle: handle}
	var err error
	load := func(dst *unsafe.Pointer, name string) {
		if err == nil {
			*dst, err = sym(handle, name)
		}
	}
	load(&l.abiVersion, "rgraph_abi_version")
	load(&l.lastError, "rgraph_last_error")
	load(&l.freeString, "rgraph_free_string")
	load(&l.snapshotOpen, "rgraph_snapshot_open")
	load(&l.snapshotOpenWithMode, "rgraph_snapshot_open_with_mode")
	load(&l.snapshotOpenBytes, "rgraph_snapshot_open_bytes")
	load(&l.snapshotWarm, "rgraph_snapshot_warm")
	load(&l.snapshotWarmHybrid, "rgraph_snapshot_warm_hybrid")
	load(&l.snapshotClose, "rgraph_snapshot_close")
	load(&l.snapshotNodeCount, "rgraph_snapshot_node_count")
	load(&l.snapshotEdgeCount, "rgraph_snapshot_edge_count")
	load(&l.snapshotInfo, "rgraph_snapshot_info_json")
	load(&l.snapshotSchema, "rgraph_snapshot_schema_json")
	load(&l.snapshotResolve, "rgraph_snapshot_resolve_ref")
	load(&l.snapshotNode, "rgraph_snapshot_node_json")
	load(&l.snapshotSearch, "rgraph_snapshot_search_nodes_json")
	load(&l.deltaApply, "rgraph_snapshot_delta_apply_json")
	load(&l.deltaStats, "rgraph_snapshot_delta_stats_json")
	load(&l.deltaClearProc, "rgraph_snapshot_delta_clear")
	load(&l.pSearcherNew, "rgraph_searcher_new")
	load(&l.pSearcherFree, "rgraph_searcher_free")
	load(&l.pSearcherSetAllowDenseSpill, "rgraph_searcher_set_allow_dense_spill")
	load(&l.pSearcherSetSparseMaxCap, "rgraph_searcher_set_sparse_max_cap")
	load(&l.pSearcherSetMaxDenseBytes, "rgraph_searcher_set_max_dense_bytes")
	load(&l.pSearcherRelease, "rgraph_searcher_release")
	load(&l.pSearcherResidentBytes, "rgraph_searcher_resident_bytes")
	load(&l.pCancelNew, "rgraph_cancel_new")
	load(&l.pCancelTrigger, "rgraph_cancel_trigger")
	load(&l.pCancelFree, "rgraph_cancel_free")
	load(&l.pair, "rgraph_pair_json")
	load(&l.yens, "rgraph_yens_json")
	load(&l.shortest, "rgraph_shortest_json")
	load(&l.pattern, "rgraph_pattern_json")
	load(&l.expand, "rgraph_expand_json")
	load(&l.reach, "rgraph_reach_json")
	load(&l.meet, "rgraph_meet_json")
	load(&l.cycles, "rgraph_cycles_json")
	load(&l.ppr, "rgraph_ppr_json")
	load(&l.components, "rgraph_components_json")
	if err != nil {
		C.dlclose(handle)
		return nil, err
	}
	v := uint32(C.call_abi_version(l.abiVersion))
	if v != expectedABIVersion {
		C.dlclose(handle)
		return nil, fmt.Errorf("rgraph: ABI version mismatch: library=%d, expected=%d", v, expectedABIVersion)
	}
	return l, nil
}

func u8(b bool) C.uint8_t {
	if b {
		return 1
	}
	return 0
}

func checkedCString(s string) (*C.char, error) {
	if strings.IndexByte(s, 0) >= 0 {
		return nil, errors.New("rgraph: string contains interior NUL byte")
	}
	return C.CString(s), nil
}

func optCStr(s string) (*C.char, func(), error) {
	if s == "" {
		return nil, func() {}, nil
	}
	cs, err := checkedCString(s)
	if err != nil {
		return nil, func() {}, err
	}
	return cs, func() { C.free(unsafe.Pointer(cs)) }, nil
}

func (l *unixLib) lastErrString() string {
	p := C.call_last_error(l.lastError)
	if p == nil {
		return "unknown rgraph error"
	}
	return C.GoString(p)
}

func (l *unixLib) takeJSON(p *C.char) (string, error) {
	if p == nil {
		return "", errors.New(l.lastErrString())
	}
	s := C.GoString(p)
	C.call_free_string(l.freeString, p)
	return s, nil
}

func (l *unixLib) openSnapshot(path string, verify bool) (uintptr, error) {
	cp, err := checkedCString(path)
	if err != nil {
		return 0, err
	}
	defer C.free(unsafe.Pointer(cp))
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	h := uintptr(C.call_snapshot_open(l.snapshotOpen, cp, u8(verify)))
	if h == 0 {
		return 0, errors.New(l.lastErrString())
	}
	return h, nil
}

func (l *unixLib) openSnapshotWithMode(path string, verifyMode uint8) (uintptr, error) {
	cp, err := checkedCString(path)
	if err != nil {
		return 0, err
	}
	defer C.free(unsafe.Pointer(cp))
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	h := uintptr(C.call_snapshot_open_with_mode(l.snapshotOpenWithMode, cp, C.uint8_t(verifyMode)))
	if h == 0 {
		return 0, errors.New(l.lastErrString())
	}
	return h, nil
}

func (l *unixLib) openSnapshotBytes(data []byte, verify bool) (uintptr, error) {
	if len(data) == 0 {
		return 0, errors.New("snapshot byte buffer is empty")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	h := uintptr(C.call_snapshot_open_bytes(l.snapshotOpenBytes, (*C.uint8_t)(unsafe.Pointer(&data[0])), C.size_t(len(data)), u8(verify)))
	runtime.KeepAlive(data)
	if h == 0 {
		return 0, errors.New(l.lastErrString())
	}
	return h, nil
}

func (l *unixLib) warmSnapshot(snap uintptr) {
	C.call_snapshot_warm(l.snapshotWarm, C.uintptr_t(snap))
}

func (l *unixLib) warmHybridSnapshot(snap uintptr) {
	C.call_snapshot_warm_hybrid(l.snapshotWarmHybrid, C.uintptr_t(snap))
}

func (l *unixLib) closeSnapshot(snap uintptr) {
	C.call_snapshot_close(l.snapshotClose, C.uintptr_t(snap))
}

func (l *unixLib) nodeCount(snap uintptr) uint32 {
	return uint32(C.call_snapshot_node_count(l.snapshotNodeCount, C.uintptr_t(snap)))
}

func (l *unixLib) edgeCount(snap uintptr) uint64 {
	return uint64(C.call_snapshot_edge_count(l.snapshotEdgeCount, C.uintptr_t(snap)))
}

func (l *unixLib) infoJSON(snap uintptr) (string, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	return l.takeJSON(C.call_snapshot_info(l.snapshotInfo, C.uintptr_t(snap)))
}

func (l *unixLib) schemaJSON(snap uintptr) (string, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	return l.takeJSON(C.call_snapshot_schema(l.snapshotSchema, C.uintptr_t(snap)))
}

func (l *unixLib) resolveRef(snap uintptr, spec string) (uint32, bool, error) {
	cs, err := checkedCString(spec)
	if err != nil {
		return 0, false, err
	}
	defer C.free(unsafe.Pointer(cs))
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	id := int64(C.call_snapshot_resolve(l.snapshotResolve, C.uintptr_t(snap), cs))
	if id < 0 {
		ep := C.call_last_error(l.lastError)
		if ep != nil {
			return 0, false, errors.New(C.GoString(ep))
		}
		return 0, false, nil
	}
	return uint32(id), true, nil
}

func (l *unixLib) nodeJSON(snap uintptr, nodeID uint32, includeAttrs bool) (string, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	return l.takeJSON(C.call_snapshot_node(l.snapshotNode, C.uintptr_t(snap), C.uint32_t(nodeID), u8(includeAttrs)))
}

func (l *unixLib) searchNodesJSON(snap uintptr, query, label string, limit uint32, sortByDegree, includeAttrs bool, cancel uintptr) (string, error) {
	cq, freeQ, err := optCStr(query)
	if err != nil {
		return "", err
	}
	defer freeQ()
	cl, freeL, err := optCStr(label)
	if err != nil {
		return "", err
	}
	defer freeL()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	return l.takeJSON(C.call_snapshot_search(l.snapshotSearch, C.uintptr_t(snap), cq, cl, C.uint32_t(limit), u8(sortByDegree), u8(includeAttrs), C.uintptr_t(cancel)))
}

func (l *unixLib) deltaApplyJSON(snap uintptr, deltaJSON string) (string, error) {
	cd, err := checkedCString(deltaJSON)
	if err != nil {
		return "", err
	}
	defer C.free(unsafe.Pointer(cd))
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	return l.takeJSON(C.call_delta_apply(l.deltaApply, C.uintptr_t(snap), cd))
}

func (l *unixLib) deltaStatsJSON(snap uintptr) (string, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	return l.takeJSON(C.call_delta_stats(l.deltaStats, C.uintptr_t(snap)))
}

func (l *unixLib) deltaClear(snap uintptr) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if C.call_delta_clear(l.deltaClearProc, C.uintptr_t(snap)) != 0 {
		return errors.New(l.lastErrString())
	}
	return nil
}

func (l *unixLib) searcherNew(nodeCount uint32) uintptr {
	return uintptr(C.call_searcher_new(l.pSearcherNew, C.uint32_t(nodeCount)))
}

func (l *unixLib) searcherFree(sc uintptr) {
	C.call_searcher_free(l.pSearcherFree, C.uintptr_t(sc))
}

func (l *unixLib) searcherSetAllowDenseSpill(sc uintptr, allow bool) {
	C.call_searcher_set_allow_dense_spill(l.pSearcherSetAllowDenseSpill, C.uintptr_t(sc), u8(allow))
}

func (l *unixLib) searcherSetSparseMaxCap(sc uintptr, cap uintptr) {
	C.call_searcher_set_sparse_max_cap(l.pSearcherSetSparseMaxCap, C.uintptr_t(sc), C.size_t(cap))
}

func (l *unixLib) searcherSetMaxDenseBytes(sc uintptr, maxBytes uintptr) {
	C.call_searcher_set_max_dense_bytes(l.pSearcherSetMaxDenseBytes, C.uintptr_t(sc), C.size_t(maxBytes))
}

func (l *unixLib) searcherRelease(sc uintptr) {
	C.call_searcher_release(l.pSearcherRelease, C.uintptr_t(sc))
}

func (l *unixLib) searcherResidentBytes(sc uintptr) uintptr {
	return uintptr(C.call_searcher_resident_bytes(l.pSearcherResidentBytes, C.uintptr_t(sc)))
}

func (l *unixLib) cancelNew() uintptr {
	return uintptr(C.call_cancel_new(l.pCancelNew))
}

func (l *unixLib) cancelTrigger(tok uintptr) {
	C.call_cancel_trigger(l.pCancelTrigger, C.uintptr_t(tok))
}

func (l *unixLib) cancelFree(tok uintptr) {
	C.call_cancel_free(l.pCancelFree, C.uintptr_t(tok))
}

func (l *unixLib) pairJSON(snap, sc uintptr, src, dst uint32, optsJSON string, cancel uintptr) (string, error) {
	co, freeO, err := optCStr(optsJSON)
	if err != nil {
		return "", err
	}
	defer freeO()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	return l.takeJSON(C.call_pair(l.pair, C.uintptr_t(snap), C.uintptr_t(sc), C.uint32_t(src), C.uint32_t(dst), co, C.uintptr_t(cancel)))
}

func (l *unixLib) yensJSON(snap, sc uintptr, src, dst, k uint32, optsJSON string, cancel uintptr) (string, error) {
	co, freeO, err := optCStr(optsJSON)
	if err != nil {
		return "", err
	}
	defer freeO()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	return l.takeJSON(C.call_yens(l.yens, C.uintptr_t(snap), C.uintptr_t(sc), C.uint32_t(src), C.uint32_t(dst), C.uint32_t(k), co, C.uintptr_t(cancel)))
}

func (l *unixLib) shortestJSON(snap uintptr, src, dst uint32, optsJSON string, cancel uintptr) (string, error) {
	co, freeO, err := optCStr(optsJSON)
	if err != nil {
		return "", err
	}
	defer freeO()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	return l.takeJSON(C.call_shortest(l.shortest, C.uintptr_t(snap), C.uint32_t(src), C.uint32_t(dst), co, C.uintptr_t(cancel)))
}

func (l *unixLib) patternJSON(snap uintptr, src, dst uint32, optsJSON string, cancel uintptr) (string, error) {
	co, freeO, err := optCStr(optsJSON)
	if err != nil {
		return "", err
	}
	defer freeO()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	return l.takeJSON(C.call_pattern(l.pattern, C.uintptr_t(snap), C.uint32_t(src), C.uint32_t(dst), co, C.uintptr_t(cancel)))
}

func (l *unixLib) expandJSON(snap uintptr, src uint32, depth uint8, limit uint32, optsJSON string, cancel uintptr) (string, error) {
	co, freeO, err := optCStr(optsJSON)
	if err != nil {
		return "", err
	}
	defer freeO()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	return l.takeJSON(C.call_expand(l.expand, C.uintptr_t(snap), C.uint32_t(src), C.uint8_t(depth), C.uint32_t(limit), co, C.uintptr_t(cancel)))
}

func (l *unixLib) reachJSON(snap, sc uintptr, src uint32, optsJSON string, cancel uintptr) (string, error) {
	co, freeO, err := optCStr(optsJSON)
	if err != nil {
		return "", err
	}
	defer freeO()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	return l.takeJSON(C.call_reach(l.reach, C.uintptr_t(snap), C.uintptr_t(sc), C.uint32_t(src), co, C.uintptr_t(cancel)))
}

func (l *unixLib) meetJSON(snap, sc uintptr, seeds []uint32, optsJSON string, cancel uintptr) (string, error) {
	if len(seeds) == 0 {
		return "", errors.New("seeds slice is empty")
	}
	co, freeO, err := optCStr(optsJSON)
	if err != nil {
		return "", err
	}
	defer freeO()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	res, err := l.takeJSON(C.call_meet(l.meet, C.uintptr_t(snap), C.uintptr_t(sc), (*C.uint32_t)(unsafe.Pointer(&seeds[0])), C.size_t(len(seeds)), co, C.uintptr_t(cancel)))
	runtime.KeepAlive(seeds)
	return res, err
}

func (l *unixLib) cyclesJSON(snap uintptr, seed uint32, optsJSON string, cancel uintptr) (string, error) {
	co, freeO, err := optCStr(optsJSON)
	if err != nil {
		return "", err
	}
	defer freeO()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	return l.takeJSON(C.call_cycles(l.cycles, C.uintptr_t(snap), C.uint32_t(seed), co, C.uintptr_t(cancel)))
}

func (l *unixLib) pprJSON(snap uintptr, seeds []uint32, optsJSON string, cancel uintptr) (string, error) {
	if len(seeds) == 0 {
		return "", errors.New("seeds slice is empty")
	}
	co, freeO, err := optCStr(optsJSON)
	if err != nil {
		return "", err
	}
	defer freeO()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	res, err := l.takeJSON(C.call_ppr(l.ppr, C.uintptr_t(snap), (*C.uint32_t)(unsafe.Pointer(&seeds[0])), C.size_t(len(seeds)), co, C.uintptr_t(cancel)))
	runtime.KeepAlive(seeds)
	return res, err
}

func (l *unixLib) componentsJSON(snap uintptr, top uint32, optsJSON string, cancel uintptr) (string, error) {
	co, freeO, err := optCStr(optsJSON)
	if err != nil {
		return "", err
	}
	defer freeO()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	return l.takeJSON(C.call_components(l.components, C.uintptr_t(snap), C.uint32_t(top), co, C.uintptr_t(cancel)))
}
