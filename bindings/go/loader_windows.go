//go:build windows && (amd64 || arm64)

package rgraph

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"unsafe"
)

const expectedABIVersion = 1

type windowsLib struct {
	dll *syscall.LazyDLL

	abiVersion        *syscall.LazyProc
	lastError         *syscall.LazyProc
	freeString        *syscall.LazyProc
	snapshotOpen                *syscall.LazyProc
	snapshotOpenWithMode        *syscall.LazyProc
	snapshotOpenBytes           *syscall.LazyProc
	snapshotWarm                *syscall.LazyProc
	snapshotWarmHybrid          *syscall.LazyProc
	snapshotClose               *syscall.LazyProc
	snapshotNodeCount           *syscall.LazyProc
	snapshotEdgeCount           *syscall.LazyProc
	snapshotInfo                *syscall.LazyProc
	snapshotSchema              *syscall.LazyProc
	snapshotResolve             *syscall.LazyProc
	snapshotNode                *syscall.LazyProc
	snapshotSearch              *syscall.LazyProc
	deltaApply                  *syscall.LazyProc
	deltaStats                  *syscall.LazyProc
	deltaClearProc              *syscall.LazyProc
	pSearcherNew                *syscall.LazyProc
	pSearcherFree               *syscall.LazyProc
	pSearcherSetAllowDenseSpill *syscall.LazyProc
	pSearcherSetSparseMaxCap    *syscall.LazyProc
	pSearcherSetMaxDenseBytes   *syscall.LazyProc
	pSearcherRelease            *syscall.LazyProc
	pSearcherResidentBytes      *syscall.LazyProc
	pCancelNew        *syscall.LazyProc
	pCancelTrigger    *syscall.LazyProc
	pCancelFree       *syscall.LazyProc
	pair              *syscall.LazyProc
	yens              *syscall.LazyProc
	shortest          *syscall.LazyProc
	pattern           *syscall.LazyProc
	expand            *syscall.LazyProc
	reach             *syscall.LazyProc
	meet              *syscall.LazyProc
	cycles            *syscall.LazyProc
	ppr               *syscall.LazyProc
	components        *syscall.LazyProc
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

// LoadLibrary loads a specific rgraph_ffi shared library path as the package default.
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

func loadLibrary(explicitPath string) (ffiLib, error) {
	candidates := []string{}
	if explicitPath != "" {
		candidates = append(candidates, explicitPath)
	} else {
		candidates = append(candidates,
			"rgraph_ffi.dll",
			filepath.Join("..", "..", "target", "release", "rgraph_ffi.dll"),
			filepath.Join("..", "..", "target", "debug", "rgraph_ffi.dll"),
		)
	}

	var dll *syscall.LazyDLL
	var lastErr error
	for _, cand := range candidates {
		d := syscall.NewLazyDLL(cand)
		if err := d.Load(); err == nil {
			dll = d
			break
		} else {
			lastErr = err
		}
	}
	if dll == nil {
		return nil, fmt.Errorf("rgraph: failed to load rgraph_ffi.dll (set RGRAPH_FFI_LIB): %w", lastErr)
	}

	l := &windowsLib{
		dll:               dll,
		abiVersion:        dll.NewProc("rgraph_abi_version"),
		lastError:         dll.NewProc("rgraph_last_error"),
		freeString:        dll.NewProc("rgraph_free_string"),
		snapshotOpen:                dll.NewProc("rgraph_snapshot_open"),
		snapshotOpenWithMode:        dll.NewProc("rgraph_snapshot_open_with_mode"),
		snapshotOpenBytes:           dll.NewProc("rgraph_snapshot_open_bytes"),
		snapshotWarm:                dll.NewProc("rgraph_snapshot_warm"),
		snapshotWarmHybrid:          dll.NewProc("rgraph_snapshot_warm_hybrid"),
		snapshotClose:               dll.NewProc("rgraph_snapshot_close"),
		snapshotNodeCount:           dll.NewProc("rgraph_snapshot_node_count"),
		snapshotEdgeCount:           dll.NewProc("rgraph_snapshot_edge_count"),
		snapshotInfo:                dll.NewProc("rgraph_snapshot_info_json"),
		snapshotSchema:              dll.NewProc("rgraph_snapshot_schema_json"),
		snapshotResolve:             dll.NewProc("rgraph_snapshot_resolve_ref"),
		snapshotNode:                dll.NewProc("rgraph_snapshot_node_json"),
		snapshotSearch:              dll.NewProc("rgraph_snapshot_search_nodes_json"),
		deltaApply:                  dll.NewProc("rgraph_snapshot_delta_apply_json"),
		deltaStats:                  dll.NewProc("rgraph_snapshot_delta_stats_json"),
		deltaClearProc:              dll.NewProc("rgraph_snapshot_delta_clear"),
		pSearcherNew:                dll.NewProc("rgraph_searcher_new"),
		pSearcherFree:               dll.NewProc("rgraph_searcher_free"),
		pSearcherSetAllowDenseSpill: dll.NewProc("rgraph_searcher_set_allow_dense_spill"),
		pSearcherSetSparseMaxCap:    dll.NewProc("rgraph_searcher_set_sparse_max_cap"),
		pSearcherSetMaxDenseBytes:   dll.NewProc("rgraph_searcher_set_max_dense_bytes"),
		pSearcherRelease:            dll.NewProc("rgraph_searcher_release"),
		pSearcherResidentBytes:      dll.NewProc("rgraph_searcher_resident_bytes"),
		pCancelNew:        dll.NewProc("rgraph_cancel_new"),
		pCancelTrigger:    dll.NewProc("rgraph_cancel_trigger"),
		pCancelFree:       dll.NewProc("rgraph_cancel_free"),
		pair:              dll.NewProc("rgraph_pair_json"),
		yens:              dll.NewProc("rgraph_yens_json"),
		shortest:          dll.NewProc("rgraph_shortest_json"),
		pattern:           dll.NewProc("rgraph_pattern_json"),
		expand:            dll.NewProc("rgraph_expand_json"),
		reach:             dll.NewProc("rgraph_reach_json"),
		meet:              dll.NewProc("rgraph_meet_json"),
		cycles:            dll.NewProc("rgraph_cycles_json"),
		ppr:               dll.NewProc("rgraph_ppr_json"),
		components:        dll.NewProc("rgraph_components_json"),
	}

	procs := []*syscall.LazyProc{
		l.abiVersion,
		l.lastError,
		l.freeString,
		l.snapshotOpen,
		l.snapshotOpenWithMode,
		l.snapshotOpenBytes,
		l.snapshotWarm,
		l.snapshotWarmHybrid,
		l.snapshotClose,
		l.snapshotNodeCount,
		l.snapshotEdgeCount,
		l.snapshotInfo,
		l.snapshotSchema,
		l.snapshotResolve,
		l.snapshotNode,
		l.snapshotSearch,
		l.deltaApply,
		l.deltaStats,
		l.deltaClearProc,
		l.pSearcherNew,
		l.pSearcherFree,
		l.pSearcherSetAllowDenseSpill,
		l.pSearcherSetSparseMaxCap,
		l.pSearcherSetMaxDenseBytes,
		l.pSearcherRelease,
		l.pSearcherResidentBytes,
		l.pCancelNew,
		l.pCancelTrigger,
		l.pCancelFree,
		l.pair,
		l.yens,
		l.shortest,
		l.pattern,
		l.expand,
		l.reach,
		l.meet,
		l.cycles,
		l.ppr,
		l.components,
	}
	for _, p := range procs {
		if err := p.Find(); err != nil {
			return nil, fmt.Errorf("rgraph: missing symbol %s: %w", p.Name, err)
		}
	}

	v, _, _ := l.abiVersion.Call()
	if uint32(v) != expectedABIVersion {
		return nil, fmt.Errorf("rgraph: ABI version mismatch: library=%d, expected=%d", uint32(v), expectedABIVersion)
	}
	return l, nil
}

func cBytePtr(s string) (*byte, error) {
	p, err := syscall.BytePtrFromString(s)
	if err != nil {
		return nil, fmt.Errorf("rgraph: string contains interior NUL byte: %w", err)
	}
	return p, nil
}

func optCBytePtr(s string) (*byte, error) {
	if s == "" {
		return nil, nil
	}
	return cBytePtr(s)
}

func boolU8(b bool) uintptr {
	if b {
		return 1
	}
	return 0
}

// copyCString copies a NUL-terminated UTF-8 C string starting at a Rust-allocated ptr into a Go string.
func copyCString(ptr uintptr) string {
	if ptr == 0 {
		return ""
	}
	// ptr points to memory allocated by Rust (outside Go's GC heap).
	base := *(*unsafe.Pointer)(unsafe.Pointer(&ptr))
	n := 0
	for *(*byte)(unsafe.Add(base, n)) != 0 {
		n++
	}
	if n == 0 {
		return ""
	}
	return string(unsafe.Slice((*byte)(base), n))
}

func (l *windowsLib) lastErrString() string {
	p, _, _ := l.lastError.Call()
	msg := copyCString(p)
	if msg == "" {
		return "unknown rgraph error"
	}
	return msg
}

func (l *windowsLib) takeJSON(ptr uintptr) (string, error) {
	if ptr == 0 {
		return "", errors.New(l.lastErrString())
	}
	s := copyCString(ptr)
	_, _, _ = l.freeString.Call(ptr)
	return s, nil
}

func (l *windowsLib) openSnapshot(path string, verify bool) (uintptr, error) {
	pp, err := cBytePtr(path)
	if err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	h, _, _ := l.snapshotOpen.Call(uintptr(unsafe.Pointer(pp)), boolU8(verify))
	runtime.KeepAlive(pp)
	if h == 0 {
		return 0, errors.New(l.lastErrString())
	}
	return h, nil
}

func (l *windowsLib) openSnapshotWithMode(path string, verifyMode uint8) (uintptr, error) {
	pp, err := cBytePtr(path)
	if err != nil {
		return 0, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	h, _, _ := l.snapshotOpenWithMode.Call(uintptr(unsafe.Pointer(pp)), uintptr(verifyMode))
	runtime.KeepAlive(pp)
	if h == 0 {
		return 0, errors.New(l.lastErrString())
	}
	return h, nil
}

func (l *windowsLib) openSnapshotBytes(data []byte, verify bool) (uintptr, error) {
	if len(data) == 0 {
		return 0, errors.New("snapshot byte buffer is empty")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	h, _, _ := l.snapshotOpenBytes.Call(uintptr(unsafe.Pointer(&data[0])), uintptr(len(data)), boolU8(verify))
	runtime.KeepAlive(data)
	if h == 0 {
		return 0, errors.New(l.lastErrString())
	}
	return h, nil
}

func (l *windowsLib) warmSnapshot(snap uintptr) {
	_, _, _ = l.snapshotWarm.Call(snap)
}

func (l *windowsLib) warmHybridSnapshot(snap uintptr) {
	_, _, _ = l.snapshotWarmHybrid.Call(snap)
}

func (l *windowsLib) closeSnapshot(snap uintptr) {
	_, _, _ = l.snapshotClose.Call(snap)
}

func (l *windowsLib) nodeCount(snap uintptr) uint32 {
	r, _, _ := l.snapshotNodeCount.Call(snap)
	return uint32(r)
}

func (l *windowsLib) edgeCount(snap uintptr) uint64 {
	r, _, _ := l.snapshotEdgeCount.Call(snap)
	return uint64(r)
}

func (l *windowsLib) infoJSON(snap uintptr) (string, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p, _, _ := l.snapshotInfo.Call(snap)
	return l.takeJSON(p)
}

func (l *windowsLib) schemaJSON(snap uintptr) (string, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p, _, _ := l.snapshotSchema.Call(snap)
	return l.takeJSON(p)
}

func (l *windowsLib) resolveRef(snap uintptr, spec string) (uint32, bool, error) {
	sp, err := cBytePtr(spec)
	if err != nil {
		return 0, false, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	r, _, _ := l.snapshotResolve.Call(snap, uintptr(unsafe.Pointer(sp)))
	runtime.KeepAlive(sp)
	id := int64(r)
	if id < 0 {
		ep, _, _ := l.lastError.Call()
		if ep != 0 {
			return 0, false, errors.New(copyCString(ep))
		}
		return 0, false, nil
	}
	return uint32(id), true, nil
}

func (l *windowsLib) nodeJSON(snap uintptr, nodeID uint32, includeAttrs bool) (string, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p, _, _ := l.snapshotNode.Call(snap, uintptr(nodeID), boolU8(includeAttrs))
	return l.takeJSON(p)
}

func (l *windowsLib) searchNodesJSON(snap uintptr, query, label string, limit uint32, sortByDegree, includeAttrs bool, cancel uintptr) (string, error) {
	qp, err := optCBytePtr(query)
	if err != nil {
		return "", err
	}
	lp, err := optCBytePtr(label)
	if err != nil {
		return "", err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p, _, _ := l.snapshotSearch.Call(snap, uintptr(unsafe.Pointer(qp)), uintptr(unsafe.Pointer(lp)), uintptr(limit), boolU8(sortByDegree), boolU8(includeAttrs), cancel)
	runtime.KeepAlive(qp)
	runtime.KeepAlive(lp)
	return l.takeJSON(p)
}

func (l *windowsLib) deltaApplyJSON(snap uintptr, deltaJSON string) (string, error) {
	dp, err := cBytePtr(deltaJSON)
	if err != nil {
		return "", err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p, _, _ := l.deltaApply.Call(snap, uintptr(unsafe.Pointer(dp)))
	runtime.KeepAlive(dp)
	return l.takeJSON(p)
}

func (l *windowsLib) deltaStatsJSON(snap uintptr) (string, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p, _, _ := l.deltaStats.Call(snap)
	return l.takeJSON(p)
}

func (l *windowsLib) deltaClear(snap uintptr) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	r, _, _ := l.deltaClearProc.Call(snap)
	if int32(r) != 0 {
		return errors.New(l.lastErrString())
	}
	return nil
}

func (l *windowsLib) searcherNew(nodeCount uint32) uintptr {
	h, _, _ := l.pSearcherNew.Call(uintptr(nodeCount))
	return h
}

func (l *windowsLib) searcherFree(sc uintptr) {
	_, _, _ = l.pSearcherFree.Call(sc)
}

func (l *windowsLib) searcherSetAllowDenseSpill(sc uintptr, allow bool) {
	_, _, _ = l.pSearcherSetAllowDenseSpill.Call(sc, boolU8(allow))
}

func (l *windowsLib) searcherSetSparseMaxCap(sc uintptr, cap uintptr) {
	_, _, _ = l.pSearcherSetSparseMaxCap.Call(sc, cap)
}

func (l *windowsLib) searcherSetMaxDenseBytes(sc uintptr, maxBytes uintptr) {
	_, _, _ = l.pSearcherSetMaxDenseBytes.Call(sc, maxBytes)
}

func (l *windowsLib) searcherRelease(sc uintptr) {
	_, _, _ = l.pSearcherRelease.Call(sc)
}

func (l *windowsLib) searcherResidentBytes(sc uintptr) uintptr {
	r, _, _ := l.pSearcherResidentBytes.Call(sc)
	return r
}

func (l *windowsLib) cancelNew() uintptr {
	h, _, _ := l.pCancelNew.Call()
	return h
}

func (l *windowsLib) cancelTrigger(tok uintptr) {
	_, _, _ = l.pCancelTrigger.Call(tok)
}

func (l *windowsLib) cancelFree(tok uintptr) {
	_, _, _ = l.pCancelFree.Call(tok)
}

func (l *windowsLib) pairJSON(snap, sc uintptr, src, dst uint32, optsJSON string, cancel uintptr) (string, error) {
	op, err := optCBytePtr(optsJSON)
	if err != nil {
		return "", err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p, _, _ := l.pair.Call(snap, sc, uintptr(src), uintptr(dst), uintptr(unsafe.Pointer(op)), cancel)
	runtime.KeepAlive(op)
	return l.takeJSON(p)
}

func (l *windowsLib) yensJSON(snap, sc uintptr, src, dst, k uint32, optsJSON string, cancel uintptr) (string, error) {
	op, err := optCBytePtr(optsJSON)
	if err != nil {
		return "", err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p, _, _ := l.yens.Call(snap, sc, uintptr(src), uintptr(dst), uintptr(k), uintptr(unsafe.Pointer(op)), cancel)
	runtime.KeepAlive(op)
	return l.takeJSON(p)
}

func (l *windowsLib) shortestJSON(snap uintptr, src, dst uint32, optsJSON string, cancel uintptr) (string, error) {
	op, err := optCBytePtr(optsJSON)
	if err != nil {
		return "", err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p, _, _ := l.shortest.Call(snap, uintptr(src), uintptr(dst), uintptr(unsafe.Pointer(op)), cancel)
	runtime.KeepAlive(op)
	return l.takeJSON(p)
}

func (l *windowsLib) patternJSON(snap uintptr, src, dst uint32, optsJSON string, cancel uintptr) (string, error) {
	op, err := optCBytePtr(optsJSON)
	if err != nil {
		return "", err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p, _, _ := l.pattern.Call(snap, uintptr(src), uintptr(dst), uintptr(unsafe.Pointer(op)), cancel)
	runtime.KeepAlive(op)
	return l.takeJSON(p)
}

func (l *windowsLib) expandJSON(snap uintptr, src uint32, depth uint8, limit uint32, optsJSON string, cancel uintptr) (string, error) {
	op, err := optCBytePtr(optsJSON)
	if err != nil {
		return "", err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p, _, _ := l.expand.Call(snap, uintptr(src), uintptr(depth), uintptr(limit), uintptr(unsafe.Pointer(op)), cancel)
	runtime.KeepAlive(op)
	return l.takeJSON(p)
}

func (l *windowsLib) reachJSON(snap, sc uintptr, src uint32, optsJSON string, cancel uintptr) (string, error) {
	op, err := optCBytePtr(optsJSON)
	if err != nil {
		return "", err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p, _, _ := l.reach.Call(snap, sc, uintptr(src), uintptr(unsafe.Pointer(op)), cancel)
	runtime.KeepAlive(op)
	return l.takeJSON(p)
}

func (l *windowsLib) meetJSON(snap, sc uintptr, seeds []uint32, optsJSON string, cancel uintptr) (string, error) {
	if len(seeds) == 0 {
		return "", errors.New("seeds slice is empty")
	}
	op, err := optCBytePtr(optsJSON)
	if err != nil {
		return "", err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p, _, _ := l.meet.Call(snap, sc, uintptr(unsafe.Pointer(&seeds[0])), uintptr(len(seeds)), uintptr(unsafe.Pointer(op)), cancel)
	runtime.KeepAlive(seeds)
	runtime.KeepAlive(op)
	return l.takeJSON(p)
}

func (l *windowsLib) cyclesJSON(snap uintptr, seed uint32, optsJSON string, cancel uintptr) (string, error) {
	op, err := optCBytePtr(optsJSON)
	if err != nil {
		return "", err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p, _, _ := l.cycles.Call(snap, uintptr(seed), uintptr(unsafe.Pointer(op)), cancel)
	runtime.KeepAlive(op)
	return l.takeJSON(p)
}

func (l *windowsLib) pprJSON(snap uintptr, seeds []uint32, optsJSON string, cancel uintptr) (string, error) {
	if len(seeds) == 0 {
		return "", errors.New("seeds slice is empty")
	}
	op, err := optCBytePtr(optsJSON)
	if err != nil {
		return "", err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p, _, _ := l.ppr.Call(snap, uintptr(unsafe.Pointer(&seeds[0])), uintptr(len(seeds)), uintptr(unsafe.Pointer(op)), cancel)
	runtime.KeepAlive(seeds)
	runtime.KeepAlive(op)
	return l.takeJSON(p)
}

func (l *windowsLib) componentsJSON(snap uintptr, top uint32, optsJSON string, cancel uintptr) (string, error) {
	op, err := optCBytePtr(optsJSON)
	if err != nil {
		return "", err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p, _, _ := l.components.Call(snap, uintptr(top), uintptr(unsafe.Pointer(op)), cancel)
	runtime.KeepAlive(op)
	return l.takeJSON(p)
}
