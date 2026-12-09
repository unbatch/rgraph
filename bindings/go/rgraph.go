// Package rgraph provides idiomatic Go bindings over rgraph-ffi's zero-copy CSR engine.
//
// Features:
//   - Zero C compiler required on Windows (CGO_ENABLED=0 via syscall.NewLazyDLL);
//     standard dlopen loader on Linux/macOS (CGO_ENABLED=1, or compatible with purego).
//   - Goroutine-safe concurrent queries backed by a bounded channel pool of reusable Searcher arenas.
//   - Cooperative context.Context cancellation wired directly to rgraph_cancel_trigger.
package rgraph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sync"
)

// ErrClosed is returned when querying a Snapshot after Close has been called.
var ErrClosed = errors.New("rgraph: snapshot is closed")

// VerifyMode selects snapshot verification depth when opening an RGRAPH01 file.
type VerifyMode uint8

const (
	// VerifyStructural validates structural invariants without section checksums (default).
	VerifyStructural VerifyMode = 0
	// VerifyFull validates all section checksums plus full structural integrity.
	VerifyFull VerifyMode = 1
	// VerifyHeaderOnly validates only header/directory checksum and section layout (<1ms trusted open).
	VerifyHeaderOnly VerifyMode = 2
)

// String returns a human-readable name for VerifyMode.
func (m VerifyMode) String() string {
	switch m {
	case VerifyStructural:
		return "structural"
	case VerifyFull:
		return "full"
	case VerifyHeaderOnly:
		return "header_only"
	default:
		return fmt.Sprintf("VerifyMode(%d)", uint8(m))
	}
}

// Direction selects edge traversal orientation for queries and schema profiles.
// Declared as a type alias for string to remain 100% backwards-compatible.
type Direction = string

const (
	// DirectionUndirected traverses edges in both directions regardless of stored orientation.
	DirectionUndirected Direction = "undirected"
	// DirectionOutgoing traverses only along stored edge direction (u -> v).
	DirectionOutgoing Direction = "outgoing"
	// DirectionIncoming traverses only against stored edge direction (v -> u).
	DirectionIncoming Direction = "incoming"
	// DirectionSchema follows stored direction on directed edge types and both directions on undirected edge types.
	DirectionSchema Direction = "schema"
	// DirectionSchemaReverse is the exact reverse of DirectionSchema.
	DirectionSchemaReverse Direction = "schema_reverse"
)

// HotColScope identifies whether a named hot column attaches to nodes or arcs (edges).
// Declared as a type alias for string to remain 100% backwards-compatible.
type HotColScope = string

const (
	// HotColScopeNode targets a per-node named hot column.
	HotColScopeNode HotColScope = "node"
	// HotColScopeArc targets a per-arc named hot column.
	HotColScopeArc HotColScope = "arc"
	// HotColScopeEdge is an alias for HotColScopeArc accepted by rgraph-core.
	HotColScopeEdge HotColScope = "edge"
)

// HotColType identifies the scalar element type of an RGRAPH01 named hot column.
// Declared as a type alias for string to remain 100% backwards-compatible.
type HotColType = string

const (
	// HotColTypeI64 targets a signed 64-bit integer hot column.
	HotColTypeI64 HotColType = "i64"
	// HotColTypeU32 targets an unsigned 32-bit integer hot column.
	HotColTypeU32 HotColType = "u32"
	// HotColTypeF32 targets a 32-bit floating-point hot column.
	HotColTypeF32 HotColType = "f32"
	// HotColTypeF64 targets a 64-bit floating-point hot column.
	HotColTypeF64 HotColType = "f64"
)

// Attrs is a node or edge attribute map decoded from JSON (or supplied in DeltaPatchNode).
// Declared as a type alias for map[string]any to remain 100% backwards-compatible.
type Attrs = map[string]any

// OpenOptions configures snapshot verification, paged dense arena bounds, and searcher pool size.
type OpenOptions struct {
	// VerifyMode selects Structural (0, default), Full (1), or HeaderOnly (2) verification.
	VerifyMode VerifyMode
	// MaxDenseBytes caps per-searcher paged dense memory in bytes (0 = unbounded).
	MaxDenseBytes uint64
	// MaxSearchers caps the bounded channel pool size (<= 0 defaults to min(GOMAXPROCS(0), 8)).
	MaxSearchers int
}

type ffiLib interface {
	openSnapshot(path string, verify bool) (uintptr, error)
	openSnapshotWithMode(path string, verifyMode uint8) (uintptr, error)
	openSnapshotBytes(data []byte, verify bool) (uintptr, error)
	warmSnapshot(snap uintptr)
	warmHybridSnapshot(snap uintptr)
	closeSnapshot(snap uintptr)
	nodeCount(snap uintptr) uint32
	edgeCount(snap uintptr) uint64
	infoJSON(snap uintptr) (string, error)
	schemaJSON(snap uintptr) (string, error)
	resolveRef(snap uintptr, spec string) (uint32, bool, error)
	nodeJSON(snap uintptr, nodeID uint32, includeAttrs bool) (string, error)
	searchNodesJSON(snap uintptr, query, label string, limit uint32, sortByDegree, includeAttrs bool, cancel uintptr) (string, error)
	deltaApplyJSON(snap uintptr, deltaJSON string) (string, error)
	deltaStatsJSON(snap uintptr) (string, error)
	deltaClear(snap uintptr) error
	searcherNew(nodeCount uint32) uintptr
	searcherFree(sc uintptr)
	searcherSetAllowDenseSpill(sc uintptr, allow bool)
	searcherSetSparseMaxCap(sc uintptr, cap uintptr)
	searcherSetMaxDenseBytes(sc uintptr, maxBytes uintptr)
	searcherRelease(sc uintptr)
	searcherResidentBytes(sc uintptr) uintptr
	cancelNew() uintptr
	cancelTrigger(tok uintptr)
	cancelFree(tok uintptr)
	pairJSON(snap, sc uintptr, src, dst uint32, optsJSON string, cancel uintptr) (string, error)
	yensJSON(snap, sc uintptr, src, dst, k uint32, optsJSON string, cancel uintptr) (string, error)
	shortestJSON(snap uintptr, src, dst uint32, optsJSON string, cancel uintptr) (string, error)
	patternJSON(snap uintptr, src, dst uint32, optsJSON string, cancel uintptr) (string, error)
	expandJSON(snap uintptr, src uint32, depth uint8, limit uint32, optsJSON string, cancel uintptr) (string, error)
	reachJSON(snap, sc uintptr, src uint32, optsJSON string, cancel uintptr) (string, error)
	meetJSON(snap, sc uintptr, seeds []uint32, optsJSON string, cancel uintptr) (string, error)
	cyclesJSON(snap uintptr, seed uint32, optsJSON string, cancel uintptr) (string, error)
	pprJSON(snap uintptr, seeds []uint32, optsJSON string, cancel uintptr) (string, error)
	componentsJSON(snap uintptr, top uint32, optsJSON string, cancel uintptr) (string, error)
}

// NamedHotPredicate targets an extensible RGRAPH01 named typed hot column (node or arc scope).
type NamedHotPredicate struct {
	Name   string      `json:"name"`
	Scope  HotColScope `json:"scope"`
	Type   HotColType  `json:"type,omitempty"`
	Min    any         `json:"min,omitempty"`
	Max    any         `json:"max,omitempty"`
	Values []uint32    `json:"in,omitempty"`
}

// NamedI64Range constructs a typed range predicate targeting an i64 named hot column.
func NamedI64Range(name string, scope HotColScope, min, max *int64) NamedHotPredicate {
	p := NamedHotPredicate{Name: name, Scope: scope, Type: HotColTypeI64}
	if min != nil {
		p.Min = *min
	}
	if max != nil {
		p.Max = *max
	}
	return p
}

// NamedU32Range constructs a typed range predicate targeting a u32 named hot column.
func NamedU32Range(name string, scope HotColScope, min, max *uint32) NamedHotPredicate {
	p := NamedHotPredicate{Name: name, Scope: scope, Type: HotColTypeU32}
	if min != nil {
		p.Min = *min
	}
	if max != nil {
		p.Max = *max
	}
	return p
}

// NamedU32In constructs a typed set-membership predicate targeting a u32 named hot column.
// Calling with zero values produces a non-nil empty slice that serializes as `"in":[]` (fail-closed).
func NamedU32In(name string, scope HotColScope, values ...uint32) NamedHotPredicate {
	copied := make([]uint32, len(values))
	copy(copied, values)
	return NamedHotPredicate{Name: name, Scope: scope, Type: HotColTypeU32, Values: copied}
}

// NamedF32Range constructs a typed range predicate targeting an f32 named hot column.
func NamedF32Range(name string, scope HotColScope, min, max *float32) NamedHotPredicate {
	p := NamedHotPredicate{Name: name, Scope: scope, Type: HotColTypeF32}
	if min != nil {
		p.Min = *min
	}
	if max != nil {
		p.Max = *max
	}
	return p
}

// NamedF64Range constructs a typed range predicate targeting an f64 named hot column.
func NamedF64Range(name string, scope HotColScope, min, max *float64) NamedHotPredicate {
	p := NamedHotPredicate{Name: name, Scope: scope, Type: HotColTypeF64}
	if min != nil {
		p.Min = *min
	}
	if max != nil {
		p.Max = *max
	}
	return p
}

// MarshalJSON preserves an explicit non-nil empty Values slice (`[]uint32{}`) as `"in":[]`
// rather than omitting it as a wildcard, while still omitting a nil Values slice.
func (p NamedHotPredicate) MarshalJSON() ([]byte, error) {
	type wire struct {
		Name   string      `json:"name"`
		Scope  HotColScope `json:"scope"`
		Type   HotColType  `json:"type,omitempty"`
		Min    any         `json:"min,omitempty"`
		Max    any         `json:"max,omitempty"`
		Values *[]uint32   `json:"in,omitempty"`
	}
	w := wire{
		Name:  p.Name,
		Scope: p.Scope,
		Type:  p.Type,
		Min:   p.Min,
		Max:   p.Max,
	}
	if p.Values != nil {
		vals := p.Values
		w.Values = &vals
	}
	return json.Marshal(w)
}

// EdgePredicate groups hot-column pushdown filters evaluated directly inside search loops.
type EdgePredicate struct {
	MinTs            *int64              `json:"minTs,omitempty"`
	MaxTs            *int64              `json:"maxTs,omitempty"`
	MinAmount        *float64            `json:"minAmount,omitempty"`
	MaxAmount        *float64            `json:"maxAmount,omitempty"`
	AllowedNodeCodes []uint32            `json:"allowedNodeCodes,omitempty"`
	MinNodeScore     *float32            `json:"minNodeScore,omitempty"`
	MaxNodeScore     *float32            `json:"maxNodeScore,omitempty"`
	Named            []NamedHotPredicate `json:"named,omitempty"`
}

// TemporalBounds configures chronological monotonicity, timestamp range, and inter-hop transfer windows.
type TemporalBounds struct {
	Monotonic bool   `json:"monotonic,omitempty"`
	MinTs     *int64 `json:"minTs,omitempty"`
	MaxTs     *int64 `json:"maxTs,omitempty"`
	MinGap    *int64 `json:"minGap,omitempty"`
	MaxGap    *int64 `json:"maxGap,omitempty"`
}

// HopStage constrains one hop of a HopTemplate by allowed edge types and/or target node labels.
type HopStage struct {
	EdgeTypes    []string `json:"edgeTypes,omitempty"`
	TargetLabels []string `json:"targetLabels,omitempty"`
}

// DeltaAddEdge adds a directed edge (with optional weight, timestamp, amount) to a Snapshot's DeltaOverlay.
type DeltaAddEdge struct {
	From      string   `json:"from"`
	To        string   `json:"to"`
	EdgeType  string   `json:"edgeType"`
	Weight    *float32 `json:"weight,omitempty"`
	Timestamp *int64   `json:"timestamp,omitempty"`
	Amount    *float64 `json:"amount,omitempty"`
}

// DeltaDeleteEdge tombstones a base snapshot edge (and removes matching added delta edges).
type DeltaDeleteEdge struct {
	From     string `json:"from"`
	To       string `json:"to"`
	EdgeType string `json:"edgeType"`
}

// DeltaPatchNode overlays attribute patches onto an existing node in a Snapshot's DeltaOverlay.
type DeltaPatchNode struct {
	Node  string `json:"node"`
	Attrs Attrs  `json:"attrs"`
}

// DeltaMutation describes one transactional CDC batch applied via Snapshot.ApplyDelta.
type DeltaMutation struct {
	AddEdges    []DeltaAddEdge    `json:"addEdges,omitempty"`
	DeleteEdges []DeltaDeleteEdge `json:"deleteEdges,omitempty"`
	PatchNodes  []DeltaPatchNode  `json:"patchNodes,omitempty"`
}

// DeltaStats summarizes the current state and capacity limits of a Snapshot's DeltaOverlay.
type DeltaStats struct {
	Revision        uint64 `json:"revision"`
	AddedEdges      int    `json:"addedEdges"`
	DeletedEdges    int    `json:"deletedEdges"`
	PatchedNodes    int    `json:"patchedNodes"`
	MaxAddedEdges   int    `json:"maxAddedEdges"`
	MaxDeletedEdges int    `json:"maxDeletedEdges"`
	MaxPatchedNodes int    `json:"maxPatchedNodes"`
}

// QueryOptions holds optional parameters for graph search and analytics queries.
type QueryOptions struct {
	Profile          string              `json:"profile,omitempty"`
	Direction        Direction           `json:"direction,omitempty"`
	MaxHops          *uint8              `json:"maxHops,omitempty"`
	MinHops          *uint8              `json:"minHops,omitempty"`
	CostCap          *float64            `json:"costCap,omitempty"`
	Limit            *int                `json:"limit,omitempty"`
	MaxCandidates    *int                `json:"maxCandidates,omitempty"`
	Budget           *uint64             `json:"budget,omitempty"`
	UsePotential     *bool               `json:"usePotential,omitempty"`
	IncludeAttrs     bool                `json:"includeAttrs,omitempty"`
	HubThreshold     *uint32             `json:"hubThreshold,omitempty"`
	AllowedTypes     *uint64             `json:"allowedTypes,omitempty"`
	EdgeTypes        []string            `json:"edgeTypes,omitempty"`
	AllowedLabels    []string            `json:"allowedLabels,omitempty"`
	ExcludeLabels    []string            `json:"excludeLabels,omitempty"`
	MinSeeds         *int                `json:"minSeeds,omitempty"`
	Alpha            *float64            `json:"alpha,omitempty"`
	Eps              *float64            `json:"eps,omitempty"`
	MaxPushes        *int                `json:"maxPushes,omitempty"`
	MinTs            *int64              `json:"minTs,omitempty"`
	MaxTs            *int64              `json:"maxTs,omitempty"`
	MinAmount        *float64            `json:"minAmount,omitempty"`
	MaxAmount        *float64            `json:"maxAmount,omitempty"`
	AllowedNodeCodes []uint32            `json:"allowedNodeCodes,omitempty"`
	MinNodeScore     *float32            `json:"minNodeScore,omitempty"`
	MaxNodeScore     *float32            `json:"maxNodeScore,omitempty"`
	NamedPredicates  []NamedHotPredicate `json:"namedPredicates,omitempty"`
	Predicate        *EdgePredicate      `json:"-"`
	Temporal         *TemporalBounds     `json:"temporal,omitempty"`
	HopTemplate      []HopStage          `json:"hopTemplate,omitempty"`
	HopTemplateSpec  string              `json:"-"`
}

func encodeOpts(opts *QueryOptions) (string, error) {
	if opts == nil {
		return "", nil
	}
	// Flatten optional Predicate struct and optional string HopTemplateSpec into the wire JSON.
	cp := *opts
	if cp.HopTemplateSpec != "" && len(cp.HopTemplate) > 0 {
		return "", errors.New("rgraph: cannot set both HopTemplate and HopTemplateSpec")
	}
	if cp.Predicate != nil {
		if cp.MinTs == nil {
			cp.MinTs = cp.Predicate.MinTs
		}
		if cp.MaxTs == nil {
			cp.MaxTs = cp.Predicate.MaxTs
		}
		if cp.MinAmount == nil {
			cp.MinAmount = cp.Predicate.MinAmount
		}
		if cp.MaxAmount == nil {
			cp.MaxAmount = cp.Predicate.MaxAmount
		}
		if cp.AllowedNodeCodes == nil {
			cp.AllowedNodeCodes = cp.Predicate.AllowedNodeCodes
		}
		if cp.MinNodeScore == nil {
			cp.MinNodeScore = cp.Predicate.MinNodeScore
		}
		if cp.MaxNodeScore == nil {
			cp.MaxNodeScore = cp.Predicate.MaxNodeScore
		}
		if len(cp.Predicate.Named) > 0 {
			merged := make([]NamedHotPredicate, 0, len(cp.NamedPredicates)+len(cp.Predicate.Named))
			merged = append(merged, cp.NamedPredicates...)
			merged = append(merged, cp.Predicate.Named...)
			cp.NamedPredicates = merged
		}
	}
	// Use pointer-to-slice fields on the wire struct so explicit non-nil empty allowlists
	// (e.g. `[]uint32{}` or `[]string{}`) serialize as `[]` rather than being dropped by `omitempty`.
	type wireOpts struct {
		Profile          string              `json:"profile,omitempty"`
		Direction        Direction           `json:"direction,omitempty"`
		MaxHops          *uint8              `json:"maxHops,omitempty"`
		MinHops          *uint8              `json:"minHops,omitempty"`
		CostCap          *float64            `json:"costCap,omitempty"`
		Limit            *int                `json:"limit,omitempty"`
		MaxCandidates    *int                `json:"maxCandidates,omitempty"`
		Budget           *uint64             `json:"budget,omitempty"`
		UsePotential     *bool               `json:"usePotential,omitempty"`
		IncludeAttrs     bool                `json:"includeAttrs,omitempty"`
		HubThreshold     *uint32             `json:"hubThreshold,omitempty"`
		AllowedTypes     *uint64             `json:"allowedTypes,omitempty"`
		EdgeTypes        *[]string           `json:"edgeTypes,omitempty"`
		AllowedLabels    *[]string           `json:"allowedLabels,omitempty"`
		ExcludeLabels    *[]string           `json:"excludeLabels,omitempty"`
		MinSeeds         *int                `json:"minSeeds,omitempty"`
		Alpha            *float64            `json:"alpha,omitempty"`
		Eps              *float64            `json:"eps,omitempty"`
		MaxPushes        *int                `json:"maxPushes,omitempty"`
		MinTs            *int64              `json:"minTs,omitempty"`
		MaxTs            *int64              `json:"maxTs,omitempty"`
		MinAmount        *float64            `json:"minAmount,omitempty"`
		MaxAmount        *float64            `json:"maxAmount,omitempty"`
		AllowedNodeCodes *[]uint32           `json:"allowedNodeCodes,omitempty"`
		MinNodeScore     *float32            `json:"minNodeScore,omitempty"`
		MaxNodeScore     *float32            `json:"maxNodeScore,omitempty"`
		NamedPredicates  []NamedHotPredicate `json:"namedPredicates,omitempty"`
		Temporal         *TemporalBounds     `json:"temporal,omitempty"`
		HopTemplate      any                 `json:"hopTemplate,omitempty"`
	}
	w := wireOpts{
		Profile:         cp.Profile,
		Direction:       cp.Direction,
		MaxHops:         cp.MaxHops,
		MinHops:         cp.MinHops,
		CostCap:         cp.CostCap,
		Limit:           cp.Limit,
		MaxCandidates:   cp.MaxCandidates,
		Budget:          cp.Budget,
		UsePotential:    cp.UsePotential,
		IncludeAttrs:    cp.IncludeAttrs,
		HubThreshold:    cp.HubThreshold,
		AllowedTypes:    cp.AllowedTypes,
		MinSeeds:        cp.MinSeeds,
		Alpha:           cp.Alpha,
		Eps:             cp.Eps,
		MaxPushes:       cp.MaxPushes,
		MinTs:           cp.MinTs,
		MaxTs:           cp.MaxTs,
		MinAmount:       cp.MinAmount,
		MaxAmount:       cp.MaxAmount,
		MinNodeScore:    cp.MinNodeScore,
		MaxNodeScore:    cp.MaxNodeScore,
		NamedPredicates: cp.NamedPredicates,
		Temporal:        cp.Temporal,
	}
	if cp.EdgeTypes != nil {
		s := cp.EdgeTypes
		w.EdgeTypes = &s
	}
	if cp.AllowedLabels != nil {
		s := cp.AllowedLabels
		w.AllowedLabels = &s
	}
	if cp.ExcludeLabels != nil {
		s := cp.ExcludeLabels
		w.ExcludeLabels = &s
	}
	if cp.AllowedNodeCodes != nil {
		s := cp.AllowedNodeCodes
		w.AllowedNodeCodes = &s
	}
	if cp.HopTemplateSpec != "" {
		w.HopTemplate = cp.HopTemplateSpec
	} else if len(cp.HopTemplate) > 0 {
		w.HopTemplate = cp.HopTemplate
	}
	b, err := json.Marshal(&w)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// LabelSpec describes a node label registered in a snapshot schema.
type LabelSpec struct {
	ID        uint8  `json:"id"`
	Name      string `json:"name"`
	Penalized bool   `json:"penalized"`
}

// EdgeTypeSpec describes an edge type registered in a snapshot schema.
type EdgeTypeSpec struct {
	ID            uint8    `json:"id"`
	Name          string   `json:"name"`
	BaseWeight    float64  `json:"baseWeight"`
	ReverseWeight *float64 `json:"reverseWeight,omitempty"`
	Directed      bool     `json:"directed"`
}

// ProfileSpec describes a named query profile in a snapshot schema.
type ProfileSpec struct {
	Name            string    `json:"name"`
	Direction       Direction `json:"direction"`
	MaxHops         uint8     `json:"maxHops"`
	DefaultCostCap  float64   `json:"defaultCostCap"`
	HubThreshold    uint32    `json:"hubThreshold"`
	ExemptEndpoints bool      `json:"exemptEndpoints"`
	AllowedTypes    uint64    `json:"allowedTypes"`
	MassLimits      int       `json:"massLimits"`
}

// Schema is the embedded schema of an RGRAPH01 snapshot.
type Schema struct {
	DegreePenaltyAlpha float64        `json:"degreePenaltyAlpha"`
	TieBreakEps        float64        `json:"tieBreakEps"`
	Symmetric          bool           `json:"symmetric"`
	Labels             []LabelSpec    `json:"labels"`
	EdgeTypes          []EdgeTypeSpec `json:"edgeTypes"`
	Profiles           []ProfileSpec  `json:"profiles"`
}

// SnapshotInfo summarizes provenance, memory footprint, and schema for a loaded snapshot.
type SnapshotInfo struct {
	Version     string `json:"version"`
	Dataset     string `json:"dataset"`
	CreatedAt   int64  `json:"createdAt"`
	NodeCount   uint32 `json:"nodeCount"`
	EdgeCount   uint64 `json:"edgeCount"`
	ArcCount    uint64 `json:"arcCount"`
	MappedBytes uint64 `json:"mappedBytes"`
	HotBytes    uint64 `json:"hotBytes"`
	TotalBytes  uint64 `json:"totalBytes"`
	OwnedBytes  uint64 `json:"ownedBytes"`
	Schema      Schema `json:"schema"`
}

// Node represents a single graph node with optional attributes.
type Node struct {
	ID     uint32 `json:"id"`
	Label  string `json:"label"`
	Key    string `json:"key"`
	Name   string `json:"name"`
	Degree uint32 `json:"degree"`
	Hop    *uint8 `json:"hop,omitempty"`
	Attrs  Attrs  `json:"attrs,omitempty"`
}

// Edge represents one hop or induced edge in query output.
type Edge struct {
	From    uint32 `json:"from"`
	To      uint32 `json:"to"`
	Type    string `json:"type"`
	Forward *bool  `json:"forward,omitempty"`
	Attrs   Attrs  `json:"attrs,omitempty"`
}

const maxInt64Float = float64(1 << 63)

func attrString(m Attrs, key string) (string, bool) {
	if m == nil {
		return "", false
	}
	v, ok := m[key]
	if !ok {
		return "", false
	}
	s, ok := v.(string)
	return s, ok
}

func attrInt(m Attrs, key string) (int64, bool) {
	if m == nil {
		return 0, false
	}
	v, ok := m[key]
	if !ok {
		return 0, false
	}
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint:
		if uint64(n) > math.MaxInt64 {
			return 0, false
		}
		return int64(n), true
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint64:
		if n > math.MaxInt64 {
			return 0, false
		}
		return int64(n), true
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) || math.Trunc(n) != n {
			return 0, false
		}
		if n < -maxInt64Float || n >= maxInt64Float {
			return 0, false
		}
		return int64(n), true
	case float32:
		f := float64(n)
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f {
			return 0, false
		}
		if f < -maxInt64Float || f >= maxInt64Float {
			return 0, false
		}
		return int64(f), true
	case json.Number:
		i, err := n.Int64()
		if err != nil {
			return 0, false
		}
		return i, true
	default:
		return 0, false
	}
}

func attrFloat(m Attrs, key string) (float64, bool) {
	if m == nil {
		return 0, false
	}
	v, ok := m[key]
	if !ok {
		return 0, false
	}
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int8:
		return float64(n), true
	case int16:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint8:
		return float64(n), true
	case uint16:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		if err != nil {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func attrBool(m Attrs, key string) (bool, bool) {
	if m == nil {
		return false, false
	}
	v, ok := m[key]
	if !ok {
		return false, false
	}
	b, ok := v.(bool)
	return b, ok
}

// AttrString returns the string attribute at key, or ("", false) if absent or not a string.
func (n Node) AttrString(key string) (string, bool) { return attrString(n.Attrs, key) }

// AttrInt returns the integer attribute at key (converting exact integral float64 values decoded
// from JSON), or (0, false) if absent, non-integral, out of int64 range, or not numeric.
func (n Node) AttrInt(key string) (int64, bool) { return attrInt(n.Attrs, key) }

// AttrFloat returns the numeric attribute at key as float64, or (0, false) if absent or non-numeric.
func (n Node) AttrFloat(key string) (float64, bool) { return attrFloat(n.Attrs, key) }

// AttrBool returns the boolean attribute at key, or (false, false) if absent or not a bool.
func (n Node) AttrBool(key string) (bool, bool) { return attrBool(n.Attrs, key) }

// AttrString returns the string attribute at key, or ("", false) if absent or not a string.
func (e Edge) AttrString(key string) (string, bool) { return attrString(e.Attrs, key) }

// AttrInt returns the integer attribute at key (converting exact integral float64 values decoded
// from JSON), or (0, false) if absent, non-integral, out of int64 range, or not numeric.
func (e Edge) AttrInt(key string) (int64, bool) { return attrInt(e.Attrs, key) }

// AttrFloat returns the numeric attribute at key as float64, or (0, false) if absent or non-numeric.
func (e Edge) AttrFloat(key string) (float64, bool) { return attrFloat(e.Attrs, key) }

// AttrBool returns the boolean attribute at key, or (false, false) if absent or not a bool.
func (e Edge) AttrBool(key string) (bool, bool) { return attrBool(e.Attrs, key) }

// Path represents a reconstructed weighted path.
type Path struct {
	Cost  float64 `json:"cost"`
	Hops  int     `json:"hops"`
	Nodes []Node  `json:"nodes"`
	Edges []Edge  `json:"edges"`
}

// SearchStats records work counters for a shortest-path or analytics search.
type SearchStats struct {
	Settled   uint64 `json:"settled"`
	Relaxed   uint64 `json:"relaxed"`
	Rounds    uint8  `json:"rounds"`
	Cancelled bool   `json:"cancelled"`
}

// YenStats records work counters for Yen's k-shortest-paths search.
type YenStats struct {
	SpurSearches    uint32 `json:"spurSearches"`
	Candidates      uint32 `json:"candidates"`
	Rejected        uint32 `json:"rejected"`
	Settled         uint64 `json:"settled"`
	Relaxed         uint64 `json:"relaxed"`
	BudgetExhausted bool   `json:"budgetExhausted"`
	PathLost        bool   `json:"pathLost"`
	Cancelled       bool   `json:"cancelled"`
}

// PairResult is returned by Snapshot.Pair.
type PairResult struct {
	Found bool        `json:"found"`
	Path  *Path       `json:"path"`
	Stats SearchStats `json:"stats"`
}

// YenResult is returned by Snapshot.Yens.
type YenResult struct {
	Paths []Path   `json:"paths"`
	Stats YenStats `json:"stats"`
}

// EnumerateResult is returned by Snapshot.Shortest and Snapshot.Pattern.
type EnumerateResult struct {
	Paths     []Path `json:"paths"`
	Truncated bool   `json:"truncated"`
	Cancelled bool   `json:"cancelled"`
	Relaxed   uint64 `json:"relaxed"`
	Rejected  uint64 `json:"rejected"`
}

// Neighbourhood is returned by Snapshot.Expand.
type Neighbourhood struct {
	NodeCount int    `json:"nodeCount"`
	EdgeCount int    `json:"edgeCount"`
	Truncated bool   `json:"truncated"`
	HubsHeld  uint64 `json:"hubsHeld"`
	Nodes     []Node `json:"nodes"`
	Edges     []Edge `json:"edges"`
}

// ReachEntry is a single reachable node in ReachResult.
type ReachEntry struct {
	Node Node    `json:"node"`
	Cost float64 `json:"cost"`
	Hops uint8   `json:"hops"`
}

// ReachResult is returned by Snapshot.Reach.
type ReachResult struct {
	Entries      []ReachEntry `json:"entries"`
	TotalReached int          `json:"totalReached"`
	Truncated    bool         `json:"truncated"`
	Stats        SearchStats  `json:"stats"`
}

// MeetLeg records one seed-to-bridge leg in MeetBridge.
type MeetLeg struct {
	Seed uint32  `json:"seed"`
	Cost float64 `json:"cost"`
	Hops uint8   `json:"hops"`
}

// MeetBridge describes a bridge node connecting multiple seeds.
type MeetBridge struct {
	Node         Node      `json:"node"`
	SeedsReached int       `json:"seedsReached"`
	TotalCost    float64   `json:"totalCost"`
	MaxCost      float64   `json:"maxCost"`
	MaxHops      uint8     `json:"maxHops"`
	Legs         []MeetLeg `json:"legs"`
}

// MeetResult is returned by Snapshot.Meet.
type MeetResult struct {
	Bridges         []MeetBridge `json:"bridges"`
	TotalCandidates int          `json:"totalCandidates"`
	Stats           SearchStats  `json:"stats"`
}

// CyclesResult is returned by Snapshot.Cycles.
type CyclesResult struct {
	Cycles    []Path `json:"cycles"`
	Truncated bool   `json:"truncated"`
	Cancelled bool   `json:"cancelled"`
	Relaxed   uint64 `json:"relaxed"`
}

// PPRScore is a single Personalized PageRank result entry.
type PPRScore struct {
	Node  Node    `json:"node"`
	Score float64 `json:"score"`
}

// PPRResult is returned by Snapshot.PPR.
type PPRResult struct {
	Scores      []PPRScore `json:"scores"`
	Pushes      uint64     `json:"pushes"`
	ResidualSum float64    `json:"residualSum"`
	Cancelled   bool       `json:"cancelled"`
}

// ComponentEntry describes one connected component root and size.
type ComponentEntry struct {
	Root Node   `json:"root"`
	Size uint32 `json:"size"`
}

// ComponentsResult is returned by Snapshot.Components.
type ComponentsResult struct {
	ComponentCount int              `json:"componentCount"`
	Isolated       uint64           `json:"isolated"`
	ElapsedMs      float64          `json:"elapsedMs"`
	Largest        []ComponentEntry `json:"largest"`
}

func defaultMaxSearchers() int {
	n := runtime.GOMAXPROCS(0)
	if n > 8 {
		n = 8
	}
	if n < 1 {
		n = 1
	}
	return n
}

// Snapshot wraps a loaded zero-copy RGRAPH01 snapshot and a goroutine-safe bounded channel pool
// of reusable Searcher arenas.
type Snapshot struct {
	lib           ffiLib
	mu            sync.RWMutex
	handle        uintptr
	closed        bool
	nodeCount     uint32
	edgeCount     uint64
	maxDenseBytes uint64

	searchers chan uintptr
}

func newSnapshot(lib ffiLib, handle uintptr, opts *OpenOptions) *Snapshot {
	nc := lib.nodeCount(handle)
	ec := lib.edgeCount(handle)
	maxSearchers := defaultMaxSearchers()
	var maxDenseBytes uint64
	if opts != nil {
		if opts.MaxSearchers > 0 {
			maxSearchers = opts.MaxSearchers
		}
		maxDenseBytes = opts.MaxDenseBytes
	}
	ch := make(chan uintptr, maxSearchers)
	for i := 0; i < maxSearchers; i++ {
		ch <- 0
	}
	s := &Snapshot{
		lib:           lib,
		handle:        handle,
		nodeCount:     nc,
		edgeCount:     ec,
		maxDenseBytes: maxDenseBytes,
		searchers:     ch,
	}
	runtime.SetFinalizer(s, (*Snapshot).Close)
	return s
}

// OpenSnapshot maps an RGRAPH01 snapshot file zero-copy from disk.
func OpenSnapshot(path string, verify bool) (*Snapshot, error) {
	lib, err := loadDefaultLib()
	if err != nil {
		return nil, err
	}
	h, err := lib.openSnapshot(path, verify)
	if err != nil {
		return nil, err
	}
	return newSnapshot(lib, h, nil), nil
}

// OpenSnapshotWithOptions maps an RGRAPH01 snapshot file with explicit verification mode,
// paged dense arena cap, and bounded searcher pool size.
func OpenSnapshotWithOptions(path string, opts *OpenOptions) (*Snapshot, error) {
	lib, err := loadDefaultLib()
	if err != nil {
		return nil, err
	}
	mode := VerifyStructural
	if opts != nil {
		mode = opts.VerifyMode
	}
	h, err := lib.openSnapshotWithMode(path, uint8(mode))
	if err != nil {
		return nil, err
	}
	return newSnapshot(lib, h, opts), nil
}

// OpenSnapshotBytes loads an RGRAPH01 snapshot from an in-memory byte slice.
func OpenSnapshotBytes(data []byte, verify bool) (*Snapshot, error) {
	lib, err := loadDefaultLib()
	if err != nil {
		return nil, err
	}
	h, err := lib.openSnapshotBytes(data, verify)
	if err != nil {
		return nil, err
	}
	return newSnapshot(lib, h, nil), nil
}

// NodeCount returns the number of nodes in the snapshot.
func (s *Snapshot) NodeCount() uint32 { return s.nodeCount }

// EdgeCount returns the number of stored edges in the snapshot.
func (s *Snapshot) EdgeCount() uint64 { return s.edgeCount }

// Warm prefaults hot CSR arrays into OS page cache.
func (s *Snapshot) Warm() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	s.lib.warmSnapshot(s.handle)
	return nil
}

// WarmHybrid advises random access on large CSR arrays and prefaults only tiny index headers.
func (s *Snapshot) WarmHybrid() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	s.lib.warmHybridSnapshot(s.handle)
	return nil
}

// Close releases all pooled Searcher arenas and closes the underlying snapshot handle.
func (s *Snapshot) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	runtime.SetFinalizer(s, nil)

	if s.searchers != nil {
		close(s.searchers)
		for h := range s.searchers {
			if h != 0 {
				s.lib.searcherFree(h)
			}
		}
		s.searchers = nil
	}

	s.lib.closeSnapshot(s.handle)
	s.handle = 0
	return nil
}

func (s *Snapshot) withCancel(ctx context.Context, fn func(cancel uintptr) (string, error)) (string, error) {
	if ctx == nil || ctx.Done() == nil {
		return fn(0)
	}
	tok := s.lib.cancelNew()

	if ctx.Err() != nil {
		defer s.lib.cancelFree(tok)
		s.lib.cancelTrigger(tok)
		return fn(tok)
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		select {
		case <-ctx.Done():
			s.lib.cancelTrigger(tok)
		case <-done:
		}
	}()
	defer func() {
		close(done)
		wg.Wait()
		s.lib.cancelFree(tok)
	}()

	return fn(tok)
}

func clampUintptr(v uint64) uintptr {
	maxPtr := uint64(^uintptr(0))
	if v > maxPtr {
		return ^uintptr(0)
	}
	return uintptr(v)
}

func (s *Snapshot) withSearcher(ctx context.Context, fn func(sc uintptr) (string, error)) (string, error) {
	var h uintptr
	select {
	case h = <-s.searchers:
	default:
		if ctx != nil && ctx.Done() != nil {
			select {
			case h = <-s.searchers:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		} else {
			h = <-s.searchers
		}
	}
	if h == 0 {
		h = s.lib.searcherNew(s.nodeCount)
		if h == 0 {
			s.searchers <- 0
			return "", errors.New("rgraph: failed to allocate native searcher")
		}
		if s.maxDenseBytes > 0 {
			s.lib.searcherSetMaxDenseBytes(h, clampUintptr(s.maxDenseBytes))
		}
	}
	defer func() {
		s.lib.searcherRelease(h)
		s.searchers <- h
	}()
	return fn(h)
}

// Info returns snapshot provenance, memory footprint, and embedded schema.
func (s *Snapshot) Info() (*SnapshotInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	raw, err := s.lib.infoJSON(s.handle)
	if err != nil {
		return nil, err
	}
	var out SnapshotInfo
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Schema returns the embedded snapshot schema.
func (s *Snapshot) Schema() (*Schema, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	raw, err := s.lib.schemaJSON(s.handle)
	if err != nil {
		return nil, err
	}
	var out Schema
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ResolveRef resolves "Label:key", a raw key, or "#id" to a dense NodeId.
func (s *Snapshot) ResolveRef(spec string) (uint32, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return 0, false, ErrClosed
	}
	return s.lib.resolveRef(s.handle, spec)
}

// Node fetches metadata and optional attributes for nodeID.
func (s *Snapshot) Node(nodeID uint32, includeAttrs bool) (*Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	raw, err := s.lib.nodeJSON(s.handle, nodeID, includeAttrs)
	if err != nil {
		return nil, err
	}
	var out Node
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// SearchNodes performs case-insensitive substring search over node keys and display names.
func (s *Snapshot) SearchNodes(ctx context.Context, query, label string, limit uint32, sortByDegree, includeAttrs bool) ([]Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	raw, err := s.withCancel(ctx, func(cancel uintptr) (string, error) {
		return s.lib.searchNodesJSON(s.handle, query, label, limit, sortByDegree, includeAttrs, cancel)
	})
	if err != nil {
		return nil, err
	}
	var out []Node
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	return out, nil
}

// ApplyDelta transactionally applies edge additions, base-edge tombstones, and node attribute
// patches onto this snapshot's live CDC DeltaOverlay.
func (s *Snapshot) ApplyDelta(mutation *DeltaMutation) (*DeltaStats, error) {
	if mutation == nil {
		return s.DeltaStats()
	}
	payload, err := json.Marshal(mutation)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	raw, err := s.lib.deltaApplyJSON(s.handle, string(payload))
	if err != nil {
		return nil, err
	}
	var out DeltaStats
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// DeltaStats returns current revision, counts, and limits for this snapshot's DeltaOverlay.
func (s *Snapshot) DeltaStats() (*DeltaStats, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	raw, err := s.lib.deltaStatsJSON(s.handle)
	if err != nil {
		return nil, err
	}
	var out DeltaStats
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ClearDelta removes all added edges, tombstones, and node attribute patches from this snapshot's DeltaOverlay.
func (s *Snapshot) ClearDelta() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	return s.lib.deltaClear(s.handle)
}

// Pair runs a hop-constrained weighted shortest-path query from source to target.
func (s *Snapshot) Pair(ctx context.Context, source, target uint32, opts *QueryOptions) (*PairResult, error) {
	optsJSON, err := encodeOpts(opts)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	raw, err := s.withCancel(ctx, func(cancel uintptr) (string, error) {
		return s.withSearcher(ctx, func(sc uintptr) (string, error) {
			return s.lib.pairJSON(s.handle, sc, source, target, optsJSON, cancel)
		})
	})
	if err != nil {
		return nil, err
	}
	var out PairResult
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Yens runs Yen's k-shortest simple paths query from source to target.
func (s *Snapshot) Yens(ctx context.Context, source, target, k uint32, opts *QueryOptions) (*YenResult, error) {
	optsJSON, err := encodeOpts(opts)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	raw, err := s.withCancel(ctx, func(cancel uintptr) (string, error) {
		return s.withSearcher(ctx, func(sc uintptr) (string, error) {
			return s.lib.yensJSON(s.handle, sc, source, target, k, optsJSON, cancel)
		})
	})
	if err != nil {
		return nil, err
	}
	var out YenResult
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Shortest enumerates all minimum-hop shortest simple paths from source to target.
func (s *Snapshot) Shortest(ctx context.Context, source, target uint32, opts *QueryOptions) (*EnumerateResult, error) {
	optsJSON, err := encodeOpts(opts)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	raw, err := s.withCancel(ctx, func(cancel uintptr) (string, error) {
		return s.lib.shortestJSON(s.handle, source, target, optsJSON, cancel)
	})
	if err != nil {
		return nil, err
	}
	var out EnumerateResult
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Pattern enumerates simple paths within [MinHops..=MaxHops] from source to target.
func (s *Snapshot) Pattern(ctx context.Context, source, target uint32, opts *QueryOptions) (*EnumerateResult, error) {
	optsJSON, err := encodeOpts(opts)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	raw, err := s.withCancel(ctx, func(cancel uintptr) (string, error) {
		return s.lib.patternJSON(s.handle, source, target, optsJSON, cancel)
	})
	if err != nil {
		return nil, err
	}
	var out EnumerateResult
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Expand computes the deterministic depth-hop induced neighbourhood around source.
func (s *Snapshot) Expand(ctx context.Context, source uint32, depth uint8, limit uint32, opts *QueryOptions) (*Neighbourhood, error) {
	optsJSON, err := encodeOpts(opts)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	raw, err := s.withCancel(ctx, func(cancel uintptr) (string, error) {
		return s.lib.expandJSON(s.handle, source, depth, limit, optsJSON, cancel)
	})
	if err != nil {
		return nil, err
	}
	var out Neighbourhood
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Reach runs bounded single-source shortest-path reachability from source.
func (s *Snapshot) Reach(ctx context.Context, source uint32, opts *QueryOptions) (*ReachResult, error) {
	optsJSON, err := encodeOpts(opts)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	raw, err := s.withCancel(ctx, func(cancel uintptr) (string, error) {
		return s.withSearcher(ctx, func(sc uintptr) (string, error) {
			return s.lib.reachJSON(s.handle, sc, source, optsJSON, cancel)
		})
	})
	if err != nil {
		return nil, err
	}
	var out ReachResult
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Meet discovers bridge / meeting-point nodes reachable from multiple seed entities.
func (s *Snapshot) Meet(ctx context.Context, seeds []uint32, opts *QueryOptions) (*MeetResult, error) {
	optsJSON, err := encodeOpts(opts)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	raw, err := s.withCancel(ctx, func(cancel uintptr) (string, error) {
		return s.withSearcher(ctx, func(sc uintptr) (string, error) {
			return s.lib.meetJSON(s.handle, sc, seeds, optsJSON, cancel)
		})
	})
	if err != nil {
		return nil, err
	}
	var out MeetResult
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Cycles detects bounded simple cycles starting and ending at seed.
func (s *Snapshot) Cycles(ctx context.Context, seed uint32, opts *QueryOptions) (*CyclesResult, error) {
	optsJSON, err := encodeOpts(opts)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	raw, err := s.withCancel(ctx, func(cancel uintptr) (string, error) {
		return s.lib.cyclesJSON(s.handle, seed, optsJSON, cancel)
	})
	if err != nil {
		return nil, err
	}
	var out CyclesResult
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// PPR computes Local Push Personalized PageRank around seeds.
func (s *Snapshot) PPR(ctx context.Context, seeds []uint32, opts *QueryOptions) (*PPRResult, error) {
	optsJSON, err := encodeOpts(opts)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	raw, err := s.withCancel(ctx, func(cancel uintptr) (string, error) {
		return s.lib.pprJSON(s.handle, seeds, optsJSON, cancel)
	})
	if err != nil {
		return nil, err
	}
	var out PPRResult
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Components computes weakly connected components summary.
func (s *Snapshot) Components(ctx context.Context, top uint32, opts *QueryOptions) (*ComponentsResult, error) {
	optsJSON, err := encodeOpts(opts)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	raw, err := s.withCancel(ctx, func(cancel uintptr) (string, error) {
		return s.lib.componentsJSON(s.handle, top, optsJSON, cancel)
	})
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	var out ComponentsResult
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	return &out, nil
}
