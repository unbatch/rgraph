package rgraph_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	rgraph "github.com/unbatch/rgraph/bindings/go"
)

func buildTestSnapshot(t *testing.T) string {
	t.Helper()
	if envSnap := os.Getenv("RGRAPH_TEST_SNAPSHOT"); envSnap != "" {
		return envSnap
	}

	outPath := filepath.Join(t.TempDir(), "example.rgraph")
	repoRoot := filepath.Join("..", "..")
	nodesCSV := filepath.Join(repoRoot, "examples", "nodes.csv")
	edgesCSV := filepath.Join(repoRoot, "examples", "edges.csv")
	schemaToml := filepath.Join(repoRoot, "examples", "schema.toml")

	binName := "rgraph"
	if runtime.GOOS == "windows" {
		binName = "rgraph.exe"
	}

	var cmd *exec.Cmd
	candidates := []string{
		filepath.Join(repoRoot, "target", "release", binName),
		filepath.Join(repoRoot, "target", "debug", binName),
	}
	for _, cand := range candidates {
		if _, err := os.Stat(cand); err == nil {
			cmd = exec.Command(cand, "import", "--nodes", nodesCSV, "--edges", edgesCSV, "--schema", schemaToml, "--out", outPath)
			break
		}
	}
	if cmd == nil {
		cmd = exec.Command("cargo", "run", "--quiet", "-p", "rgraph-cli", "--", "import", "--nodes", nodesCSV, "--edges", edgesCSV, "--schema", schemaToml, "--out", outPath)
		cmd.Dir = repoRoot
	}

	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("failed to build test snapshot: %v\n%s", err, string(out))
	}
	return outPath
}

func u8ptr(v uint8) *uint8       { return &v }
func i64ptr(v int64) *int64      { return &v }
func f64ptr(v float64) *float64  { return &v }
func intptr(v int) *int          { return &v }

func TestSnapshotEndToEnd(t *testing.T) {
	snapPath := buildTestSnapshot(t)
	ctx := context.Background()

	snap, err := rgraph.OpenSnapshot(snapPath, true)
	if err != nil {
		t.Fatalf("OpenSnapshot: %v", err)
	}
	defer func() {
		if err := snap.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	if err := snap.Warm(); err != nil {
		t.Fatalf("Warm: %v", err)
	}
	if snap.NodeCount() != 8 || snap.EdgeCount() != 9 {
		t.Fatalf("unexpected dimensions: nodes=%d edges=%d", snap.NodeCount(), snap.EdgeCount())
	}

	// OpenSnapshotBytes parity check.
	rawBytes, err := os.ReadFile(snapPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	memSnap, err := rgraph.OpenSnapshotBytes(rawBytes, true)
	if err != nil {
		t.Fatalf("OpenSnapshotBytes: %v", err)
	}
	if memSnap.NodeCount() != 8 || memSnap.EdgeCount() != 9 {
		t.Fatalf("memSnap unexpected dimensions: nodes=%d edges=%d", memSnap.NodeCount(), memSnap.EdgeCount())
	}
	_ = memSnap.Close()

	info, err := snap.Info()
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if info.NodeCount != 8 || info.EdgeCount != 9 {
		t.Fatalf("Info mismatch: %+v", info)
	}

	schema, err := snap.Schema()
	if err != nil {
		t.Fatalf("Schema: %v", err)
	}
	if len(schema.Labels) != 5 || len(schema.EdgeTypes) != 7 || len(schema.Profiles) != 3 {
		t.Fatalf("Schema mismatch: labels=%d edges=%d profiles=%d", len(schema.Labels), len(schema.EdgeTypes), len(schema.Profiles))
	}

	alice, ok, err := snap.ResolveRef("Person:p_alice")
	if err != nil || !ok {
		t.Fatalf("ResolveRef(p_alice): ok=%v err=%v", ok, err)
	}
	bob, ok, err := snap.ResolveRef("p_bob")
	if err != nil || !ok {
		t.Fatalf("ResolveRef(p_bob): ok=%v err=%v", ok, err)
	}
	carol, ok, err := snap.ResolveRef("p_carol")
	if err != nil || !ok {
		t.Fatalf("ResolveRef(p_carol): ok=%v err=%v", ok, err)
	}
	if _, found, err := snap.ResolveRef("nonexistent_key"); err != nil || found {
		t.Fatalf("expected not found for nonexistent_key, got found=%v err=%v", found, err)
	}

	aliceNode, err := snap.Node(alice, true)
	if err != nil {
		t.Fatalf("Node: %v", err)
	}
	if aliceNode.Key != "p_alice" || aliceNode.Attrs["country"] != "US" {
		t.Fatalf("unexpected alice node: %+v", aliceNode)
	}

	foundNodes, err := snap.SearchNodes(ctx, "acme", "Organization", 10, false, true)
	if err != nil {
		t.Fatalf("SearchNodes: %v", err)
	}
	if len(foundNodes) != 1 || foundNodes[0].Key != "org_acme" {
		t.Fatalf("unexpected SearchNodes: %+v", foundNodes)
	}

	opts := &rgraph.QueryOptions{
		Profile:      "default",
		MaxHops:      u8ptr(6),
		CostCap:      f64ptr(20.0),
		IncludeAttrs: true,
	}

	pair, err := snap.Pair(ctx, alice, carol, opts)
	if err != nil {
		t.Fatalf("Pair: %v", err)
	}
	if !pair.Found || pair.Path == nil || pair.Path.Hops != 3 {
		t.Fatalf("unexpected Pair result: %+v", pair)
	}

	yens, err := snap.Yens(ctx, alice, bob, 3, opts)
	if err != nil {
		t.Fatalf("Yens: %v", err)
	}
	if len(yens.Paths) < 2 {
		t.Fatalf("expected >= 2 yen paths between alice and bob, got %d", len(yens.Paths))
	}

	shortest, err := snap.Shortest(ctx, alice, bob, opts)
	if err != nil {
		t.Fatalf("Shortest: %v", err)
	}
	if len(shortest.Paths) < 1 || shortest.Paths[0].Hops != 1 {
		t.Fatalf("unexpected Shortest: %+v", shortest)
	}

	pattern, err := snap.Pattern(ctx, alice, bob, &rgraph.QueryOptions{MinHops: u8ptr(2), MaxHops: u8ptr(3), Limit: intptr(10)})
	if err != nil {
		t.Fatalf("Pattern: %v", err)
	}
	if len(pattern.Paths) < 2 {
		t.Fatalf("expected >= 2 pattern paths of length 2..3, got %d", len(pattern.Paths))
	}

	exp, err := snap.Expand(ctx, alice, 2, 50, opts)
	if err != nil {
		t.Fatalf("Expand: %v", err)
	}
	if exp.NodeCount < 5 || exp.EdgeCount < 5 {
		t.Fatalf("unexpected Expand: nodes=%d edges=%d", exp.NodeCount, exp.EdgeCount)
	}

	reach, err := snap.Reach(ctx, alice, opts)
	if err != nil {
		t.Fatalf("Reach: %v", err)
	}
	if reach.TotalReached != 7 {
		t.Fatalf("expected 7 reachable nodes from alice, got %d", reach.TotalReached)
	}

	meet, err := snap.Meet(ctx, []uint32{alice, bob}, opts)
	if err != nil {
		t.Fatalf("Meet: %v", err)
	}
	if len(meet.Bridges) < 2 {
		t.Fatalf("expected >= 2 bridges between alice & bob (org_acme, dev_01), got %d", len(meet.Bridges))
	}

	cyc, err := snap.Cycles(ctx, alice, &rgraph.QueryOptions{MinHops: u8ptr(3), MaxHops: u8ptr(4), CostCap: f64ptr(20.0)})
	if err != nil {
		t.Fatalf("Cycles: %v", err)
	}
	if len(cyc.Cycles) < 2 {
		t.Fatalf("expected >= 2 cycles through alice, got %d", len(cyc.Cycles))
	}

	ppr, err := snap.PPR(ctx, []uint32{alice}, &rgraph.QueryOptions{Alpha: f64ptr(0.15), Eps: f64ptr(1e-4), Limit: intptr(10)})
	if err != nil {
		t.Fatalf("PPR: %v", err)
	}
	if len(ppr.Scores) == 0 || ppr.Pushes == 0 {
		t.Fatalf("unexpected PPR: %+v", ppr)
	}

	comp, err := snap.Components(ctx, 5, nil)
	if err != nil {
		t.Fatalf("Components: %v", err)
	}
	if comp.ComponentCount != 1 || comp.Isolated != 0 {
		t.Fatalf("unexpected Components: %+v", comp)
	}
}

func TestContextCancellationAndConcurrency(t *testing.T) {
	snapPath := buildTestSnapshot(t)
	snap, err := rgraph.OpenSnapshot(snapPath, false)
	if err != nil {
		t.Fatalf("OpenSnapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()

	alice, _, _ := snap.ResolveRef("p_alice")
	carol, _, _ := snap.ResolveRef("p_carol")

	// 1. Pre-cancelled context must propagate through rgraph_cancel_trigger.
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	pairRes, err := snap.Pair(cancelledCtx, alice, carol, nil)
	if err != nil {
		t.Fatalf("cancelled Pair returned unexpected error: %v", err)
	}
	if !pairRes.Stats.Cancelled || pairRes.Found {
		t.Fatalf("expected cancelled Pair result, got %+v", pairRes)
	}

	if _, err := snap.Components(cancelledCtx, 5, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancelled Components to return context.Canceled, got %v", err)
	}

	// 2. Concurrent goroutines sharing one Snapshot + sync.Pool of Searcher arenas.
	const workers = 16
	const iters = 25
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			bg := context.Background()
			for i := 0; i < iters; i++ {
				p, err := snap.Pair(bg, alice, carol, nil)
				if err != nil {
					errCh <- err
					return
				}
				if !p.Found {
					errCh <- rgraph.ErrClosed
					return
				}
				if _, err := snap.Reach(bg, alice, nil); err != nil {
					errCh <- err
					return
				}
				if _, err := snap.PPR(bg, []uint32{alice}, nil); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent worker error: %v", err)
	}

	// 3. Force GC cycles so sync.Pool evicts idle searchers and finalizers reclaim them safely,
	// then verify queries and Go-escaped JSON options (`&` -> `\u0026`) still work cleanly.
	runtime.GC()
	runtime.GC()
	if res, err := snap.Pair(context.Background(), alice, carol, nil); err != nil || !res.Found {
		t.Fatalf("Pair after GC eviction failed: res=%+v err=%v", res, err)
	}
	if _, err := snap.Pair(context.Background(), alice, carol, &rgraph.QueryOptions{Profile: "unknown&profile"}); err == nil {
		t.Fatalf("expected error for unknown profile containing '&'")
	}

	// 4. Closing is idempotent and subsequent queries fail cleanly with ErrClosed.
	if err := snap.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := snap.Info(); err != rgraph.ErrClosed {
		t.Fatalf("expected ErrClosed after Close, got %v", err)
	}
}

func TestQueryOptionsHotColumnSerializationAndNulRejection(t *testing.T) {
	// 1. Verify hot-column fields serialize with exact camelCase keys matching rgraph-ffi.
	opts := &rgraph.QueryOptions{
		Direction: "schema_reverse",
		MinTs:     i64ptr(1_700_000_000),
		MaxTs:     i64ptr(1_700_086_400),
		MinAmount: f64ptr(100.5),
		MaxAmount: f64ptr(9999.25),
	}
	raw, err := json.Marshal(opts)
	if err != nil {
		t.Fatalf("json.Marshal(QueryOptions): %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if decoded["direction"] != "schema_reverse" {
		t.Fatalf("unexpected direction: %v", decoded["direction"])
	}
	if decoded["minTs"] != float64(1_700_000_000) || decoded["maxTs"] != float64(1_700_086_400) {
		t.Fatalf("unexpected ts fields: %v", decoded)
	}
	if decoded["minAmount"] != 100.5 || decoded["maxAmount"] != 9999.25 {
		t.Fatalf("unexpected amount fields: %v", decoded)
	}

	// Empty QueryOptions must omit all optional hot-column fields.
	emptyRaw, err := json.Marshal(&rgraph.QueryOptions{})
	if err != nil {
		t.Fatalf("json.Marshal empty: %v", err)
	}
	if string(emptyRaw) != "{}" {
		t.Fatalf("expected empty JSON object, got %s", string(emptyRaw))
	}

	// 2. End-to-end validation of hot-column bounds & interior-NUL rejection through FFI.
	snapPath := buildTestSnapshot(t)
	if _, err := rgraph.OpenSnapshot("invalid\x00path.rgraph", false); err == nil || !strings.Contains(err.Error(), "NUL") {
		t.Fatalf("expected interior NUL error from OpenSnapshot, got %v", err)
	}

	snap, err := rgraph.OpenSnapshot(snapPath, false)
	if err != nil {
		t.Fatalf("OpenSnapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()

	if _, _, err := snap.ResolveRef("Person:p_\x00alice"); err == nil || !strings.Contains(err.Error(), "NUL") {
		t.Fatalf("expected interior NUL error from ResolveRef, got %v", err)
	}
	if _, err := snap.SearchNodes(context.Background(), "ac\x00me", "", 10, false, false); err == nil || !strings.Contains(err.Error(), "NUL") {
		t.Fatalf("expected interior NUL error from SearchNodes query, got %v", err)
	}
	if _, err := snap.SearchNodes(context.Background(), "acme", "Org\x00", 10, false, false); err == nil || !strings.Contains(err.Error(), "NUL") {
		t.Fatalf("expected interior NUL error from SearchNodes label, got %v", err)
	}

	alice, _, _ := snap.ResolveRef("p_alice")
	bob, _, _ := snap.ResolveRef("p_bob")
	// Contradictory minTs > maxTs must be rejected by rgraph-ffi.
	if _, err := snap.Pair(context.Background(), alice, bob, &rgraph.QueryOptions{
		MinTs: i64ptr(500),
		MaxTs: i64ptr(100),
	}); err == nil {
		t.Fatalf("expected error for minTs > maxTs")
	}
	// Valid schema_reverse direction must succeed through rgraph-ffi.
	if _, err := snap.Pair(context.Background(), alice, bob, &rgraph.QueryOptions{
		Direction: "schema_reverse",
	}); err != nil {
		t.Fatalf("Pair with schema_reverse failed: %v", err)
	}
}

func TestV04ParityPredicateTemporalHopTemplateAndDelta(t *testing.T) {
	snapPath := buildTestSnapshot(t)
	ctx := context.Background()

	snap, err := rgraph.OpenSnapshot(snapPath, true)
	if err != nil {
		t.Fatalf("OpenSnapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()

	alice, ok, err := snap.ResolveRef("p_alice")
	if err != nil || !ok {
		t.Fatalf("ResolveRef(p_alice): ok=%v err=%v", ok, err)
	}
	bob, ok, err := snap.ResolveRef("p_bob")
	if err != nil || !ok {
		t.Fatalf("ResolveRef(p_bob): ok=%v err=%v", ok, err)
	}
	carol, ok, err := snap.ResolveRef("p_carol")
	if err != nil || !ok {
		t.Fatalf("ResolveRef(p_carol): ok=%v err=%v", ok, err)
	}

	// 1. EdgePredicate: minAmount=5000 filters out direct p_alice->p_bob (2500),
	//    forcing the 2-hop p_alice->org_acme->p_bob path (50000, 8500).
	predRes, err := snap.Pair(ctx, alice, bob, &rgraph.QueryOptions{
		Predicate: &rgraph.EdgePredicate{
			MinAmount: f64ptr(5000.0),
		},
	})
	if err != nil {
		t.Fatalf("Pair with EdgePredicate failed: %v", err)
	}
	if !predRes.Found || predRes.Path == nil || predRes.Path.Hops != 2 {
		t.Fatalf("expected 2-hop path under minAmount=5000, got %+v", predRes)
	}

	// 2. TemporalBounds: p_alice->acc_1001->acc_2002->p_carol has ts 1700000400, 1700001800, 1700002400.
	//    MaxGap=2000 succeeds; MaxGap=1000 blocks the 1400s step.
	tempOk, err := snap.Pair(ctx, alice, carol, &rgraph.QueryOptions{
		Temporal: &rgraph.TemporalBounds{
			Monotonic: true,
			MaxGap:    i64ptr(2000),
		},
	})
	if err != nil {
		t.Fatalf("Pair with TemporalBounds (2000s) failed: %v", err)
	}
	if !tempOk.Found || tempOk.Path == nil || tempOk.Path.Hops != 3 {
		t.Fatalf("expected 3-hop temporal path, got %+v", tempOk)
	}

	tempBlocked, err := snap.Pair(ctx, alice, carol, &rgraph.QueryOptions{
		Temporal: &rgraph.TemporalBounds{
			Monotonic: true,
			MaxGap:    i64ptr(1000),
		},
	})
	if err != nil {
		t.Fatalf("Pair with TemporalBounds (1000s) failed: %v", err)
	}
	if tempBlocked.Found {
		t.Fatalf("expected no temporal path under maxGap=1000, got %+v", tempBlocked)
	}

	// 3. HopTemplate (both structured []HopStage and string HopTemplateSpec).
	tplRes, err := snap.Pair(ctx, alice, carol, &rgraph.QueryOptions{
		HopTemplate: []rgraph.HopStage{
			{EdgeTypes: []string{"HAS_ACCOUNT"}},
			{EdgeTypes: []string{"TRANSFERS_TO"}},
			{EdgeTypes: []string{"HAS_ACCOUNT"}},
		},
	})
	if err != nil {
		t.Fatalf("Pair with HopTemplate stages failed: %v", err)
	}
	if !tplRes.Found || tplRes.Path == nil || tplRes.Path.Hops != 3 {
		t.Fatalf("expected 3-hop template path, got %+v", tplRes)
	}

	tplStrRes, err := snap.Pair(ctx, alice, carol, &rgraph.QueryOptions{
		HopTemplateSpec: "HAS_ACCOUNT,TRANSFERS_TO,HAS_ACCOUNT",
	})
	if err != nil {
		t.Fatalf("Pair with HopTemplateSpec failed: %v", err)
	}
	if !tplStrRes.Found || tplStrRes.Path == nil || tplStrRes.Path.Hops != 3 {
		t.Fatalf("expected 3-hop template string path, got %+v", tplStrRes)
	}

	// Non-matching template must not find a path.
	tplMiss, err := snap.Pair(ctx, alice, carol, &rgraph.QueryOptions{
		HopTemplateSpec: "KNOWS,KNOWS",
	})
	if err != nil {
		t.Fatalf("Pair with non-matching HopTemplateSpec failed: %v", err)
	}
	if tplMiss.Found {
		t.Fatalf("expected no path for KNOWS>KNOWS, got %+v", tplMiss)
	}

	// 4. DeltaOverlay: add direct edge alice->carol, delete alice->bob KNOWS, patch alice attrs.
	w := float32(0.5)
	stats, err := snap.ApplyDelta(&rgraph.DeltaMutation{
		AddEdges: []rgraph.DeltaAddEdge{
			{
				From:      "p_alice",
				To:        "p_carol",
				EdgeType:  "KNOWS",
				Weight:    &w,
				Timestamp: i64ptr(1700005000),
				Amount:    f64ptr(9999.0),
			},
		},
		DeleteEdges: []rgraph.DeltaDeleteEdge{
			{
				From:     "p_alice",
				To:       "p_bob",
				EdgeType: "KNOWS",
			},
		},
		PatchNodes: []rgraph.DeltaPatchNode{
			{
				Node:  "p_alice",
				Attrs: map[string]any{"tier": "vip"},
			},
		},
	})
	if err != nil {
		t.Fatalf("ApplyDelta failed: %v", err)
	}
	if stats.AddedEdges != 1 || stats.DeletedEdges != 1 || stats.PatchedNodes != 1 {
		t.Fatalf("unexpected DeltaStats: %+v", stats)
	}

	gotStats, err := snap.DeltaStats()
	if err != nil {
		t.Fatalf("DeltaStats failed: %v", err)
	}
	if gotStats.AddedEdges != stats.AddedEdges || gotStats.DeletedEdges != 1 {
		t.Fatalf("DeltaStats mismatch: %+v", gotStats)
	}

	// Pair alice->carol now takes the 1-hop delta edge and hydrates patched node attrs.
	deltaPair, err := snap.Pair(ctx, alice, carol, &rgraph.QueryOptions{IncludeAttrs: true})
	if err != nil {
		t.Fatalf("Pair under delta failed: %v", err)
	}
	if !deltaPair.Found || deltaPair.Path == nil || deltaPair.Path.Hops != 1 {
		t.Fatalf("expected 1-hop delta path alice->carol, got %+v", deltaPair)
	}
	if deltaPair.Path.Nodes[0].Attrs["tier"] != "vip" {
		t.Fatalf("expected patched node attr tier=vip, got %+v", deltaPair.Path.Nodes[0].Attrs)
	}

	// Deleted direct edge alice->bob forces a 2-hop path.
	deltaBob, err := snap.Pair(ctx, alice, bob, nil)
	if err != nil {
		t.Fatalf("Pair alice->bob under delta failed: %v", err)
	}
	if !deltaBob.Found || deltaBob.Path == nil || deltaBob.Path.Hops != 2 {
		t.Fatalf("expected 2-hop path alice->bob after deleting KNOWS, got %+v", deltaBob)
	}

	// ClearDelta restores base snapshot and advances revision monotonically.
	revBeforeClear := stats.Revision
	if err := snap.ClearDelta(); err != nil {
		t.Fatalf("ClearDelta failed: %v", err)
	}
	clearedStats, err := snap.DeltaStats()
	if err != nil {
		t.Fatalf("DeltaStats after clear failed: %v", err)
	}
	if clearedStats.AddedEdges != 0 || clearedStats.DeletedEdges != 0 || clearedStats.PatchedNodes != 0 {
		t.Fatalf("expected empty DeltaStats after clear, got %+v", clearedStats)
	}
	if clearedStats.Revision <= revBeforeClear {
		t.Fatalf("expected ClearDelta to advance revision past %d, got %d", revBeforeClear, clearedStats.Revision)
	}
	// Unsupported chronological temporal constraint on Reach must return an explicit error (never silently ignored).
	if _, err := snap.Reach(ctx, alice, &rgraph.QueryOptions{
		Temporal: &rgraph.TemporalBounds{Monotonic: true},
	}); err == nil {
		t.Fatalf("expected error for monotonic TemporalBounds on Reach")
	}
	afterClear, err := snap.Pair(ctx, alice, carol, nil)
	if err != nil {
		t.Fatalf("Pair alice->carol after clear failed: %v", err)
	}
	if !afterClear.Found || afterClear.Path == nil || afterClear.Path.Hops != 3 {
		t.Fatalf("expected base 3-hop path after ClearDelta, got %+v", afterClear)
	}

	// 5. NamedHotPredicate: fail-closed on missing column, merging top-level NamedPredicates with
	//    Predicate.Named, and rejecting mutually exclusive `in` + `min`.
	missingNamed, err := snap.Pair(ctx, alice, carol, &rgraph.QueryOptions{
		NamedPredicates: []rgraph.NamedHotPredicate{
			{Name: "nonexistent_fee", Scope: "arc", Type: "f64", Min: 1.0},
		},
		Predicate: &rgraph.EdgePredicate{
			Named: []rgraph.NamedHotPredicate{
				{Name: "nonexistent_tier", Scope: "node", Type: "u32", Values: []uint32{1}},
			},
		},
	})
	if err != nil {
		t.Fatalf("Pair with NamedHotPredicate failed: %v", err)
	}
	if missingNamed.Found {
		t.Fatalf("expected fail-closed Found=false on missing named hot columns, got %+v", missingNamed)
	}
	if _, err := snap.Pair(ctx, alice, carol, &rgraph.QueryOptions{
		NamedPredicates: []rgraph.NamedHotPredicate{
			{Name: "tier", Scope: "node", Type: "u32", Values: []uint32{1}, Min: 0},
		},
	}); err == nil {
		t.Fatalf("expected error for mutually exclusive NamedHotPredicate `in` + `min`")
	}

	// 6. Non-nil empty allowlists must serialize as `[]` rather than being omitted:
	//    - EdgeTypes: []string{} triggers rgraph-core's explicit "edgeTypes must not be empty" error.
	//    - AllowedNodeCodes: []uint32{} fails closed (Found=false).
	//    - Specifying both HopTemplate and HopTemplateSpec returns an explicit error.
	if _, err := snap.Pair(ctx, alice, carol, &rgraph.QueryOptions{
		EdgeTypes: []string{},
	}); err == nil || !strings.Contains(err.Error(), "edgeTypes must not be empty") {
		t.Fatalf("expected non-nil empty EdgeTypes to serialize as [] and return error, got %v", err)
	}
	emptyCodesRes, err := snap.Pair(ctx, alice, carol, &rgraph.QueryOptions{
		AllowedNodeCodes: []uint32{},
	})
	if err != nil {
		t.Fatalf("Pair with empty AllowedNodeCodes failed: %v", err)
	}
	if emptyCodesRes.Found {
		t.Fatalf("expected non-nil empty AllowedNodeCodes to fail closed, got %+v", emptyCodesRes)
	}
	if _, err := snap.Pair(ctx, alice, carol, &rgraph.QueryOptions{
		HopTemplate:     []rgraph.HopStage{{EdgeTypes: []string{"KNOWS"}}},
		HopTemplateSpec: "KNOWS:*",
	}); err == nil {
		t.Fatalf("expected error when both HopTemplate and HopTemplateSpec are set")
	}
}

func TestOpenOptionsHybridAndBoundedSearcherPool(t *testing.T) {
	snapPath := buildTestSnapshot(t)
	ctx := context.Background()

	// 1. Open with HeaderOnly verification, bounded MaxSearchers=2, and explicit MaxDenseBytes.
	snap, err := rgraph.OpenSnapshotWithOptions(snapPath, &rgraph.OpenOptions{
		VerifyMode:    rgraph.VerifyHeaderOnly,
		MaxDenseBytes: 1 << 20,
		MaxSearchers:  2,
	})
	if err != nil {
		t.Fatalf("OpenSnapshotWithOptions(HeaderOnly): %v", err)
	}
	defer func() {
		if err := snap.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	if err := snap.WarmHybrid(); err != nil {
		t.Fatalf("WarmHybrid: %v", err)
	}
	if snap.NodeCount() != 8 || snap.EdgeCount() != 9 {
		t.Fatalf("unexpected dimensions: nodes=%d edges=%d", snap.NodeCount(), snap.EdgeCount())
	}

	alice, ok, err := snap.ResolveRef("Person:p_alice")
	if err != nil || !ok {
		t.Fatalf("ResolveRef(p_alice): ok=%v err=%v", ok, err)
	}
	carol, ok, err := snap.ResolveRef("p_carol")
	if err != nil || !ok {
		t.Fatalf("ResolveRef(p_carol): ok=%v err=%v", ok, err)
	}

	// 2. High contention (16 goroutines > MaxSearchers=2) must serialize cleanly through the
	//    bounded channel pool and release searchers on every call without deadlock.
	const workers = 16
	const iters = 15
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				res, err := snap.Pair(ctx, alice, carol, nil)
				if err != nil {
					errCh <- err
					return
				}
				if !res.Found || res.Path == nil || res.Path.Hops != 3 {
					errCh <- errors.New("unexpected pair result under bounded pool")
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent query failed under bounded searcher pool: %v", err)
	}

	// 3. Invalid verify mode returns an error cleanly.
	if bad, err := rgraph.OpenSnapshotWithOptions(snapPath, &rgraph.OpenOptions{
		VerifyMode: rgraph.VerifyMode(99),
	}); err == nil {
		_ = bad.Close()
		t.Fatalf("expected error for invalid VerifyMode")
	}
}
