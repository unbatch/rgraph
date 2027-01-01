//! WebAssembly bindings (`wasm-bindgen`) for zero-server in-browser graph queries over
//! `RGRAPH01` snapshots loaded via `fetch` + `DecompressionStream("gzip")`.
//!
//! `rgraph-core` is compiled with `default-features = false` (zero external dependencies,
//! buffer-backed `Region<T>` over `Arc<[u8]>`). All query execution, profile resolution,
//! predicate/temporal/hop-template dispatch, and `DeltaOverlay` composition delegate to
//! [`rgraph_core::engine::QueryEngine`].

pub mod range_client;

use std::cell::RefCell;
use std::sync::Arc;

use rgraph_core::delta::DeltaOverlay;
use rgraph_core::engine::{DeltaMutation, QueryEngine, QuerySpec, delta_stats_to_json};
use rgraph_core::graph::{CancelToken, NodeId};
use rgraph_core::pack::{SectionKind, open_snapshot_from_bytes, open_snapshot_from_vec};
use rgraph_core::report;
use rgraph_core::search::Searcher;
use rgraph_core::snapshot::Snapshot;
use wasm_bindgen::prelude::*;

use crate::range_client::{
    MAX_RANGE_BYTES, RangeReaderState, header_probe_outcome_to_json, neighbors_to_json, node_csr_arc_plan_to_json,
    section_kind_by_name,
};

#[wasm_bindgen(typescript_custom_section)]
const TS_TYPES: &'static str = r#"
/** Branded UTF-8 JSON string carrying the TypeScript type `T` produced by `JSON.parse(...)`. */
export type JsonString<T> = string & { readonly __rgraphJson?: T };

/** Canonical traversal direction emitted in snapshot schemas and profiles. */
export type ProfileDirection = "undirected" | "outgoing" | "incoming" | "schema" | "schema_reverse";

/** Traversal direction accepted in `QueryOptions.direction` (canonical names and aliases). */
export type Direction =
  | ProfileDirection
  | "both"
  | "out"
  | "forward"
  | "in"
  | "reverse"
  | "mixed"
  | "schema-reverse";

/** Scope of an extensible `RGRAPH01` named hot column. */
export type HotColScope = "node" | "arc" | "edge";

/** Element type of an extensible `RGRAPH01` named hot column. */
export type HotColType = "i64" | "u32" | "f32" | "f64";

/** Scalar attribute value accepted when patching node attributes. */
export type AttrScalar = string | number | boolean;

/** Hydrated attribute value (non-finite floats serialize as `null`). */
export type AttrValue = AttrScalar | null;

export interface LabelSpec {
  id: number;
  name: string;
  penalized: boolean;
}

export interface EdgeTypeSpec {
  id: number;
  name: string;
  baseWeight: number;
  reverseWeight?: number;
  directed: boolean;
}

export interface ProfileSpec {
  name: string;
  direction: ProfileDirection;
  maxHops: number;
  defaultCostCap: number;
  hubThreshold: number;
  exemptEndpoints: boolean;
  allowedTypes: number;
  massLimits: number;
}

export interface Schema {
  degreePenaltyAlpha: number;
  tieBreakEps: number;
  symmetric: boolean;
  labels: LabelSpec[];
  edgeTypes: EdgeTypeSpec[];
  profiles: ProfileSpec[];
}

export interface SnapshotInfo {
  version: string;
  dataset: string;
  createdAt: number;
  nodeCount: number;
  edgeCount: number;
  arcCount: number;
  mappedBytes: number;
  hotBytes: number;
  totalBytes: number;
  ownedBytes: number;
  schema: Schema;
}

export interface DeltaStats {
  revision: number;
  addedEdges: number;
  deletedEdges: number;
  patchedNodes: number;
  maxAddedEdges: number;
  maxDeletedEdges: number;
  maxPatchedNodes: number;
}

export interface Node {
  id: number;
  label: string;
  key: string;
  name: string;
  degree: number;
  attrs?: Record<string, AttrValue>;
}

export interface HopEdge {
  from: number;
  to: number;
  type: string;
  forward: boolean;
  attrs?: Record<string, AttrValue>;
}

export interface Path {
  cost: number;
  hops: number;
  nodes: Node[];
  edges: HopEdge[];
}

export interface SearchStats {
  settled: number;
  relaxed: number;
  rounds: number;
  cancelled: boolean;
}

export interface YenStats {
  spurSearches: number;
  candidates: number;
  rejected: number;
  settled: number;
  relaxed: number;
  budgetExhausted: boolean;
  pathLost: boolean;
  cancelled: boolean;
}

export interface PairResult {
  found: boolean;
  path: Path | null;
  stats: SearchStats;
}

export interface YenResult {
  paths: Path[];
  stats: YenStats;
}

export interface EnumerateResult {
  paths: Path[];
  truncated: boolean;
  cancelled: boolean;
  relaxed: number;
  rejected: number;
}

export interface ExpandNode extends Node {
  hop: number;
}

export interface ExpandEdge {
  from: number;
  to: number;
  type: string;
  attrs?: Record<string, AttrValue>;
}

export interface Neighbourhood {
  nodeCount: number;
  edgeCount: number;
  truncated: boolean;
  hubsHeld: number;
  nodes: ExpandNode[];
  edges: ExpandEdge[];
}

export interface ReachEntry {
  node: Node;
  cost: number;
  hops: number;
}

export interface ReachResult {
  entries: ReachEntry[];
  totalReached: number;
  truncated: boolean;
  stats: SearchStats;
}

export interface MeetLeg {
  seed: number;
  cost: number;
  hops: number;
}

export interface MeetBridge {
  node: Node;
  seedsReached: number;
  totalCost: number;
  maxCost: number;
  maxHops: number;
  legs: MeetLeg[];
}

export interface MeetResult {
  bridges: MeetBridge[];
  totalCandidates: number;
  stats: SearchStats;
}

export interface CyclesResult {
  cycles: Path[];
  truncated: boolean;
  cancelled: boolean;
  relaxed: number;
}

export interface PprScore {
  node: Node;
  score: number;
}

export interface PprResult {
  scores: PprScore[];
  pushes: number;
  residualSum: number;
  cancelled: boolean;
}

export interface ComponentEntry {
  root: Node;
  size: number;
}

export interface ComponentsResult {
  componentCount: number;
  isolated: number;
  elapsedMs: number;
  largest: ComponentEntry[];
}

export interface NamedHotPredicate {
  name: string;
  scope: HotColScope;
  type?: HotColType | null | undefined;
  min?: number | null | undefined;
  max?: number | null | undefined;
  in?: number[] | null | undefined;
}

export interface EdgePredicate {
  minTs?: number | null | undefined;
  maxTs?: number | null | undefined;
  minAmount?: number | null | undefined;
  maxAmount?: number | null | undefined;
  allowedNodeCodes?: number[] | null | undefined;
  minNodeScore?: number | null | undefined;
  maxNodeScore?: number | null | undefined;
  named?: NamedHotPredicate[] | null | undefined;
}

export interface TemporalBounds {
  monotonic?: boolean | null | undefined;
  minTs?: number | null | undefined;
  maxTs?: number | null | undefined;
  minGap?: number | null | undefined;
  maxGap?: number | null | undefined;
}

export interface HopStage {
  edgeTypes?: string[] | null | undefined;
  targetLabels?: string[] | null | undefined;
}

export interface QueryOptions {
  profile?: string | null | undefined;
  direction?: Direction | null | undefined;
  maxHops?: number | null | undefined;
  minHops?: number | null | undefined;
  costCap?: number | null | undefined;
  limit?: number | null | undefined;
  maxCandidates?: number | null | undefined;
  budget?: number | null | undefined;
  usePotential?: boolean | null | undefined;
  includeAttrs?: boolean | null | undefined;
  hubThreshold?: number | null | undefined;
  hubDegree?: number | null | undefined;
  allowedTypes?: number | null | undefined;
  edgeTypes?: string[] | null | undefined;
  allowedLabels?: string[] | null | undefined;
  excludeLabels?: string[] | null | undefined;
  minSeeds?: number | null | undefined;
  alpha?: number | null | undefined;
  eps?: number | null | undefined;
  maxPushes?: number | null | undefined;
  minTs?: number | null | undefined;
  maxTs?: number | null | undefined;
  minAmount?: number | null | undefined;
  maxAmount?: number | null | undefined;
  allowedNodeCodes?: number[] | null | undefined;
  minNodeScore?: number | null | undefined;
  maxNodeScore?: number | null | undefined;
  monotonic?: boolean | null | undefined;
  minGap?: number | null | undefined;
  maxGap?: number | null | undefined;
  temporal?: TemporalBounds | null | undefined;
  predicate?: EdgePredicate | null | undefined;
  namedPredicates?: NamedHotPredicate[] | null | undefined;
  hopTemplate?: string | HopStage[] | null | undefined;
}

export interface DeltaAddEdge {
  from: string | number;
  to: string | number;
  edgeType: string | number;
  weight?: number | null | undefined;
  timestamp?: number | null | undefined;
  amount?: number | null | undefined;
}

export interface DeltaDeleteEdge {
  from: string | number;
  to: string | number;
  edgeType: string | number;
}

export interface DeltaPatchNode {
  node: string | number;
  attrs: Record<string, AttrScalar>;
}

export interface DeltaMutation {
  addEdges?: DeltaAddEdge[] | null | undefined;
  deleteEdges?: DeltaDeleteEdge[] | null | undefined;
  patchNodes?: DeltaPatchNode[] | null | undefined;
}

export interface RangeSectionInfo {
  kind: number;
  name: string;
  elemSize: number;
  offset: number;
  elemLen: number;
  byteLen: number;
  checksum: string;
  optional: boolean;
}

export interface RangeHeaderInfo {
  formatVersion: number;
  dataset: string;
  nodeCount: number;
  edgeCount: number;
  createdAt: number;
  fileBytes: number;
  metaEnd: number;
  sortedCsr: boolean;
  compressedCsr: boolean;
  checksumAlgo: string;
  headerChecksum: string;
  sections: RangeSectionInfo[];
  schema?: Schema;
}

export type RangeHeaderProbeResult =
  | {
      status: "needMore";
      start: number;
      endInclusive: number;
      rangeHeader: string;
    }
  | {
      status: "ready";
      header: RangeHeaderInfo;
    };

export interface NodeCsrArcPlan {
  nodeId: number;
  arcStart: number;
  arcEnd: number;
  degree: number;
  plannedArcs: number;
  truncated: boolean;
  adjRangeHeader: string | null;
  etypeRangeHeader: string | null;
}

export interface RangeNeighbor {
  target: number;
  edgeTypeId: number;
  edgeType: string;
  forward: boolean;
}
"#;

/// Browser-callable `RGRAPH01` snapshot backed by an in-memory `Arc<[u8]>`
/// buffer, a reusable single-threaded [`Searcher`] arena, and an optional in-memory
/// [`DeltaOverlay`] for live edge/node mutations.
#[wasm_bindgen]
#[derive(Debug)]
pub struct WasmSnapshot {
    snap: Snapshot,
    searcher: RefCell<Searcher>,
    delta: RefCell<DeltaOverlay>,
}

impl WasmSnapshot {
    /// Construct a [`WasmSnapshot`] directly from an in-memory `RGRAPH01` byte buffer.
    ///
    /// Callable on native targets (including unit tests) without invoking JS host imports.
    ///
    /// # Errors
    ///
    /// Returns an error string if the snapshot header, layout, or optional CRC32C checksum is invalid.
    pub fn from_shared_bytes(bytes: Arc<[u8]>, verify: bool) -> Result<Self, String> {
        let snap = open_snapshot_from_bytes(bytes, verify).map_err(|e| e.to_string())?;
        let searcher = RefCell::new(Searcher::new(snap.graph.node_count()));
        Ok(Self { snap, searcher, delta: RefCell::new(DeltaOverlay::new()) })
    }

    /// Construct a [`WasmSnapshot`] directly from an owned `Vec<u8>` without duplicating the buffer.
    ///
    /// # Errors
    ///
    /// Returns an error string if the snapshot header, layout, or optional CRC32C checksum is invalid.
    pub fn from_owned_bytes(bytes: Vec<u8>, verify: bool) -> Result<Self, String> {
        let snap = open_snapshot_from_vec(bytes, verify).map_err(|e| e.to_string())?;
        let searcher = RefCell::new(Searcher::new(snap.graph.node_count()));
        Ok(Self { snap, searcher, delta: RefCell::new(DeltaOverlay::new()) })
    }

    fn parse_opts(opts_json: Option<&str>) -> Result<QuerySpec, String> {
        QuerySpec::from_json(opts_json).map_err(|e| e.to_string())
    }

    fn apply_delta_json_inner(&self, mutation_json: &str) -> Result<String, String> {
        let mutation = DeltaMutation::from_json(mutation_json).map_err(|e| e.to_string())?;
        let mut delta = self.delta.borrow_mut();
        let next = mutation.apply_to(&self.snap, &delta).map_err(|e| e.to_string())?;
        let stats = delta_stats_to_json(&next.stats());
        *delta = next;
        Ok(stats)
    }

    fn delta_stats_json_inner(&self) -> String {
        let delta = self.delta.borrow();
        delta_stats_to_json(&delta.stats())
    }

    fn clear_delta_inner(&self) {
        self.delta.borrow_mut().clear();
    }

    fn node_json_inner(&self, node_id: NodeId, include_attrs: bool) -> Result<String, String> {
        let delta = self.delta.borrow();
        let engine = QueryEngine::new(&self.snap).with_delta(&delta);
        engine.node_json(node_id, include_attrs).map_err(|e| e.to_string())
    }

    fn search_nodes_json_inner(
        &self,
        query: &str,
        label: Option<&str>,
        limit: u32,
        sort_by_degree: bool,
        include_attrs: bool,
    ) -> Result<String, String> {
        let delta = self.delta.borrow();
        let engine = QueryEngine::new(&self.snap).with_delta(&delta);
        let lim = if limit == 0 { 20 } else { limit as usize };
        engine
            .search_nodes_json(query, label, lim, sort_by_degree, include_attrs, CancelToken::none())
            .map_err(|e| e.to_string())
    }

    fn pair_with_spec(&self, source: NodeId, target: NodeId, spec: &QuerySpec) -> Result<String, String> {
        let delta = self.delta.borrow();
        let engine = QueryEngine::new(&self.snap).with_delta(&delta);
        let mut sc = self.searcher.borrow_mut();
        engine.pair_json(&mut sc, source, target, spec, CancelToken::none()).map_err(|e| e.to_string())
    }

    fn yens_with_spec(&self, source: NodeId, target: NodeId, k: u32, spec: &QuerySpec) -> Result<String, String> {
        let delta = self.delta.borrow();
        let engine = QueryEngine::new(&self.snap).with_delta(&delta);
        let mut sc = self.searcher.borrow_mut();
        engine
            .yens_json(&mut sc, source, target, k.max(1) as usize, spec, CancelToken::none())
            .map_err(|e| e.to_string())
    }

    fn enumerate_with_spec(
        &self,
        source: NodeId,
        target: NodeId,
        shortest_only: bool,
        spec: &QuerySpec,
    ) -> Result<String, String> {
        let delta = self.delta.borrow();
        let engine = QueryEngine::new(&self.snap).with_delta(&delta);
        engine.enumerate_json(source, target, shortest_only, spec, CancelToken::none()).map_err(|e| e.to_string())
    }

    fn expand_with_spec(&self, source: NodeId, depth: u8, limit: u32, spec: &QuerySpec) -> Result<String, String> {
        let delta = self.delta.borrow();
        let engine = QueryEngine::new(&self.snap).with_delta(&delta);
        let mut merged = spec.clone();
        if limit != 0 {
            merged.limit = Some(limit as usize);
        } else if merged.limit.is_none() {
            merged.limit = Some(200);
        }
        engine.expand_json(source, depth, &merged, CancelToken::none()).map_err(|e| e.to_string())
    }

    fn reach_with_spec(&self, source: NodeId, spec: &QuerySpec) -> Result<String, String> {
        let delta = self.delta.borrow();
        let engine = QueryEngine::new(&self.snap).with_delta(&delta);
        let mut sc = self.searcher.borrow_mut();
        engine.reach_json(&mut sc, source, spec, CancelToken::none()).map_err(|e| e.to_string())
    }

    fn meet_with_spec(&self, seeds: &[NodeId], spec: &QuerySpec) -> Result<String, String> {
        let delta = self.delta.borrow();
        let engine = QueryEngine::new(&self.snap).with_delta(&delta);
        let mut sc = self.searcher.borrow_mut();
        engine.meet_json(&mut sc, seeds, spec, CancelToken::none()).map_err(|e| e.to_string())
    }

    fn cycles_with_spec(&self, seed: NodeId, spec: &QuerySpec) -> Result<String, String> {
        let delta = self.delta.borrow();
        let engine = QueryEngine::new(&self.snap).with_delta(&delta);
        engine.cycles_json(seed, spec, CancelToken::none()).map_err(|e| e.to_string())
    }

    fn ppr_with_spec(&self, seeds: &[NodeId], spec: &QuerySpec) -> Result<String, String> {
        let delta = self.delta.borrow();
        let engine = QueryEngine::new(&self.snap).with_delta(&delta);
        engine.ppr_json(seeds, spec, CancelToken::none()).map_err(|e| e.to_string())
    }

    fn components_with_spec(&self, top: u32, spec: &QuerySpec) -> Result<String, String> {
        let delta = self.delta.borrow();
        let engine = QueryEngine::new(&self.snap).with_delta(&delta);
        let top_n = if top == 0 { 10 } else { top as usize };
        engine.components_json(top_n, spec, 0.0, CancelToken::none()).map_err(|e| e.to_string())
    }

    fn pair_json_inner(
        &self,
        source: NodeId,
        target: NodeId,
        profile: Option<&str>,
        max_hops: Option<u8>,
        cost_cap: Option<f64>,
        include_attrs: bool,
    ) -> Result<String, String> {
        let spec = QuerySpec {
            profile: profile.map(str::to_owned),
            max_hops,
            cost_cap,
            include_attrs,
            ..QuerySpec::default()
        };
        self.pair_with_spec(source, target, &spec)
    }

    #[expect(clippy::too_many_arguments, reason = "WASM query helper mirrors flat JS ABI parameters")]
    fn yens_json_inner(
        &self,
        source: NodeId,
        target: NodeId,
        k: u32,
        profile: Option<&str>,
        max_hops: Option<u8>,
        cost_cap: Option<f64>,
        include_attrs: bool,
    ) -> Result<String, String> {
        let spec = QuerySpec {
            profile: profile.map(str::to_owned),
            max_hops,
            cost_cap,
            include_attrs,
            ..QuerySpec::default()
        };
        self.yens_with_spec(source, target, k, &spec)
    }

    #[expect(clippy::too_many_arguments, reason = "WASM query helper mirrors flat JS ABI parameters")]
    fn shortest_json_inner(
        &self,
        source: NodeId,
        target: NodeId,
        profile: Option<&str>,
        min_hops: u8,
        max_hops: Option<u8>,
        limit: u32,
        include_attrs: bool,
    ) -> Result<String, String> {
        let spec = QuerySpec {
            profile: profile.map(str::to_owned),
            min_hops: Some(min_hops.max(1)),
            max_hops,
            limit: Some(if limit == 0 { 50 } else { limit as usize }),
            include_attrs,
            ..QuerySpec::default()
        };
        self.enumerate_with_spec(source, target, true, &spec)
    }

    #[expect(clippy::too_many_arguments, reason = "WASM query helper mirrors flat JS ABI parameters")]
    fn pattern_json_inner(
        &self,
        source: NodeId,
        target: NodeId,
        profile: Option<&str>,
        min_hops: u8,
        max_hops: Option<u8>,
        limit: u32,
        include_attrs: bool,
    ) -> Result<String, String> {
        let spec = QuerySpec {
            profile: profile.map(str::to_owned),
            min_hops: Some(min_hops.max(1)),
            max_hops,
            limit: Some(if limit == 0 { 50 } else { limit as usize }),
            include_attrs,
            ..QuerySpec::default()
        };
        self.enumerate_with_spec(source, target, false, &spec)
    }

    fn expand_json_inner(
        &self,
        source: NodeId,
        depth: u8,
        limit: u32,
        profile: Option<&str>,
        include_attrs: bool,
    ) -> Result<String, String> {
        let spec = QuerySpec { profile: profile.map(str::to_owned), include_attrs, ..QuerySpec::default() };
        self.expand_with_spec(source, depth, limit, &spec)
    }

    fn reach_json_inner(
        &self,
        source: NodeId,
        profile: Option<&str>,
        max_hops: Option<u8>,
        cost_cap: Option<f64>,
        limit: u32,
        include_attrs: bool,
    ) -> Result<String, String> {
        let spec = QuerySpec {
            profile: profile.map(str::to_owned),
            max_hops,
            cost_cap,
            limit: Some(if limit == 0 { 200 } else { limit as usize }),
            include_attrs,
            ..QuerySpec::default()
        };
        self.reach_with_spec(source, &spec)
    }

    #[expect(clippy::too_many_arguments, reason = "WASM query helper mirrors flat JS ABI parameters")]
    fn meet_json_inner(
        &self,
        seeds: &[NodeId],
        profile: Option<&str>,
        max_hops: Option<u8>,
        cost_cap: Option<f64>,
        min_seeds: u32,
        limit: u32,
        include_attrs: bool,
    ) -> Result<String, String> {
        let spec = QuerySpec {
            profile: profile.map(str::to_owned),
            max_hops,
            cost_cap,
            min_seeds: Some(min_seeds.max(2) as usize),
            limit: Some(if limit == 0 { 100 } else { limit as usize }),
            include_attrs,
            ..QuerySpec::default()
        };
        self.meet_with_spec(seeds, &spec)
    }

    #[expect(clippy::too_many_arguments, reason = "WASM query helper mirrors flat JS ABI parameters")]
    fn cycles_json_inner(
        &self,
        seed: NodeId,
        profile: Option<&str>,
        min_hops: u8,
        max_hops: Option<u8>,
        cost_cap: Option<f64>,
        limit: u32,
        include_attrs: bool,
    ) -> Result<String, String> {
        let spec = QuerySpec {
            profile: profile.map(str::to_owned),
            min_hops: Some(min_hops.max(2)),
            max_hops,
            cost_cap,
            limit: Some(if limit == 0 { 50 } else { limit as usize }),
            include_attrs,
            ..QuerySpec::default()
        };
        self.cycles_with_spec(seed, &spec)
    }

    fn ppr_json_inner(
        &self,
        seeds: &[NodeId],
        profile: Option<&str>,
        alpha: Option<f64>,
        eps: Option<f64>,
        limit: u32,
        include_attrs: bool,
    ) -> Result<String, String> {
        let spec = QuerySpec {
            profile: profile.map(str::to_owned),
            alpha,
            eps,
            limit: Some(if limit == 0 { 50 } else { limit as usize }),
            include_attrs,
            ..QuerySpec::default()
        };
        self.ppr_with_spec(seeds, &spec)
    }

    fn components_json_inner(&self, top: u32, profile: Option<&str>) -> Result<String, String> {
        let spec = QuerySpec { profile: profile.map(str::to_owned), ..QuerySpec::default() };
        self.components_with_spec(top, &spec)
    }
}

/// Return the compiled `rgraph-wasm` / `rgraph-core` version string.
#[must_use]
#[wasm_bindgen]
pub fn version() -> String {
    rgraph_core::VERSION.to_string()
}

/// Return the default per-request HTTP `Range` byte cap (`MAX_RANGE_BYTES`, 16 MiB).
#[must_use]
#[wasm_bindgen(js_name = maxRangeBytes)]
pub fn max_range_bytes() -> u64 {
    MAX_RANGE_BYTES
}

fn to_js_err(msg: &str) -> JsError {
    JsError::new(msg)
}

/// Browser-callable streaming HTTP `Range` (`bytes=start-end`) partial reader for inspecting
/// uncompressed remote `RGRAPH01` snapshots (for example on Cloudflare R2 / S3) without
/// downloading the entire file.
#[wasm_bindgen]
#[derive(Debug)]
pub struct WasmRangeReader {
    state: RefCell<RangeReaderState>,
}

impl WasmRangeReader {
    /// Native constructor usable in Rust unit tests without JS host imports.
    ///
    /// # Errors
    ///
    /// Returns an error string if `max_range_bytes` is below 44 bytes or exceeds `HARD_MAX_RANGE_BYTES`.
    pub fn try_new(max_range_bytes: u64) -> Result<Self, String> {
        let state = RangeReaderState::new(max_range_bytes).map_err(|e| e.to_string())?;
        Ok(Self { state: RefCell::new(state) })
    }

    fn resolve_section_kind(name: &str) -> Result<SectionKind, String> {
        section_kind_by_name(name).ok_or_else(|| format!("unknown RGRAPH01 section name '{name}'"))
    }

    fn initial_header_range_header_inner(&self) -> Result<String, String> {
        self.state.borrow().initial_header_probe_range().map(|r| r.to_header_value()).map_err(|e| e.to_string())
    }

    fn ingest_header_probe_inner(
        &self,
        status: u16,
        content_range: Option<&str>,
        content_encoding: Option<&str>,
        body: &[u8],
    ) -> Result<String, String> {
        let mut st = self.state.borrow_mut();
        let outcome =
            st.ingest_header_probe(status, content_range, content_encoding, body).map_err(|e| e.to_string())?;
        header_probe_outcome_to_json(&outcome, &st).map_err(|e| e.to_string())
    }

    fn ingest_header_continuation_inner(
        &self,
        status: u16,
        content_range: Option<&str>,
        content_encoding: Option<&str>,
        body: &[u8],
    ) -> Result<String, String> {
        let mut st = self.state.borrow_mut();
        let outcome =
            st.ingest_header_continuation(status, content_range, content_encoding, body).map_err(|e| e.to_string())?;
        header_probe_outcome_to_json(&outcome, &st).map_err(|e| e.to_string())
    }

    fn section_range_header_inner(&self, section_name: &str) -> Result<Option<String>, String> {
        let kind = Self::resolve_section_kind(section_name)?;
        let st = self.state.borrow();
        let hdr = st.header().map_err(|e| e.to_string())?;
        hdr.section_range(kind, st.max_range_bytes())
            .map(|opt| opt.map(|r| r.to_header_value()))
            .map_err(|e| e.to_string())
    }

    fn section_slice_range_header_inner(
        &self,
        section_name: &str,
        elem_start: u64,
        elem_count: u64,
    ) -> Result<String, String> {
        let kind = Self::resolve_section_kind(section_name)?;
        let st = self.state.borrow();
        let hdr = st.header().map_err(|e| e.to_string())?;
        hdr.section_slice_range(kind, elem_start, elem_count, st.max_range_bytes())
            .map(|r| r.to_header_value())
            .map_err(|e| e.to_string())
    }

    fn ingest_schema_response_inner(
        &self,
        status: u16,
        content_range: Option<&str>,
        content_encoding: Option<&str>,
        body: &[u8],
    ) -> Result<String, String> {
        self.state
            .borrow_mut()
            .ingest_schema_response(status, content_range, content_encoding, body)
            .map_err(|e| e.to_string())
    }

    fn validate_section_response_inner(
        &self,
        section_name: &str,
        status: u16,
        content_range: Option<&str>,
        content_encoding: Option<&str>,
        body: &[u8],
        verify_checksum: bool,
    ) -> Result<(), String> {
        let kind = Self::resolve_section_kind(section_name)?;
        self.state
            .borrow()
            .validate_section_response(kind, status, content_range, content_encoding, body, verify_checksum)
            .map_err(|e| e.to_string())
    }

    #[expect(clippy::too_many_arguments, reason = "mirrors flat HTTP Range response metadata across JS boundary")]
    fn validate_section_slice_response_inner(
        &self,
        section_name: &str,
        elem_start: u64,
        elem_count: u64,
        status: u16,
        content_range: Option<&str>,
        content_encoding: Option<&str>,
        body: &[u8],
    ) -> Result<(), String> {
        let kind = Self::resolve_section_kind(section_name)?;
        self.state
            .borrow()
            .validate_section_slice_response(
                kind,
                elem_start,
                elem_count,
                status,
                content_range,
                content_encoding,
                body,
            )
            .map_err(|e| e.to_string())
    }

    fn node_csr_offset_range_header_inner(&self, node_id: u32) -> Result<String, String> {
        let st = self.state.borrow();
        let hdr = st.header().map_err(|e| e.to_string())?;
        hdr.node_csr_offset_range(node_id, st.max_range_bytes()).map(|r| r.to_header_value()).map_err(|e| e.to_string())
    }

    fn decode_node_csr_arc_plan_inner(
        &self,
        node_id: u32,
        status: u16,
        content_range: Option<&str>,
        content_encoding: Option<&str>,
        body: &[u8],
        max_arcs: Option<u32>,
    ) -> Result<String, String> {
        let st = self.state.borrow();
        st.validate_section_slice_response(
            SectionKind::CsrOff,
            u64::from(node_id),
            2,
            status,
            content_range,
            content_encoding,
            body,
        )
        .map_err(|e| e.to_string())?;
        let hdr = st.header().map_err(|e| e.to_string())?;
        let plan =
            hdr.decode_node_csr_arc_range(node_id, body, max_arcs, st.max_range_bytes()).map_err(|e| e.to_string())?;
        Ok(node_csr_arc_plan_to_json(&plan))
    }

    #[expect(clippy::too_many_arguments, reason = "validates both csr.adj and csr.etype HTTP 206 responses atomically")]
    fn decode_node_neighbors_inner(
        &self,
        arc_start: u64,
        planned_arcs: u64,
        adj_status: u16,
        adj_content_range: Option<&str>,
        adj_content_encoding: Option<&str>,
        adj_body: &[u8],
        etype_status: u16,
        etype_content_range: Option<&str>,
        etype_content_encoding: Option<&str>,
        etype_body: &[u8],
    ) -> Result<String, String> {
        let st = self.state.borrow();
        if planned_arcs == 0 {
            return Ok("[]".to_string());
        }
        st.validate_section_slice_response(
            SectionKind::CsrAdj,
            arc_start,
            planned_arcs,
            adj_status,
            adj_content_range,
            adj_content_encoding,
            adj_body,
        )
        .map_err(|e| e.to_string())?;
        st.validate_section_slice_response(
            SectionKind::CsrEtype,
            arc_start,
            planned_arcs,
            etype_status,
            etype_content_range,
            etype_content_encoding,
            etype_body,
        )
        .map_err(|e| e.to_string())?;
        let hdr = st.header().map_err(|e| e.to_string())?;
        let neighbors =
            hdr.decode_neighbors(st.schema(), adj_body, etype_body, planned_arcs).map_err(|e| e.to_string())?;
        Ok(neighbors_to_json(&neighbors))
    }
}

#[wasm_bindgen]
#[expect(
    clippy::needless_pass_by_value,
    reason = "wasm_bindgen JS ABI requires owned Vec<u8>/String parameters across the boundary"
)]
impl WasmRangeReader {
    /// Construct a new [`WasmRangeReader`] with an optional per-request byte cap (defaults to
    /// `MAX_RANGE_BYTES` = 16 MiB; maximum `64 MiB`).
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `max_range_bytes` is below `44` bytes or exceeds `64 MiB`.
    #[wasm_bindgen(constructor)]
    pub fn new(max_range_bytes: Option<u64>) -> Result<Self, JsError> {
        Self::try_new(max_range_bytes.unwrap_or(MAX_RANGE_BYTES)).map_err(|e| to_js_err(&e))
    }

    /// Configured per-request HTTP `Range` byte limit.
    #[must_use]
    #[wasm_bindgen(js_name = maxRangeBytes)]
    pub fn max_range_bytes(&self) -> u64 {
        self.state.borrow().max_range_bytes()
    }

    /// Return the initial `Range` request header value (e.g. `"bytes=0-16383"`).
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if the range cannot be constructed.
    #[wasm_bindgen(js_name = initialHeaderRangeHeader)]
    pub fn initial_header_range_header(&self) -> Result<String, JsError> {
        self.initial_header_range_header_inner().map_err(|e| to_js_err(&e))
    }

    /// Validate and ingest the initial offset-0 HTTP `206` probe response.
    ///
    /// Returns JSON `{"status":"ready","header":...}` when the full header+directory fit inside
    /// the initial probe, or `{"status":"needMore","rangeHeader":"bytes=...","start":...,"endInclusive":...}`
    /// when a follow-up continuation Range request is needed.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if HTTP `206`, `Content-Range`, gzip detection, or header checksum fails.
    #[wasm_bindgen(js_name = ingestHeaderProbeJson, unchecked_return_type = "JsonString<RangeHeaderProbeResult>")]
    pub fn ingest_header_probe_json(
        &self,
        status: u16,
        content_range: Option<String>,
        content_encoding: Option<String>,
        bytes: Vec<u8>,
    ) -> Result<String, JsError> {
        self.ingest_header_probe_inner(status, content_range.as_deref(), content_encoding.as_deref(), &bytes)
            .map_err(|e| to_js_err(&e))
    }

    /// Validate and ingest a continuation HTTP `206` header response.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if no continuation is pending or validation/checksum fails.
    #[wasm_bindgen(js_name = ingestHeaderContinuationJson, unchecked_return_type = "JsonString<RangeHeaderProbeResult>")]
    pub fn ingest_header_continuation_json(
        &self,
        status: u16,
        content_range: Option<String>,
        content_encoding: Option<String>,
        bytes: Vec<u8>,
    ) -> Result<String, JsError> {
        self.ingest_header_continuation_inner(status, content_range.as_deref(), content_encoding.as_deref(), &bytes)
            .map_err(|e| to_js_err(&e))
    }

    /// Whether the remote `RGRAPH01` header and section directory have been verified.
    #[must_use]
    #[wasm_bindgen(js_name = isReady)]
    pub fn is_ready(&self) -> bool {
        self.state.borrow().is_ready()
    }

    /// Total remote file size in bytes observed from `Content-Range`, if initialized.
    #[must_use]
    #[wasm_bindgen(js_name = totalFileBytes)]
    pub fn total_file_bytes(&self) -> Option<u64> {
        self.state.borrow().total_file_bytes()
    }

    /// Node count from the verified remote `RGRAPH01` header.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if the header has not been ingested yet.
    #[wasm_bindgen(js_name = nodeCount)]
    pub fn node_count(&self) -> Result<u32, JsError> {
        self.state.borrow().header().map(|h| h.provenance.node_count).map_err(|e| to_js_err(&e.to_string()))
    }

    /// Edge count from the verified remote `RGRAPH01` header.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if the header has not been ingested yet.
    #[wasm_bindgen(js_name = edgeCount)]
    pub fn edge_count(&self) -> Result<u64, JsError> {
        self.state.borrow().header().map(|h| h.provenance.edge_count).map_err(|e| to_js_err(&e.to_string()))
    }

    /// Return the verified remote header (plus cached schema if loaded) as JSON.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if the header has not been ingested yet.
    #[wasm_bindgen(js_name = headerJson, unchecked_return_type = "JsonString<RangeHeaderInfo>")]
    pub fn header_json(&self) -> Result<String, JsError> {
        self.state.borrow().header_json().map_err(|e| to_js_err(&e.to_string()))
    }

    /// Compute the HTTP `Range` header value for a complete section by name (e.g. `"schema"`).
    /// Returns `undefined` when the section exists with zero length.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if the section is unknown/absent or exceeds `maxRangeBytes`.
    #[wasm_bindgen(js_name = sectionRangeHeader)]
    pub fn section_range_header(&self, section_name: &str) -> Result<Option<String>, JsError> {
        self.section_range_header_inner(section_name).map_err(|e| to_js_err(&e))
    }

    /// Compute the HTTP `Range` header value for an element slice `[elemStart .. elemStart + elemCount)`.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if bounds overflow, exceed section length, or exceed `maxRangeBytes`.
    #[wasm_bindgen(js_name = sectionSliceRangeHeader)]
    pub fn section_slice_range_header(
        &self,
        section_name: &str,
        elem_start: u64,
        elem_count: u64,
    ) -> Result<String, JsError> {
        self.section_slice_range_header_inner(section_name, elem_start, elem_count).map_err(|e| to_js_err(&e))
    }

    /// Validate, CRC32C/FNV-1a verify, decode, and cache the remote `schema` section response.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if HTTP `206`, `Content-Range`, checksum, or schema decoding fails.
    #[wasm_bindgen(js_name = ingestSchemaResponseJson, unchecked_return_type = "JsonString<Schema>")]
    pub fn ingest_schema_response_json(
        &self,
        status: u16,
        content_range: Option<String>,
        content_encoding: Option<String>,
        bytes: Vec<u8>,
    ) -> Result<String, JsError> {
        self.ingest_schema_response_inner(status, content_range.as_deref(), content_encoding.as_deref(), &bytes)
            .map_err(|e| to_js_err(&e))
    }

    /// Validate a complete section HTTP `206` response and return the verified bytes.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if HTTP `206`, `Content-Range`, size cap, or optional checksum fails.
    #[wasm_bindgen(js_name = validateSectionResponse)]
    pub fn validate_section_response(
        &self,
        section_name: &str,
        status: u16,
        content_range: Option<String>,
        content_encoding: Option<String>,
        bytes: Vec<u8>,
        verify_checksum: bool,
    ) -> Result<Vec<u8>, JsError> {
        self.validate_section_response_inner(
            section_name,
            status,
            content_range.as_deref(),
            content_encoding.as_deref(),
            &bytes,
            verify_checksum,
        )
        .map_err(|e| to_js_err(&e))?;
        Ok(bytes)
    }

    /// Validate an element-slice HTTP `206` response and return the verified bytes.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if HTTP `206`, `Content-Range`, total size, or bounds validation fails.
    #[wasm_bindgen(js_name = validateSectionSliceResponse)]
    #[expect(clippy::too_many_arguments, reason = "wasm-bindgen JS API exposes flat HTTP response arguments")]
    pub fn validate_section_slice_response(
        &self,
        section_name: &str,
        elem_start: u64,
        elem_count: u64,
        status: u16,
        content_range: Option<String>,
        content_encoding: Option<String>,
        bytes: Vec<u8>,
    ) -> Result<Vec<u8>, JsError> {
        self.validate_section_slice_response_inner(
            section_name,
            elem_start,
            elem_count,
            status,
            content_range.as_deref(),
            content_encoding.as_deref(),
            &bytes,
        )
        .map_err(|e| to_js_err(&e))?;
        Ok(bytes)
    }

    /// Compute the HTTP `Range` header value for a node's 2-element `csr.off` slice (`8` or `16` B).
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `node_id` is out of bounds or the snapshot uses compressed CSR.
    #[wasm_bindgen(js_name = nodeCsrOffsetRangeHeader)]
    pub fn node_csr_offset_range_header(&self, node_id: u32) -> Result<String, JsError> {
        self.node_csr_offset_range_header_inner(node_id).map_err(|e| to_js_err(&e))
    }

    /// Validate a node's `csr.off` HTTP `206` response and plan bounded `csr.adj` / `csr.etype`
    /// Range requests as JSON.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if HTTP `206` validation or CSR offset monotonicity/bounds checks fail.
    #[wasm_bindgen(js_name = decodeNodeCsrArcPlanJson, unchecked_return_type = "JsonString<NodeCsrArcPlan>")]
    pub fn decode_node_csr_arc_plan_json(
        &self,
        node_id: u32,
        status: u16,
        content_range: Option<String>,
        content_encoding: Option<String>,
        bytes: Vec<u8>,
        max_arcs: Option<u32>,
    ) -> Result<String, JsError> {
        self.decode_node_csr_arc_plan_inner(
            node_id,
            status,
            content_range.as_deref(),
            content_encoding.as_deref(),
            &bytes,
            max_arcs,
        )
        .map_err(|e| to_js_err(&e))
    }

    /// Validate fetched `csr.adj` and `csr.etype` HTTP `206` slices and decode neighbor arcs as JSON.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if either HTTP `206` response is invalid or decoded targets exceed `nodeCount`.
    #[wasm_bindgen(js_name = decodeNodeNeighborsJson, unchecked_return_type = "JsonString<RangeNeighbor[]>")]
    #[expect(clippy::too_many_arguments, reason = "wasm-bindgen JS API exposes flat HTTP response arguments")]
    pub fn decode_node_neighbors_json(
        &self,
        arc_start: u64,
        planned_arcs: u64,
        adj_status: u16,
        adj_content_range: Option<String>,
        adj_content_encoding: Option<String>,
        adj_bytes: Vec<u8>,
        etype_status: u16,
        etype_content_range: Option<String>,
        etype_content_encoding: Option<String>,
        etype_bytes: Vec<u8>,
    ) -> Result<String, JsError> {
        self.decode_node_neighbors_inner(
            arc_start,
            planned_arcs,
            adj_status,
            adj_content_range.as_deref(),
            adj_content_encoding.as_deref(),
            &adj_bytes,
            etype_status,
            etype_content_range.as_deref(),
            etype_content_encoding.as_deref(),
            &etype_bytes,
        )
        .map_err(|e| to_js_err(&e))
    }
}

#[wasm_bindgen]
#[expect(
    clippy::needless_pass_by_value,
    reason = "wasm_bindgen JS ABI requires owned Vec<u8>/String parameters across the boundary"
)]
impl WasmSnapshot {
    /// Load an `RGRAPH01` binary snapshot from a `Uint8Array`, taking ownership of
    /// the transferred buffer without allocating a second full-file copy.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if the snapshot bytes are malformed or fail optional verification.
    #[wasm_bindgen(js_name = fromBytes)]
    pub fn from_bytes(bytes: Vec<u8>, verify: bool) -> Result<Self, JsError> {
        Self::from_owned_bytes(bytes, verify).map_err(|e| to_js_err(&e))
    }

    /// Number of nodes in the snapshot.
    #[must_use]
    #[wasm_bindgen(js_name = nodeCount)]
    pub fn node_count(&self) -> u32 {
        self.snap.provenance.node_count
    }

    /// Number of stored edges in the snapshot.
    #[must_use]
    #[wasm_bindgen(js_name = edgeCount)]
    pub fn edge_count(&self) -> u64 {
        self.snap.provenance.edge_count
    }

    /// Return the embedded schema as a JSON string.
    #[must_use]
    #[wasm_bindgen(js_name = schemaJson, unchecked_return_type = "JsonString<Schema>")]
    pub fn schema_json(&self) -> String {
        report::schema_to_json(&self.snap.schema)
    }

    /// Return snapshot provenance, memory footprint, and schema as a JSON string.
    #[must_use]
    #[wasm_bindgen(js_name = infoJson, unchecked_return_type = "JsonString<SnapshotInfo>")]
    pub fn info_json(&self) -> String {
        report::snapshot_summary_to_json(&self.snap)
    }

    /// Resolve `"Label:key"`, a raw key, or `"#id"` to a dense node id (`undefined` if not found).
    #[must_use]
    #[wasm_bindgen(js_name = resolveRef)]
    pub fn resolve_ref(&self, spec: &str) -> Option<u32> {
        self.snap.resolve_ref(spec)
    }

    /// Transactionally apply a JSON [`DeltaMutation`] (`addEdges`, `deleteEdges`, `patchNodes`)
    /// to this snapshot's live in-memory [`DeltaOverlay`], returning updated delta stats JSON.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `mutation_json` is invalid or violates snapshot/delta constraints.
    #[wasm_bindgen(js_name = applyDeltaJson, unchecked_return_type = "JsonString<DeltaStats>")]
    pub fn apply_delta_json(
        &self,
        #[wasm_bindgen(unchecked_param_type = "JsonString<DeltaMutation> | string")] mutation_json: &str,
    ) -> Result<String, JsError> {
        self.apply_delta_json_inner(mutation_json).map_err(|e| to_js_err(&e))
    }

    /// Return current in-memory [`DeltaOverlay`] statistics as a JSON string.
    #[must_use]
    #[wasm_bindgen(js_name = deltaStatsJson, unchecked_return_type = "JsonString<DeltaStats>")]
    pub fn delta_stats_json(&self) -> String {
        self.delta_stats_json_inner()
    }

    /// Clear all live mutations from this snapshot's in-memory [`DeltaOverlay`].
    #[wasm_bindgen(js_name = clearDelta)]
    pub fn clear_delta(&self) {
        self.clear_delta_inner();
    }

    /// Return one node (with optional attributes, including live delta patches) as a JSON string.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `node_id` is out of range for this snapshot.
    #[wasm_bindgen(js_name = nodeJson, unchecked_return_type = "JsonString<Node>")]
    pub fn node_json(&self, node_id: u32, include_attrs: bool) -> Result<String, JsError> {
        self.node_json_inner(node_id, include_attrs).map_err(|e| to_js_err(&e))
    }

    /// Case-insensitive substring search over node keys and display names, returning a JSON array.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `label` is unknown in the snapshot schema.
    #[wasm_bindgen(js_name = searchNodesJson, unchecked_return_type = "JsonString<Node[]>")]
    pub fn search_nodes_json(
        &self,
        query: &str,
        label: Option<String>,
        limit: u32,
        sort_by_degree: bool,
        include_attrs: bool,
    ) -> Result<String, JsError> {
        self.search_nodes_json_inner(query, label.as_deref(), limit, sort_by_degree, include_attrs)
            .map_err(|e| to_js_err(&e))
    }

    /// Run a hop-constrained weighted shortest-path query (`source -> target`).
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if node IDs, profile, or query bounds are invalid.
    #[wasm_bindgen(js_name = pairJson, unchecked_return_type = "JsonString<PairResult>")]
    pub fn pair_json(
        &self,
        source: u32,
        target: u32,
        profile: Option<String>,
        max_hops: Option<u8>,
        cost_cap: Option<f64>,
        include_attrs: bool,
    ) -> Result<String, JsError> {
        self.pair_json_inner(source, target, profile.as_deref(), max_hops, cost_cap, include_attrs)
            .map_err(|e| to_js_err(&e))
    }

    /// Run a weighted shortest-path query with a full JSON options object supporting
    /// `predicate`, `temporal`, `hopTemplate`, `direction`, `edgeTypes`, `allowedLabels`,
    /// `excludeLabels`, `hubThreshold`, and active [`DeltaOverlay`] mutations.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `opts_json` cannot be parsed or query parameters are invalid.
    #[wasm_bindgen(js_name = pairWithOptsJson, unchecked_return_type = "JsonString<PairResult>")]
    pub fn pair_with_opts_json(
        &self,
        source: u32,
        target: u32,
        #[wasm_bindgen(unchecked_optional_param_type = "JsonString<QueryOptions> | string | null | undefined")]
        opts_json: Option<String>,
    ) -> Result<String, JsError> {
        let spec = Self::parse_opts(opts_json.as_deref()).map_err(|e| to_js_err(&e))?;
        self.pair_with_spec(source, target, &spec).map_err(|e| to_js_err(&e))
    }

    /// Run Yen's `k`-shortest simple paths query (`source -> target`).
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if node IDs, `k`, profile, or query bounds are invalid.
    #[wasm_bindgen(js_name = yensJson, unchecked_return_type = "JsonString<YenResult>")]
    #[expect(clippy::too_many_arguments, reason = "wasm-bindgen JS API exposes flat positional arguments")]
    pub fn yens_json(
        &self,
        source: u32,
        target: u32,
        k: u32,
        profile: Option<String>,
        max_hops: Option<u8>,
        cost_cap: Option<f64>,
        include_attrs: bool,
    ) -> Result<String, JsError> {
        self.yens_json_inner(source, target, k, profile.as_deref(), max_hops, cost_cap, include_attrs)
            .map_err(|e| to_js_err(&e))
    }

    /// Run Yen's `k`-shortest simple paths query with a full JSON options object.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `opts_json` cannot be parsed or query parameters are invalid.
    #[wasm_bindgen(js_name = yensWithOptsJson, unchecked_return_type = "JsonString<YenResult>")]
    pub fn yens_with_opts_json(
        &self,
        source: u32,
        target: u32,
        k: u32,
        #[wasm_bindgen(unchecked_optional_param_type = "JsonString<QueryOptions> | string | null | undefined")]
        opts_json: Option<String>,
    ) -> Result<String, JsError> {
        let spec = Self::parse_opts(opts_json.as_deref()).map_err(|e| to_js_err(&e))?;
        self.yens_with_spec(source, target, k, &spec).map_err(|e| to_js_err(&e))
    }

    /// Enumerate all minimum-hop shortest simple paths (`source -> target`).
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if node IDs, profile, or hop bounds are invalid.
    #[wasm_bindgen(js_name = shortestJson, unchecked_return_type = "JsonString<EnumerateResult>")]
    #[expect(clippy::too_many_arguments, reason = "wasm-bindgen JS API exposes flat positional arguments")]
    pub fn shortest_json(
        &self,
        source: u32,
        target: u32,
        profile: Option<String>,
        min_hops: u8,
        max_hops: Option<u8>,
        limit: u32,
        include_attrs: bool,
    ) -> Result<String, JsError> {
        self.shortest_json_inner(source, target, profile.as_deref(), min_hops, max_hops, limit, include_attrs)
            .map_err(|e| to_js_err(&e))
    }

    /// Enumerate all minimum-hop shortest simple paths with a full JSON options object.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `opts_json` cannot be parsed or query parameters are invalid.
    #[wasm_bindgen(js_name = shortestWithOptsJson, unchecked_return_type = "JsonString<EnumerateResult>")]
    pub fn shortest_with_opts_json(
        &self,
        source: u32,
        target: u32,
        #[wasm_bindgen(unchecked_optional_param_type = "JsonString<QueryOptions> | string | null | undefined")]
        opts_json: Option<String>,
    ) -> Result<String, JsError> {
        let spec = Self::parse_opts(opts_json.as_deref()).map_err(|e| to_js_err(&e))?;
        self.enumerate_with_spec(source, target, true, &spec).map_err(|e| to_js_err(&e))
    }

    /// Enumerate simple paths within `[min_hops..=max_hops]` (`source -> target`).
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if node IDs, profile, or hop bounds are invalid.
    #[wasm_bindgen(js_name = patternJson, unchecked_return_type = "JsonString<EnumerateResult>")]
    #[expect(clippy::too_many_arguments, reason = "wasm-bindgen JS API exposes flat positional arguments")]
    pub fn pattern_json(
        &self,
        source: u32,
        target: u32,
        profile: Option<String>,
        min_hops: u8,
        max_hops: Option<u8>,
        limit: u32,
        include_attrs: bool,
    ) -> Result<String, JsError> {
        self.pattern_json_inner(source, target, profile.as_deref(), min_hops, max_hops, limit, include_attrs)
            .map_err(|e| to_js_err(&e))
    }

    /// Enumerate simple paths within `[min_hops..=max_hops]` with a full JSON options object.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `opts_json` cannot be parsed or query parameters are invalid.
    #[wasm_bindgen(js_name = patternWithOptsJson, unchecked_return_type = "JsonString<EnumerateResult>")]
    pub fn pattern_with_opts_json(
        &self,
        source: u32,
        target: u32,
        #[wasm_bindgen(unchecked_optional_param_type = "JsonString<QueryOptions> | string | null | undefined")]
        opts_json: Option<String>,
    ) -> Result<String, JsError> {
        let spec = Self::parse_opts(opts_json.as_deref()).map_err(|e| to_js_err(&e))?;
        self.enumerate_with_spec(source, target, false, &spec).map_err(|e| to_js_err(&e))
    }

    /// Expand the deterministic `depth`-hop induced neighbourhood around `source`.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `source` or `profile` is invalid.
    #[wasm_bindgen(js_name = expandJson, unchecked_return_type = "JsonString<Neighbourhood>")]
    pub fn expand_json(
        &self,
        source: u32,
        depth: u8,
        limit: u32,
        profile: Option<String>,
        include_attrs: bool,
    ) -> Result<String, JsError> {
        self.expand_json_inner(source, depth, limit, profile.as_deref(), include_attrs).map_err(|e| to_js_err(&e))
    }

    /// Expand the deterministic `depth`-hop induced neighbourhood with a full JSON options object.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `opts_json` cannot be parsed or query parameters are invalid.
    #[wasm_bindgen(js_name = expandWithOptsJson, unchecked_return_type = "JsonString<Neighbourhood>")]
    pub fn expand_with_opts_json(
        &self,
        source: u32,
        depth: u8,
        limit: u32,
        #[wasm_bindgen(unchecked_optional_param_type = "JsonString<QueryOptions> | string | null | undefined")]
        opts_json: Option<String>,
    ) -> Result<String, JsError> {
        let spec = Self::parse_opts(opts_json.as_deref()).map_err(|e| to_js_err(&e))?;
        self.expand_with_spec(source, depth, limit, &spec).map_err(|e| to_js_err(&e))
    }

    /// Run bounded single-source shortest-path reachability from `source`.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `source`, `profile`, or query bounds are invalid.
    #[wasm_bindgen(js_name = reachJson, unchecked_return_type = "JsonString<ReachResult>")]
    pub fn reach_json(
        &self,
        source: u32,
        profile: Option<String>,
        max_hops: Option<u8>,
        cost_cap: Option<f64>,
        limit: u32,
        include_attrs: bool,
    ) -> Result<String, JsError> {
        self.reach_json_inner(source, profile.as_deref(), max_hops, cost_cap, limit, include_attrs)
            .map_err(|e| to_js_err(&e))
    }

    /// Run bounded single-source reachability with a full JSON options object.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `opts_json` cannot be parsed or query parameters are invalid.
    #[wasm_bindgen(js_name = reachWithOptsJson, unchecked_return_type = "JsonString<ReachResult>")]
    pub fn reach_with_opts_json(
        &self,
        source: u32,
        #[wasm_bindgen(unchecked_optional_param_type = "JsonString<QueryOptions> | string | null | undefined")]
        opts_json: Option<String>,
    ) -> Result<String, JsError> {
        let spec = Self::parse_opts(opts_json.as_deref()).map_err(|e| to_js_err(&e))?;
        self.reach_with_spec(source, &spec).map_err(|e| to_js_err(&e))
    }

    /// Discover bridge / meeting-point nodes reachable from multiple `seeds`.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `seeds`, `profile`, or query bounds are invalid.
    #[wasm_bindgen(js_name = meetJson, unchecked_return_type = "JsonString<MeetResult>")]
    #[expect(clippy::too_many_arguments, reason = "wasm-bindgen JS API exposes flat positional arguments")]
    pub fn meet_json(
        &self,
        seeds: &[u32],
        profile: Option<String>,
        max_hops: Option<u8>,
        cost_cap: Option<f64>,
        min_seeds: u32,
        limit: u32,
        include_attrs: bool,
    ) -> Result<String, JsError> {
        self.meet_json_inner(seeds, profile.as_deref(), max_hops, cost_cap, min_seeds, limit, include_attrs)
            .map_err(|e| to_js_err(&e))
    }

    /// Discover bridge / meeting-point nodes with a full JSON options object.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `opts_json` cannot be parsed or query parameters are invalid.
    #[wasm_bindgen(js_name = meetWithOptsJson, unchecked_return_type = "JsonString<MeetResult>")]
    pub fn meet_with_opts_json(
        &self,
        seeds: &[u32],
        #[wasm_bindgen(unchecked_optional_param_type = "JsonString<QueryOptions> | string | null | undefined")]
        opts_json: Option<String>,
    ) -> Result<String, JsError> {
        let spec = Self::parse_opts(opts_json.as_deref()).map_err(|e| to_js_err(&e))?;
        self.meet_with_spec(seeds, &spec).map_err(|e| to_js_err(&e))
    }

    /// Detect bounded simple cycles starting and ending at `seed`.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `seed`, `profile`, or hop/cost bounds are invalid.
    #[wasm_bindgen(js_name = cyclesJson, unchecked_return_type = "JsonString<CyclesResult>")]
    #[expect(clippy::too_many_arguments, reason = "wasm-bindgen JS API exposes flat positional arguments")]
    pub fn cycles_json(
        &self,
        seed: u32,
        profile: Option<String>,
        min_hops: u8,
        max_hops: Option<u8>,
        cost_cap: Option<f64>,
        limit: u32,
        include_attrs: bool,
    ) -> Result<String, JsError> {
        self.cycles_json_inner(seed, profile.as_deref(), min_hops, max_hops, cost_cap, limit, include_attrs)
            .map_err(|e| to_js_err(&e))
    }

    /// Detect bounded simple cycles with a full JSON options object.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `opts_json` cannot be parsed or query parameters are invalid.
    #[wasm_bindgen(js_name = cyclesWithOptsJson, unchecked_return_type = "JsonString<CyclesResult>")]
    pub fn cycles_with_opts_json(
        &self,
        seed: u32,
        #[wasm_bindgen(unchecked_optional_param_type = "JsonString<QueryOptions> | string | null | undefined")]
        opts_json: Option<String>,
    ) -> Result<String, JsError> {
        let spec = Self::parse_opts(opts_json.as_deref()).map_err(|e| to_js_err(&e))?;
        self.cycles_with_spec(seed, &spec).map_err(|e| to_js_err(&e))
    }

    /// Compute Local Push Personalized `PageRank` around `seeds`.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `seeds`, `profile`, `alpha`, or `eps` are invalid.
    #[wasm_bindgen(js_name = pprJson, unchecked_return_type = "JsonString<PprResult>")]
    pub fn ppr_json(
        &self,
        seeds: &[u32],
        profile: Option<String>,
        alpha: Option<f64>,
        eps: Option<f64>,
        limit: u32,
        include_attrs: bool,
    ) -> Result<String, JsError> {
        self.ppr_json_inner(seeds, profile.as_deref(), alpha, eps, limit, include_attrs).map_err(|e| to_js_err(&e))
    }

    /// Compute Local Push Personalized `PageRank` with a full JSON options object.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `opts_json` cannot be parsed or query parameters are invalid.
    #[wasm_bindgen(js_name = pprWithOptsJson, unchecked_return_type = "JsonString<PprResult>")]
    pub fn ppr_with_opts_json(
        &self,
        seeds: &[u32],
        #[wasm_bindgen(unchecked_optional_param_type = "JsonString<QueryOptions> | string | null | undefined")]
        opts_json: Option<String>,
    ) -> Result<String, JsError> {
        let spec = Self::parse_opts(opts_json.as_deref()).map_err(|e| to_js_err(&e))?;
        self.ppr_with_spec(seeds, &spec).map_err(|e| to_js_err(&e))
    }

    /// Compute weakly connected components summary.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `profile` is unknown in the snapshot schema.
    #[wasm_bindgen(js_name = componentsJson, unchecked_return_type = "JsonString<ComponentsResult>")]
    pub fn components_json(&self, top: u32, profile: Option<String>) -> Result<String, JsError> {
        self.components_json_inner(top, profile.as_deref()).map_err(|e| to_js_err(&e))
    }

    /// Compute weakly connected components summary with a full JSON options object.
    ///
    /// # Errors
    ///
    /// Returns a `JsError` if `opts_json` cannot be parsed or query parameters are invalid.
    #[wasm_bindgen(js_name = componentsWithOptsJson, unchecked_return_type = "JsonString<ComponentsResult>")]
    pub fn components_with_opts_json(
        &self,
        top: u32,
        #[wasm_bindgen(unchecked_optional_param_type = "JsonString<QueryOptions> | string | null | undefined")]
        opts_json: Option<String>,
    ) -> Result<String, JsError> {
        let spec = Self::parse_opts(opts_json.as_deref()).map_err(|e| to_js_err(&e))?;
        self.components_with_spec(top, &spec).map_err(|e| to_js_err(&e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rgraph_core::attrs::{AttrValue, EdgeAttrsBuilder, NodeAttrsBuilder};
    use rgraph_core::graph::{build_csr, build_csr_with_hot_cols};
    use rgraph_core::pack::write_snapshot_to_vec;
    use rgraph_core::schema::Schema;
    use rgraph_core::snapshot::Provenance;

    fn sample_bytes() -> Arc<[u8]> {
        let mut s = Schema::new(0.0);
        let person = s.add_label("Person", false).unwrap();
        let org = s.add_label("Org", false).unwrap();
        let knows = s.add_edge_type("KNOWS", 1.0, false).unwrap();
        let owns = s.add_edge_type("OWNS", 1.5, true).unwrap();

        let g = build_csr(
            &s,
            5,
            vec![person, org, org, person, person],
            &[(0, 1, owns, None), (1, 3, owns, None), (0, 2, knows, None), (2, 3, knows, None), (1, 2, knows, None)],
            None,
        );
        let mut nb = NodeAttrsBuilder::new();
        nb.push(0, "country", &AttrValue::String("US".into()));
        let mut eb = EdgeAttrsBuilder::new();
        eb.push(0, 1, owns, "share", &AttrValue::Float(75.0));
        let prov = Provenance { node_count: 5, edge_count: 5, created_at: 1_700_000_000, dataset: "wasm-test".into() };
        let snap = Snapshot::from_parts(
            s,
            prov,
            g,
            nb.finish(),
            eb.finish(),
            &["p0".into(), "o1".into(), "o2".into(), "p3".into(), "iso".into()],
            &["Alice".into(), "Acme A".into(), "Acme B".into(), "Bob".into(), "Solo".into()],
        );
        Arc::from(write_snapshot_to_vec(&snap).expect("serialize"))
    }

    fn hot_sample_bytes() -> Arc<[u8]> {
        let mut s = Schema::new(0.0);
        let person = s.add_label("Person", false).unwrap();
        let org = s.add_label("Org", false).unwrap();
        let knows = s.add_edge_type("KNOWS", 1.0, false).unwrap();
        let owns = s.add_edge_type("OWNS", 1.0, true).unwrap();
        let pays = s.add_edge_type("PAYS", 1.0, true).unwrap();

        let g = build_csr_with_hot_cols(
            &s,
            4,
            vec![person, org, org, person],
            &[(0, 1, owns, None), (1, 2, pays, None), (2, 3, owns, None)],
            None,
            Some(&[1000, 1100, 1200]),
            Some(&[500.0, 2000.0, 5000.0]),
            Some(vec![1, 2, 2, 1]),
            Some(vec![0.2, 0.8, 0.9, 0.4]),
        );
        let snap = Snapshot::from_parts(
            s,
            Provenance { node_count: 4, edge_count: 3, created_at: 1_700_000_000, dataset: "wasm-v04".into() },
            g,
            NodeAttrsBuilder::new().finish(),
            EdgeAttrsBuilder::new().finish(),
            &["p0".into(), "o1".into(), "o2".into(), "p3".into()],
            &["Alice".into(), "Org1".into(), "Org2".into(), "Bob".into()],
        );
        let _ = knows;
        Arc::from(write_snapshot_to_vec(&snap).expect("serialize"))
    }

    #[test]
    fn wasm_snapshot_all_methods_work_end_to_end() {
        let ws = WasmSnapshot::from_shared_bytes(sample_bytes(), true).expect("open bytes");
        assert_eq!(ws.node_count(), 5);
        assert_eq!(ws.edge_count(), 5);
        assert!(ws.info_json().contains("\"dataset\":\"wasm-test\""));
        assert!(ws.schema_json().contains("\"OWNS\""));
        assert_eq!(version(), rgraph_core::VERSION);
        assert_eq!(ws.resolve_ref("Person:p0"), Some(0));
        assert_eq!(ws.resolve_ref("missing"), None);

        let n0 = ws.node_json_inner(0, true).expect("node0");
        assert!(n0.contains("\"country\":\"US\""), "{n0}");
        assert!(ws.node_json_inner(999, false).is_err());

        let found = ws.search_nodes_json_inner("acme", Some("Org"), 10, false, false).expect("search");
        assert!(found.contains("\"key\":\"o1\"") && found.contains("\"key\":\"o2\""), "{found}");

        let pair = ws.pair_json_inner(0, 3, None, Some(4), Some(10.0), true).expect("pair");
        assert!(pair.contains("\"found\":true"), "{pair}");

        let yens = ws.yens_json_inner(0, 3, 2, None, Some(4), Some(10.0), true).expect("yens");
        assert!(yens.contains("\"share\":75"), "{yens}");

        let shortest = ws.shortest_json_inner(0, 3, None, 1, Some(4), 10, false).expect("shortest");
        assert!(shortest.contains("\"paths\":["), "{shortest}");

        let pattern = ws.pattern_json_inner(0, 3, None, 1, Some(4), 10, false).expect("pattern");
        assert!(pattern.contains("\"paths\":["), "{pattern}");

        let expand = ws.expand_json_inner(0, 2, 20, None, false).expect("expand");
        assert!(expand.contains("\"nodeCount\":4"), "{expand}");

        let reach = ws.reach_json_inner(0, None, Some(4), Some(10.0), 20, false).expect("reach");
        assert!(reach.contains("\"totalReached\":3"), "{reach}");

        let meet = ws.meet_json_inner(&[0, 3], None, Some(4), Some(10.0), 2, 10, false).expect("meet");
        assert!(meet.contains("\"bridges\":[{"), "{meet}");

        let cycles = ws.cycles_json_inner(0, None, 3, Some(4), Some(10.0), 10, false).expect("cycles");
        assert!(cycles.contains("\"cycles\":[{"), "{cycles}");

        let ppr = ws.ppr_json_inner(&[0], None, Some(0.15), Some(1e-4), 10, false).expect("ppr");
        assert!(ppr.contains("\"scores\":[{"), "{ppr}");

        let comp = ws.components_json_inner(5, None).expect("components");
        assert!(comp.contains("\"componentCount\":2") && comp.contains("\"isolated\":1"), "{comp}");

        assert!(ws.pair_json_inner(0, 3, Some("nonexistent_profile"), None, None, false).is_err());
    }

    #[test]
    fn wasm_v04_parity_predicate_temporal_hop_template_and_delta() {
        let ws = WasmSnapshot::from_shared_bytes(hot_sample_bytes(), true).expect("open hot");

        // 1. EdgePredicate (minAmount + allowedNodeCodes + minNodeScore).
        let ok_pred = QuerySpec::from_json(Some(
            r#"{"predicate":{"minAmount":500,"allowedNodeCodes":[1,2],"minNodeScore":0.1}}"#,
        ))
        .unwrap();
        let res = ws.pair_with_spec(0, 3, &ok_pred).unwrap();
        assert!(res.contains("\"found\":true") && res.contains("\"hops\":3"), "{res}");

        let blocked_pred = QuerySpec::from_json(Some(r#"{"predicate":{"minAmount":1000}}"#)).unwrap();
        let res = ws.pair_with_spec(0, 3, &blocked_pred).unwrap();
        assert!(res.contains("\"found\":false"), "{res}");

        // 2. TemporalBounds (maxGap=150 allows 100s steps; maxGap=50 blocks them).
        let temp_ok = QuerySpec::from_json(Some(r#"{"temporal":{"monotonic":true,"maxGap":150}}"#)).unwrap();
        let res = ws.pair_with_spec(0, 3, &temp_ok).unwrap();
        assert!(res.contains("\"found\":true"), "{res}");

        let temp_no = QuerySpec::from_json(Some(r#"{"temporal":{"monotonic":true,"maxGap":50}}"#)).unwrap();
        let res = ws.pair_with_spec(0, 3, &temp_no).unwrap();
        assert!(res.contains("\"found\":false"), "{res}");

        // 3. HopTemplate (both string and structured stage array).
        let tpl_ok = QuerySpec::from_json(Some(r#"{"hopTemplate":"OWNS,PAYS,OWNS"}"#)).unwrap();
        let res = ws.pair_with_spec(0, 3, &tpl_ok).unwrap();
        assert!(res.contains("\"found\":true"), "{res}");

        let tpl_no = QuerySpec::from_json(Some(r#"{"hopTemplate":[{"edgeTypes":["KNOWS"]}]}"#)).unwrap();
        let res = ws.pair_with_spec(0, 3, &tpl_no).unwrap();
        assert!(res.contains("\"found\":false"), "{res}");

        // 4. DeltaOverlay: add direct edge p0->p3 KNOWS, patch node p0 attrs, then clear.
        let stats = ws
            .apply_delta_json_inner(
                r#"{"addEdges":[{"from":"p0","to":"p3","edgeType":"KNOWS","weight":0.5,"timestamp":1300,"amount":9999.0}],"patchNodes":[{"node":"p0","attrs":{"flag":"hot"}}]}"#,
            )
            .unwrap();
        assert!(stats.contains("\"addedEdges\":1") && stats.contains("\"patchedNodes\":1"), "{stats}");

        let res = ws.pair_json_inner(0, 3, None, Some(4), Some(10.0), true).unwrap();
        assert!(res.contains("\"hops\":1") && res.contains("\"flag\":\"hot\""), "{res}");

        ws.clear_delta_inner();
        let after_clear = ws.delta_stats_json_inner();
        assert!(after_clear.contains("\"addedEdges\":0"), "{after_clear}");
        assert!(
            after_clear.contains("\"revision\":3"),
            "clear_delta must advance revision monotonically: {after_clear}"
        );
        let res = ws.pair_json_inner(0, 3, None, Some(4), Some(10.0), false).unwrap();
        assert!(res.contains("\"hops\":3"), "{res}");

        // 5. Named hot-column predicates: fail-closed on missing column + reject `in` combined with `min`.
        let missing_named =
            QuerySpec::from_json(Some(r#"{"namedPredicates":[{"name":"fee","scope":"arc","type":"f64","min":1.0}]}"#))
                .unwrap();
        let res_missing = ws.pair_with_spec(0, 3, &missing_named).unwrap();
        assert!(res_missing.contains("\"found\":false"), "{res_missing}");
        assert!(
            WasmSnapshot::parse_opts(Some(
                r#"{"namedPredicates":[{"name":"tier","scope":"node","type":"u32","in":[1],"min":0}]}"#
            ))
            .is_err()
        );
    }

    #[test]
    fn ts_types_exports_all_required_declarations() {
        let src = include_str!("lib.rs");
        let ts_section = src
            .split("const TS_TYPES: &'static str = r#\"")
            .nth(1)
            .and_then(|rest| rest.split("\"#;").next())
            .expect("TS_TYPES custom section");
        for decl in [
            "export type JsonString<T>",
            "export type ProfileDirection",
            "export type Direction",
            "export type HotColScope",
            "export type HotColType",
            "export type AttrScalar",
            "export type AttrValue",
            "export interface LabelSpec",
            "export interface EdgeTypeSpec",
            "export interface ProfileSpec",
            "export interface Schema",
            "export interface SnapshotInfo",
            "export interface DeltaStats",
            "export interface Node",
            "export interface HopEdge",
            "export interface Path",
            "export interface SearchStats",
            "export interface YenStats",
            "export interface PairResult",
            "export interface YenResult",
            "export interface EnumerateResult",
            "export interface ExpandNode extends Node",
            "export interface ExpandEdge",
            "export interface Neighbourhood",
            "export interface ReachEntry",
            "export interface ReachResult",
            "export interface MeetLeg",
            "export interface MeetBridge",
            "export interface MeetResult",
            "export interface CyclesResult",
            "export interface PprScore",
            "export interface PprResult",
            "export interface ComponentEntry",
            "export interface ComponentsResult",
            "export interface NamedHotPredicate",
            "export interface EdgePredicate",
            "export interface TemporalBounds",
            "export interface HopStage",
            "export interface QueryOptions",
            "export interface DeltaAddEdge",
            "export interface DeltaDeleteEdge",
            "export interface DeltaPatchNode",
            "export interface DeltaMutation",
            "export interface RangeSectionInfo",
            "export interface RangeHeaderInfo",
            "export type RangeHeaderProbeResult",
            "export interface NodeCsrArcPlan",
            "export interface RangeNeighbor",
        ] {
            assert!(ts_section.contains(decl), "TS_TYPES missing '{decl}'");
        }
    }

    #[test]
    fn emitted_json_matches_typescript_key_contracts() {
        let ws = WasmSnapshot::from_shared_bytes(sample_bytes(), true).expect("open");

        let schema = ws.schema_json();
        for key in [
            "\"degreePenaltyAlpha\":",
            "\"tieBreakEps\":",
            "\"symmetric\":",
            "\"labels\":",
            "\"edgeTypes\":",
            "\"profiles\":",
        ] {
            assert!(schema.contains(key), "schema_json missing {key}: {schema}");
        }

        let info = ws.info_json();
        for key in [
            "\"version\":",
            "\"dataset\":",
            "\"createdAt\":",
            "\"nodeCount\":",
            "\"edgeCount\":",
            "\"arcCount\":",
            "\"mappedBytes\":",
            "\"hotBytes\":",
            "\"totalBytes\":",
            "\"ownedBytes\":",
            "\"schema\":",
        ] {
            assert!(info.contains(key), "info_json missing {key}: {info}");
        }

        let dstats = ws.delta_stats_json_inner();
        for key in [
            "\"revision\":",
            "\"addedEdges\":",
            "\"deletedEdges\":",
            "\"patchedNodes\":",
            "\"maxAddedEdges\":",
            "\"maxDeletedEdges\":",
            "\"maxPatchedNodes\":",
        ] {
            assert!(dstats.contains(key), "delta_stats_json missing {key}: {dstats}");
        }

        let pair = ws.pair_json_inner(0, 3, None, Some(4), Some(10.0), true).unwrap();
        for key in [
            "\"found\":true",
            "\"path\":{",
            "\"cost\":",
            "\"hops\":",
            "\"nodes\":[",
            "\"edges\":[",
            "\"forward\":",
            "\"stats\":{",
            "\"settled\":",
            "\"relaxed\":",
            "\"rounds\":",
            "\"cancelled\":",
        ] {
            assert!(pair.contains(key), "pair_json missing {key}: {pair}");
        }

        let expand = ws.expand_json_inner(0, 2, 20, None, true).unwrap();
        for key in ["\"nodeCount\":", "\"edgeCount\":", "\"truncated\":", "\"hubsHeld\":", "\"hop\":", "\"attrs\":"] {
            assert!(expand.contains(key), "expand_json missing {key}: {expand}");
        }
        // ExpandEdge intentionally omits `forward`.
        assert!(!expand.contains("\"forward\":"), "expand_json unexpectedly emitted forward: {expand}");

        let meet = ws.meet_json_inner(&[0, 3], None, Some(4), Some(10.0), 2, 10, false).unwrap();
        for key in [
            "\"bridges\":[",
            "\"seedsReached\":",
            "\"totalCost\":",
            "\"maxCost\":",
            "\"maxHops\":",
            "\"legs\":[",
            "\"seed\":",
            "\"totalCandidates\":",
        ] {
            assert!(meet.contains(key), "meet_json missing {key}: {meet}");
        }

        let ppr = ws.ppr_json_inner(&[0], None, Some(0.15), Some(1e-4), 10, false).unwrap();
        for key in ["\"scores\":[", "\"score\":", "\"pushes\":", "\"residualSum\":", "\"cancelled\":"] {
            assert!(ppr.contains(key), "ppr_json missing {key}: {ppr}");
        }

        let comp = ws.components_json_inner(5, None).unwrap();
        for key in ["\"componentCount\":", "\"isolated\":", "\"elapsedMs\":", "\"largest\":[", "\"root\":", "\"size\":"]
        {
            assert!(comp.contains(key), "components_json missing {key}: {comp}");
        }
    }

    #[test]
    fn wasm_range_reader_end_to_end_native_flow() {
        let raw = sample_bytes();
        let total = raw.len() as u64;
        assert_eq!(max_range_bytes(), MAX_RANGE_BYTES);

        let reader = WasmRangeReader::try_new(MAX_RANGE_BYTES).expect("construct reader");
        assert!(!reader.is_ready());
        let probe_hdr = reader.initial_header_range_header_inner().expect("probe header");
        assert!(probe_hdr.starts_with("bytes=0-"), "{probe_hdr}");

        let probe_end = (16_383u64).min(total - 1);
        let probe_end_usize = usize::try_from(probe_end).unwrap();
        let cr = format!("bytes 0-{probe_end}/{total}");
        let probe_res = reader
            .ingest_header_probe_inner(206, Some(&cr), Some("identity"), &raw[..=probe_end_usize])
            .expect("ingest probe");
        assert!(probe_res.contains("\"status\":\"ready\"") && probe_res.contains("\"dataset\":\"wasm-test\""));
        assert!(reader.is_ready());
        assert_eq!(reader.total_file_bytes(), Some(total));

        // Fetch and verify schema section via Range header.
        let schema_hdr = reader.section_range_header_inner("schema").expect("schema range").expect("non-empty schema");
        let (s_start, s_end) = parse_bytes_range(&schema_hdr);
        let s_cr = format!("bytes {s_start}-{s_end}/{total}");
        let schema_json = reader
            .ingest_schema_response_inner(
                206,
                Some(&s_cr),
                None,
                &raw[usize::try_from(s_start).unwrap()..=usize::try_from(s_end).unwrap()],
            )
            .expect("ingest schema");
        assert!(schema_json.contains("\"OWNS\""), "{schema_json}");

        // Fetch node 0 csr.off + neighbors via Range slices.
        let off_hdr = reader.node_csr_offset_range_header_inner(0).expect("csr.off header");
        let (o_start, o_end) = parse_bytes_range(&off_hdr);
        let o_cr = format!("bytes {o_start}-{o_end}/{total}");
        let plan_json = reader
            .decode_node_csr_arc_plan_inner(
                0,
                206,
                Some(&o_cr),
                None,
                &raw[usize::try_from(o_start).unwrap()..=usize::try_from(o_end).unwrap()],
                Some(10),
            )
            .expect("decode arc plan");
        assert!(plan_json.contains("\"nodeId\":0") && plan_json.contains("\"degree\":2"), "{plan_json}");

        // Extract adj and etype headers directly from header metadata to feed decode_node_neighbors_inner.
        let adj_hdr = reader.section_slice_range_header_inner("csr.adj", 0, 2).expect("adj slice");
        let et_hdr = reader.section_slice_range_header_inner("csr.etype", 0, 2).expect("etype slice");
        let (as_s, as_e) = parse_bytes_range(&adj_hdr);
        let (es_s, es_e) = parse_bytes_range(&et_hdr);
        let neighbors_json = reader
            .decode_node_neighbors_inner(
                0,
                2,
                206,
                Some(&format!("bytes {as_s}-{as_e}/{total}")),
                None,
                &raw[usize::try_from(as_s).unwrap()..=usize::try_from(as_e).unwrap()],
                206,
                Some(&format!("bytes {es_s}-{es_e}/{total}")),
                None,
                &raw[usize::try_from(es_s).unwrap()..=usize::try_from(es_e).unwrap()],
            )
            .expect("decode neighbors");
        assert!(neighbors_json.contains("\"edgeType\":\"OWNS\""), "{neighbors_json}");
        assert!(neighbors_json.contains("\"edgeType\":\"KNOWS\""), "{neighbors_json}");

        // Unknown section name and 200 OK full response rejected cleanly.
        assert!(reader.section_range_header_inner("nonexistent").is_err());
        assert!(reader.ingest_header_probe_inner(200, Some(&cr), None, &raw[..=probe_end_usize]).is_err());
    }

    fn parse_bytes_range(header: &str) -> (u64, u64) {
        let rest = header.strip_prefix("bytes=").expect("bytes= prefix");
        let (a, b) = rest.split_once('-').expect("dash");
        (a.parse().unwrap(), b.parse().unwrap())
    }
}
