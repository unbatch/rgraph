//! HTTP JSON request and response DTOs for `rgraphd`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use rgraph_core::attrs::AttrValue;
use rgraph_core::delta::{DeltaOverlay, DeltaStats};
use rgraph_core::engine::{
    HopStageSpec, HydratedNode, NamedHotBoundSpec, NamedHotPredicateSpec, QueryEngine, compile_hop_stages,
    parse_direction_str, parse_edge_types_mask, parse_label_mask,
};
use rgraph_core::expand::Neighbourhood;
use rgraph_core::graph::NodeId;
use rgraph_core::hot_cols::{EdgePredicate, HotColScope, NamedHotPredicate};
use rgraph_core::schema::{Direction, Schema};
use rgraph_core::search::Path;
use rgraph_core::snapshot::Snapshot;
use rgraph_core::temporal::{HopTemplate, TemporalBounds};

use super::Loaded;

/// Standard error payload returned for all 4xx/5xx responses.
#[derive(Debug, Serialize, Deserialize)]
pub struct ErrorResponse {
    pub error: String,
    pub detail: String,
}

/// Response of `GET /healthz`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealthResponse {
    pub status: &'static str,
    pub version: &'static str,
    pub git_sha: &'static str,
}

/// Snapshot metadata included in `/readyz` and `/admin/reload`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotOut {
    pub dataset: String,
    pub node_count: u32,
    pub edge_count: u64,
    pub created_at: i64,
    pub mapped_bytes: usize,
    pub hot_bytes: usize,
    #[serde(default)]
    pub accelerated_profiles: Vec<String>,
    #[serde(default)]
    pub accelerator_bytes: usize,
}

impl SnapshotOut {
    #[must_use]
    pub fn from_snapshot(snap: &Snapshot) -> Self {
        Self {
            dataset: snap.provenance.dataset.clone(),
            node_count: snap.provenance.node_count,
            edge_count: snap.provenance.edge_count,
            created_at: snap.provenance.created_at,
            mapped_bytes: snap.mapped_bytes(),
            hot_bytes: snap.hot_bytes(),
            accelerated_profiles: Vec::new(),
            accelerator_bytes: 0,
        }
    }

    #[must_use]
    pub fn from_loaded(loaded: &Loaded) -> Self {
        let mut out = Self::from_snapshot(&loaded.snapshot);
        out.accelerated_profiles = loaded.accelerators.keys().cloned().collect();
        out.accelerator_bytes = loaded.accelerator_bytes;
        out
    }
}

/// Response of `GET /readyz`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadyResponse {
    pub ready: bool,
    pub version: &'static str,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<SnapshotOut>,
}

/// Metadata for one configured dataset returned by `GET /v1/graphs`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphInfoOut {
    pub name: String,
    pub default: bool,
    pub default_profile: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_hot_bytes: Option<u64>,
    pub snapshot: SnapshotOut,
    pub delta: DeltaStatsOut,
}

/// Response of `GET /v1/graphs` (filtered to datasets accessible to the caller).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphsCatalogResponse {
    pub default_graph: String,
    pub graphs: Vec<GraphInfoOut>,
}

/// Serialized node with optional inline columnar attributes.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeOut {
    pub id: NodeId,
    pub label: String,
    pub key: String,
    pub name: String,
    pub degree: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attrs: Option<Map<String, Value>>,
}

impl NodeOut {
    #[must_use]
    pub fn from_snapshot(snap: &Snapshot, node: NodeId, include_attrs: bool) -> Self {
        Self::from_snapshot_with_delta(snap, None, node, include_attrs)
    }

    fn from_hydrated(h: HydratedNode) -> Self {
        let attrs = if h.attrs.is_empty() { None } else { Some(attrs_to_map(&h.attrs)) };
        Self { id: h.id, label: h.label, key: h.key, name: h.name, degree: h.degree, attrs }
    }

    #[must_use]
    pub fn from_snapshot_with_delta(
        snap: &Snapshot,
        delta: Option<&DeltaOverlay>,
        node: NodeId,
        include_attrs: bool,
    ) -> Self {
        let engine = QueryEngine::new(snap).with_optional_delta(delta);
        Self::from_hydrated(engine.hydrate_node(node, include_attrs))
    }
}

/// Serialized hop in a reconstructed path.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HopOut {
    pub from: NodeId,
    pub to: NodeId,
    #[serde(rename = "type")]
    pub edge_type: String,
    pub forward: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attrs: Option<Map<String, Value>>,
}

/// Serialized weighted path.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PathOut {
    pub cost: f64,
    pub hops: usize,
    pub nodes: Vec<NodeOut>,
    pub edges: Vec<HopOut>,
}

impl PathOut {
    #[must_use]
    pub fn from_path(snap: &Snapshot, path: &Path, include_attrs: bool) -> Self {
        Self::from_path_with_delta(snap, None, path, include_attrs)
    }

    #[must_use]
    pub fn from_path_with_delta(
        snap: &Snapshot,
        delta: Option<&DeltaOverlay>,
        path: &Path,
        include_attrs: bool,
    ) -> Self {
        let engine = QueryEngine::new(snap).with_optional_delta(delta);
        let hp = engine.hydrate_path(path, include_attrs);
        let nodes = hp.nodes.into_iter().map(NodeOut::from_hydrated).collect();
        let edges = hp
            .edges
            .into_iter()
            .map(|h| {
                let attrs = if h.attrs.is_empty() { None } else { Some(attrs_to_map(&h.attrs)) };
                HopOut { from: h.from, to: h.to, edge_type: h.edge_type, forward: h.forward, attrs }
            })
            .collect();
        Self { cost: hp.cost, hops: hp.hops, nodes, edges }
    }
}

/// Work statistics returned with path queries.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatsOut {
    pub settled: u64,
    pub relaxed: u64,
    pub elapsed_ms: f64,
}

/// Response body for `GET /nodes/search`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeSearchResponse {
    pub nodes: Vec<NodeOut>,
    pub count: usize,
    pub elapsed_ms: f64,
}

/// Maximum number of `namedPredicates` clauses accepted per HTTP/MCP request.
pub const MAX_NAMED_PREDICATES: usize = 32;

/// One extensible `RGRAPH01` named hot-column predicate clause (`namedPredicates`).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NamedPredicateRequest {
    pub name: String,
    pub scope: String,
    #[serde(default, rename = "type", alias = "colType", alias = "col_type")]
    pub col_type: Option<String>,
    #[serde(default)]
    pub min: Option<serde_json::Number>,
    #[serde(default)]
    pub max: Option<serde_json::Number>,
    #[serde(default, rename = "in", alias = "values", alias = "allowed")]
    pub values: Option<Vec<u32>>,
}

/// Owned, validated hot-column predicate combining built-in bounds with optional `RGRAPH01`
/// named hot-column predicate clauses.
#[derive(Debug, Default, Clone)]
pub struct OwnedEdgePredicate {
    pub min_ts: Option<i64>,
    pub max_ts: Option<i64>,
    pub min_amount: Option<f64>,
    pub max_amount: Option<f64>,
    pub named: Vec<NamedHotPredicateSpec>,
}

impl OwnedEdgePredicate {
    /// Returns `true` when no built-in or named hot-column predicate bounds are active.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.min_ts.is_none()
            && self.max_ts.is_none()
            && self.min_amount.is_none()
            && self.max_amount.is_none()
            && self.named.is_empty()
    }

    /// Borrow all configured named predicate clauses (zero allocations when empty).
    #[must_use]
    pub fn borrowed_named(&self) -> Vec<NamedHotPredicate<'_>> {
        if self.named.is_empty() {
            Vec::new()
        } else {
            self.named.iter().map(NamedHotPredicateSpec::as_borrowed).collect()
        }
    }

    /// Borrow as an [`EdgePredicate`] over the provided `borrowed_named` slice.
    #[must_use]
    pub fn as_edge_predicate<'a>(&'a self, named: &'a [NamedHotPredicate<'a>]) -> EdgePredicate<'a> {
        EdgePredicate {
            min_ts: self.min_ts,
            max_ts: self.max_ts,
            min_amount: self.min_amount,
            max_amount: self.max_amount,
            allowed_node_codes: None,
            min_node_score: None,
            max_node_score: None,
            named,
        }
    }
}

/// Chronological traversal constraints for `POST /paths/pair` and `POST /paths/yens`.
#[derive(Debug, Default, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TemporalRequest {
    #[serde(default)]
    pub monotonic: bool,
    #[serde(default)]
    pub min_ts: Option<i64>,
    #[serde(default)]
    pub max_ts: Option<i64>,
    #[serde(default)]
    pub min_gap: Option<i64>,
    #[serde(default)]
    pub max_gap: Option<i64>,
}

/// One hop stage of a typed path template (`hopTemplate`) on `POST /paths/pair` and `POST /paths/yens`.
#[derive(Debug, Default, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HopStageRequest {
    #[serde(default)]
    pub edge_types: Option<Vec<String>>,
    #[serde(default)]
    pub target_labels: Option<Vec<String>>,
}

/// Request body for `POST /paths/pair`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PairRequest {
    pub source: String,
    pub target: String,
    #[serde(default)]
    pub profile: Option<String>,
    #[serde(default)]
    pub max_hops: Option<u8>,
    #[serde(default)]
    pub cost_cap: Option<f64>,
    #[serde(default)]
    pub direction: Option<String>,
    #[serde(default, alias = "hubThreshold")]
    pub hub_degree: Option<u32>,
    #[serde(default)]
    pub edge_types: Option<Vec<String>>,
    #[serde(default)]
    pub allowed_labels: Option<Vec<String>>,
    #[serde(default)]
    pub exclude_labels: Option<Vec<String>>,
    #[serde(default)]
    pub min_ts: Option<i64>,
    #[serde(default)]
    pub max_ts: Option<i64>,
    #[serde(default)]
    pub min_amount: Option<f64>,
    #[serde(default)]
    pub max_amount: Option<f64>,
    #[serde(default)]
    pub named_predicates: Option<Vec<NamedPredicateRequest>>,
    #[serde(default)]
    pub temporal: Option<TemporalRequest>,
    #[serde(default)]
    pub hop_template: Option<Vec<HopStageRequest>>,
    #[serde(default)]
    pub include_attrs: bool,
}

/// Response body for `POST /paths/pair`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PairResponse {
    pub found: bool,
    pub path: Option<PathOut>,
    pub stats: StatsOut,
}

/// Request body for `POST /paths/yens`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct YensRequest {
    pub source: String,
    pub target: String,
    #[serde(default)]
    pub k: Option<usize>,
    #[serde(default)]
    pub max_candidates: Option<usize>,
    #[serde(default)]
    pub profile: Option<String>,
    #[serde(default)]
    pub max_hops: Option<u8>,
    #[serde(default)]
    pub cost_cap: Option<f64>,
    #[serde(default)]
    pub direction: Option<String>,
    #[serde(default, alias = "hubThreshold")]
    pub hub_degree: Option<u32>,
    #[serde(default)]
    pub edge_types: Option<Vec<String>>,
    #[serde(default)]
    pub allowed_labels: Option<Vec<String>>,
    #[serde(default)]
    pub exclude_labels: Option<Vec<String>>,
    #[serde(default)]
    pub min_ts: Option<i64>,
    #[serde(default)]
    pub max_ts: Option<i64>,
    #[serde(default)]
    pub min_amount: Option<f64>,
    #[serde(default)]
    pub max_amount: Option<f64>,
    #[serde(default)]
    pub named_predicates: Option<Vec<NamedPredicateRequest>>,
    #[serde(default)]
    pub temporal: Option<TemporalRequest>,
    #[serde(default)]
    pub hop_template: Option<Vec<HopStageRequest>>,
    #[serde(default)]
    pub include_attrs: bool,
}

/// Response body for `POST /paths/yens`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct YensResponse {
    pub paths: Vec<PathOut>,
    pub spur_searches: u32,
    pub budget_exhausted: bool,
    pub stats: StatsOut,
}

/// Request body for `POST /paths/shortest` and `POST /paths/pattern`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EnumerateRequest {
    pub source: String,
    pub target: String,
    #[serde(default)]
    pub min_hops: Option<u8>,
    #[serde(default)]
    pub max_hops: Option<u8>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub budget: Option<u64>,
    #[serde(default)]
    pub profile: Option<String>,
    #[serde(default)]
    pub direction: Option<String>,
    #[serde(default, alias = "hubThreshold")]
    pub hub_degree: Option<u32>,
    #[serde(default)]
    pub edge_types: Option<Vec<String>>,
    #[serde(default)]
    pub allowed_labels: Option<Vec<String>>,
    #[serde(default)]
    pub exclude_labels: Option<Vec<String>>,
    #[serde(default)]
    pub min_ts: Option<i64>,
    #[serde(default)]
    pub max_ts: Option<i64>,
    #[serde(default)]
    pub min_amount: Option<f64>,
    #[serde(default)]
    pub max_amount: Option<f64>,
    #[serde(default)]
    pub named_predicates: Option<Vec<NamedPredicateRequest>>,
    #[serde(default)]
    pub include_attrs: bool,
}

/// Response body for `POST /paths/shortest` and `POST /paths/pattern`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnumerateResponse {
    pub paths: Vec<PathOut>,
    pub truncated: bool,
    pub stats: StatsOut,
}

/// Request body for `POST /paths/expand`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExpandRequest {
    pub node: String,
    #[serde(default)]
    pub depth: Option<u8>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub profile: Option<String>,
    #[serde(default)]
    pub direction: Option<String>,
    #[serde(default, alias = "hubThreshold")]
    pub hub_degree: Option<u32>,
    #[serde(default)]
    pub edge_types: Option<Vec<String>>,
    #[serde(default)]
    pub allowed_labels: Option<Vec<String>>,
    #[serde(default)]
    pub exclude_labels: Option<Vec<String>>,
    #[serde(default)]
    pub min_ts: Option<i64>,
    #[serde(default)]
    pub max_ts: Option<i64>,
    #[serde(default)]
    pub min_amount: Option<f64>,
    #[serde(default)]
    pub max_amount: Option<f64>,
    #[serde(default)]
    pub named_predicates: Option<Vec<NamedPredicateRequest>>,
    #[serde(default)]
    pub include_attrs: bool,
}

/// One node in an expanded neighbourhood.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExpandNodeOut {
    #[serde(flatten)]
    pub node: NodeOut,
    pub hop: u8,
}

/// One edge in an expanded induced subgraph.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExpandEdgeOut {
    pub from: NodeId,
    pub to: NodeId,
    #[serde(rename = "type")]
    pub edge_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attrs: Option<Map<String, Value>>,
}

/// Response body for `POST /paths/expand`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExpandResponse {
    pub nodes: Vec<ExpandNodeOut>,
    pub edges: Vec<ExpandEdgeOut>,
    pub truncated: bool,
    pub hubs_held: usize,
    pub elapsed_ms: f64,
}

impl ExpandResponse {
    #[must_use]
    pub fn from_neighbourhood(snap: &Snapshot, n: &Neighbourhood, include_attrs: bool, elapsed_ms: f64) -> Self {
        Self::from_neighbourhood_with_delta(snap, None, n, include_attrs, elapsed_ms)
    }

    #[must_use]
    pub fn from_neighbourhood_with_delta(
        snap: &Snapshot,
        delta: Option<&DeltaOverlay>,
        n: &Neighbourhood,
        include_attrs: bool,
        elapsed_ms: f64,
    ) -> Self {
        let engine = QueryEngine::new(snap).with_optional_delta(delta);
        let hn = engine.hydrate_neighbourhood(n, include_attrs);
        let nodes = hn
            .nodes
            .into_iter()
            .map(|en| ExpandNodeOut { node: NodeOut::from_hydrated(en.node), hop: en.hop })
            .collect();
        let edges = hn
            .edges
            .into_iter()
            .map(|e| {
                let attrs = if e.attrs.is_empty() { None } else { Some(attrs_to_map(&e.attrs)) };
                ExpandEdgeOut { from: e.from, to: e.to, edge_type: e.edge_type, attrs }
            })
            .collect();
        Self { nodes, edges, truncated: hn.truncated, hubs_held: hn.hubs_held, elapsed_ms }
    }
}

/// Summary of one weakly connected component returned by `GET /components`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComponentOut {
    pub root: NodeOut,
    pub size: u32,
}

/// Response body for `GET /components`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComponentsResponse {
    pub component_count: usize,
    pub isolated: u64,
    pub largest: Vec<ComponentOut>,
    pub elapsed_ms: f64,
}

/// Request body for `POST /jobs/cross`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CrossRequest {
    pub left: Vec<String>,
    pub right: Vec<String>,
    #[serde(default)]
    pub profile: Option<String>,
    #[serde(default)]
    pub max_hops: Option<u8>,
    #[serde(default)]
    pub cost_cap: Option<f64>,
    #[serde(default)]
    pub direction: Option<String>,
    #[serde(default, alias = "hubThreshold")]
    pub hub_degree: Option<u32>,
    #[serde(default)]
    pub edge_types: Option<Vec<String>>,
    #[serde(default)]
    pub allowed_labels: Option<Vec<String>>,
    #[serde(default)]
    pub exclude_labels: Option<Vec<String>>,
    #[serde(default)]
    pub min_ts: Option<i64>,
    #[serde(default)]
    pub max_ts: Option<i64>,
    #[serde(default)]
    pub min_amount: Option<f64>,
    #[serde(default)]
    pub max_amount: Option<f64>,
    #[serde(default)]
    pub named_predicates: Option<Vec<NamedPredicateRequest>>,
    #[serde(default)]
    pub include_attrs: bool,
}

/// One matched pair inside a completed cross-product job.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CrossMatchOut {
    pub source: String,
    pub target: String,
    pub path: PathOut,
}

const fn default_true() -> bool {
    true
}

/// Request body for `POST /admin/reload`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReloadRequest {
    pub path: Option<String>,
    #[serde(default = "default_true")]
    pub verify_checksums: bool,
}

/// Response body for `GET /schema`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaResponse {
    pub degree_penalty_alpha: f64,
    pub tie_break_eps: f64,
    pub symmetric: bool,
    pub labels: Vec<LabelOut>,
    pub edge_types: Vec<EdgeTypeOut>,
    pub profiles: Vec<ProfileOut>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LabelOut {
    pub id: u8,
    pub name: String,
    pub penalized: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EdgeTypeOut {
    pub id: u8,
    pub name: String,
    pub base_weight: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reverse_weight: Option<f64>,
    pub directed: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProfileOut {
    pub name: String,
    pub direction: String,
    pub hub_threshold: u32,
    pub max_hops: u8,
    pub default_cost_cap: f64,
    pub exempt_endpoints: bool,
    pub allowed_types: Vec<String>,
    pub mass_limits: BTreeMap<String, u32>,
}

impl SchemaResponse {
    #[must_use]
    pub fn from_schema(schema: &Schema) -> Self {
        let labels =
            schema.labels.iter().map(|l| LabelOut { id: l.id, name: l.name.clone(), penalized: l.penalized }).collect();
        let edge_types = schema
            .edge_types
            .iter()
            .map(|e| EdgeTypeOut {
                id: e.id,
                name: e.name.clone(),
                base_weight: e.base_weight,
                reverse_weight: e.reverse_weight,
                directed: e.directed,
            })
            .collect();
        let profiles = schema
            .profiles
            .iter()
            .map(|p| {
                let allowed_types = schema
                    .edge_types
                    .iter()
                    .filter(|e| (p.allowed_types & (1u64 << e.id)) != 0)
                    .map(|e| e.name.clone())
                    .collect();
                let mass_limits =
                    p.mass_limits.iter().map(|(&et, &lim)| (schema.edge_type_name(et).to_string(), lim)).collect();
                ProfileOut {
                    name: p.name.clone(),
                    direction: p.direction.as_str().to_string(),
                    hub_threshold: p.hub_threshold,
                    max_hops: p.max_hops,
                    default_cost_cap: p.default_cost_cap,
                    exempt_endpoints: p.exempt_endpoints,
                    allowed_types,
                    mass_limits,
                }
            })
            .collect();
        Self {
            degree_penalty_alpha: schema.degree_penalty_alpha,
            tie_break_eps: schema.tie_break_eps,
            symmetric: schema.is_symmetric(),
            labels,
            edge_types,
            profiles,
        }
    }
}

/// Request body for `POST /paths/reach`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReachRequest {
    pub seed: String,
    #[serde(default)]
    pub profile: Option<String>,
    #[serde(default)]
    pub max_hops: Option<u8>,
    #[serde(default)]
    pub cost_cap: Option<f64>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub direction: Option<String>,
    #[serde(default, alias = "hubThreshold")]
    pub hub_degree: Option<u32>,
    #[serde(default)]
    pub edge_types: Option<Vec<String>>,
    #[serde(default)]
    pub allowed_labels: Option<Vec<String>>,
    #[serde(default)]
    pub exclude_labels: Option<Vec<String>>,
    #[serde(default)]
    pub min_ts: Option<i64>,
    #[serde(default)]
    pub max_ts: Option<i64>,
    #[serde(default)]
    pub min_amount: Option<f64>,
    #[serde(default)]
    pub max_amount: Option<f64>,
    #[serde(default)]
    pub named_predicates: Option<Vec<NamedPredicateRequest>>,
    #[serde(default)]
    pub include_attrs: bool,
}

/// One settled node in a `POST /paths/reach` result.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReachEntryOut {
    pub node: NodeOut,
    pub cost: f64,
    pub hops: u8,
}

/// Response body for `POST /paths/reach`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReachResponse {
    pub entries: Vec<ReachEntryOut>,
    pub total_reached: usize,
    pub truncated: bool,
    pub stats: StatsOut,
}

/// Request body for `POST /paths/meet`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MeetRequest {
    pub seeds: Vec<String>,
    #[serde(default)]
    pub min_seeds: Option<usize>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub profile: Option<String>,
    #[serde(default)]
    pub max_hops: Option<u8>,
    #[serde(default)]
    pub cost_cap: Option<f64>,
    #[serde(default)]
    pub direction: Option<String>,
    #[serde(default, alias = "hubThreshold")]
    pub hub_degree: Option<u32>,
    #[serde(default)]
    pub edge_types: Option<Vec<String>>,
    #[serde(default)]
    pub allowed_labels: Option<Vec<String>>,
    #[serde(default)]
    pub exclude_labels: Option<Vec<String>>,
    #[serde(default)]
    pub min_ts: Option<i64>,
    #[serde(default)]
    pub max_ts: Option<i64>,
    #[serde(default)]
    pub min_amount: Option<f64>,
    #[serde(default)]
    pub max_amount: Option<f64>,
    #[serde(default)]
    pub named_predicates: Option<Vec<NamedPredicateRequest>>,
    #[serde(default)]
    pub include_attrs: bool,
}

/// One seed leg reaching a common bridge node in a `POST /paths/meet` result.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MeetLegOut {
    pub seed: NodeOut,
    pub cost: f64,
    pub hops: u8,
}

/// One common bridge node in a `POST /paths/meet` result.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MeetBridgeOut {
    pub node: NodeOut,
    pub seeds_reached: usize,
    pub total_cost: f64,
    pub max_cost: f64,
    pub max_hops: u8,
    pub legs: Vec<MeetLegOut>,
}

/// Response body for `POST /paths/meet`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MeetResponse {
    pub bridges: Vec<MeetBridgeOut>,
    pub stats: StatsOut,
}

/// Request body for `POST /paths/cycles`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CyclesRequest {
    pub seed: String,
    #[serde(default)]
    pub min_hops: Option<u8>,
    #[serde(default)]
    pub max_hops: Option<u8>,
    #[serde(default)]
    pub cost_cap: Option<f64>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub budget: Option<u64>,
    #[serde(default)]
    pub profile: Option<String>,
    #[serde(default)]
    pub direction: Option<String>,
    #[serde(default, alias = "hubThreshold")]
    pub hub_degree: Option<u32>,
    #[serde(default)]
    pub edge_types: Option<Vec<String>>,
    #[serde(default)]
    pub allowed_labels: Option<Vec<String>>,
    #[serde(default)]
    pub exclude_labels: Option<Vec<String>>,
    #[serde(default)]
    pub min_ts: Option<i64>,
    #[serde(default)]
    pub max_ts: Option<i64>,
    #[serde(default)]
    pub min_amount: Option<f64>,
    #[serde(default)]
    pub max_amount: Option<f64>,
    #[serde(default)]
    pub named_predicates: Option<Vec<NamedPredicateRequest>>,
    #[serde(default)]
    pub temporal: Option<TemporalRequest>,
    #[serde(default)]
    pub include_attrs: bool,
}

/// Response body for `POST /paths/cycles`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CyclesResponse {
    pub cycles: Vec<PathOut>,
    pub truncated: bool,
    pub stats: StatsOut,
}

/// Request body for `POST /paths/ppr`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PprRequest {
    pub seeds: Vec<String>,
    #[serde(default)]
    pub alpha: Option<f64>,
    #[serde(default)]
    pub eps: Option<f64>,
    #[serde(default)]
    pub max_pushes: Option<usize>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub profile: Option<String>,
    #[serde(default)]
    pub direction: Option<String>,
    #[serde(default, alias = "hubThreshold")]
    pub hub_degree: Option<u32>,
    #[serde(default)]
    pub edge_types: Option<Vec<String>>,
    #[serde(default)]
    pub allowed_labels: Option<Vec<String>>,
    #[serde(default)]
    pub exclude_labels: Option<Vec<String>>,
    #[serde(default)]
    pub min_ts: Option<i64>,
    #[serde(default)]
    pub max_ts: Option<i64>,
    #[serde(default)]
    pub min_amount: Option<f64>,
    #[serde(default)]
    pub max_amount: Option<f64>,
    #[serde(default)]
    pub named_predicates: Option<Vec<NamedPredicateRequest>>,
    #[serde(default)]
    pub include_attrs: bool,
}

/// One scored node in a `POST /paths/ppr` result.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PprScoreOut {
    pub node: NodeOut,
    pub score: f64,
}

/// Response body for `POST /paths/ppr`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PprResponse {
    pub scores: Vec<PprScoreOut>,
    pub pushes: u64,
    pub residual_sum: f64,
    pub elapsed_ms: f64,
}

/// Parse an optional direction string into [`Direction`].
///
/// # Errors
///
/// Returns an error message if `raw` is `Some` and is not a recognized direction name.
pub fn parse_direction(raw: Option<&str>) -> Result<Option<Direction>, String> {
    match raw {
        None => Ok(None),
        Some(s) => parse_direction_str(s).map(Some).map_err(|_| {
            format!("invalid direction '{s}' (expected undirected, outgoing, incoming, schema, or schema_reverse)")
        }),
    }
}

/// Convert a list of edge type names into a `u64` bitmask using `schema`.
///
/// # Errors
///
/// Returns an error message if any edge type name is unknown in `schema`.
pub fn parse_edge_types(schema: &Schema, names: Option<&[String]>) -> Result<Option<u64>, String> {
    let Some(names) = names else {
        return Ok(None);
    };
    if names.is_empty() {
        return Ok(Some(0));
    }
    parse_edge_types_mask(schema, names).map(Some).map_err(|e| e.to_string())
}

/// Convert optional `allowedLabels` and `excludeLabels` lists into a 256-bit node-label mask.
///
/// # Errors
///
/// Returns an error message if any label name is unknown in `schema`.
pub fn parse_label_filter(
    schema: &Schema,
    allowed: Option<&[String]>,
    excluded: Option<&[String]>,
) -> Result<Option<[u64; 4]>, String> {
    if allowed.is_none() && excluded.is_none() {
        return Ok(None);
    }
    if allowed.is_some_and(<[String]>::is_empty) {
        if let Some(ex) = excluded
            && !ex.is_empty()
        {
            // Still validate excluded label names even if allowed list is empty.
            parse_label_mask(schema, None, Some(ex)).map_err(|e| e.to_string())?;
        }
        return Ok(Some([0u64; 4]));
    }
    let eff_excluded = excluded.filter(|l| !l.is_empty());
    if allowed.is_none() && eff_excluded.is_none() {
        return Ok(Some(rgraph_core::graph::ALL_LABELS));
    }
    parse_label_mask(schema, allowed, eff_excluded).map_err(|e| e.to_string())
}

/// Convert optional numeric edge predicate bounds into a validated [`EdgePredicate`].
///
/// # Errors
///
/// Returns an error message if bounds are non-finite or inverted (`min > max`).
pub fn parse_edge_predicate(
    min_ts: Option<i64>,
    max_ts: Option<i64>,
    min_amount: Option<f64>,
    max_amount: Option<f64>,
) -> Result<EdgePredicate<'static>, String> {
    let pred = EdgePredicate {
        min_ts,
        max_ts,
        min_amount,
        max_amount,
        allowed_node_codes: None,
        min_node_score: None,
        max_node_score: None,
        named: &[],
    };
    pred.validate()?;
    Ok(pred)
}

fn parse_finite_f64_bound(n: &serde_json::Number, label: &str) -> Result<f64, String> {
    let v = n.as_f64().ok_or_else(|| format!("invalid {label} '{n}'"))?;
    if !v.is_finite() {
        return Err(format!("non-finite {label} '{n}'"));
    }
    Ok(v)
}

fn parse_finite_f32_bound(n: &serde_json::Number, label: &str) -> Result<f32, String> {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "JSON numbers parse as f64; f32 hot-column bounds intentionally narrow and are checked for finiteness"
    )]
    let v = parse_finite_f64_bound(n, label)? as f32;
    if !v.is_finite() {
        return Err(format!("non-finite {label} '{n}'"));
    }
    Ok(v)
}

fn parse_u32_bound(n: &serde_json::Number, label: &str) -> Result<u32, String> {
    n.as_u64().and_then(|v| u32::try_from(v).ok()).ok_or_else(|| format!("invalid {label} '{n}'"))
}

fn parse_one_named_predicate(req: &NamedPredicateRequest) -> Result<NamedHotPredicateSpec, String> {
    if req.name.trim().is_empty() {
        return Err("named hot column predicate name must not be empty".to_string());
    }
    let scope = match req.scope.trim().to_ascii_lowercase().as_str() {
        "node" => HotColScope::Node,
        "arc" | "edge" => HotColScope::Arc,
        other => return Err(format!("invalid named predicate scope '{other}' (expected node, arc, or edge)")),
    };
    let ty = req.col_type.as_deref().unwrap_or(if req.values.is_some() { "u32" } else { "f64" });
    let ty_norm = ty.trim().to_ascii_lowercase();
    if req.values.is_some() && ty_norm != "u32" {
        return Err(format!("named predicate '{}': 'in' is only supported for type 'u32'", req.name));
    }
    let bound = match ty_norm.as_str() {
        "i64" => {
            let min =
                req.min.as_ref().map(|n| n.as_i64().ok_or_else(|| format!("invalid i64 min '{n}'"))).transpose()?;
            let max =
                req.max.as_ref().map(|n| n.as_i64().ok_or_else(|| format!("invalid i64 max '{n}'"))).transpose()?;
            NamedHotBoundSpec::I64 { min, max }
        }
        "u32" => {
            if let Some(vals) = &req.values {
                if req.min.is_some() || req.max.is_some() {
                    return Err(format!("named predicate '{}': 'in' cannot be combined with 'min' or 'max'", req.name));
                }
                NamedHotBoundSpec::U32In(vals.clone())
            } else {
                let min = req.min.as_ref().map(|n| parse_u32_bound(n, "u32 min")).transpose()?;
                let max = req.max.as_ref().map(|n| parse_u32_bound(n, "u32 max")).transpose()?;
                NamedHotBoundSpec::U32Range { min, max }
            }
        }
        "f32" => {
            let min = req.min.as_ref().map(|n| parse_finite_f32_bound(n, "f32 min")).transpose()?;
            let max = req.max.as_ref().map(|n| parse_finite_f32_bound(n, "f32 max")).transpose()?;
            NamedHotBoundSpec::F32 { min, max }
        }
        "f64" => {
            let min = req.min.as_ref().map(|n| parse_finite_f64_bound(n, "f64 min")).transpose()?;
            let max = req.max.as_ref().map(|n| parse_finite_f64_bound(n, "f64 max")).transpose()?;
            NamedHotBoundSpec::F64 { min, max }
        }
        other => {
            return Err(format!("invalid named predicate type '{other}' (expected i64, u32, f32, or f64)"));
        }
    };
    let spec = NamedHotPredicateSpec { name: req.name.clone(), scope, bound };
    spec.as_borrowed().validate()?;
    Ok(spec)
}

/// Parse optional `namedPredicates` request items into validated [`NamedHotPredicateSpec`]s.
///
/// # Errors
///
/// Returns an error message if the clause count exceeds `MAX_NAMED_PREDICATES` or any clause is malformed.
pub fn parse_named_predicates(reqs: Option<&[NamedPredicateRequest]>) -> Result<Vec<NamedHotPredicateSpec>, String> {
    let Some(reqs) = reqs else {
        return Ok(Vec::new());
    };
    if reqs.len() > MAX_NAMED_PREDICATES {
        return Err(format!("namedPredicates exceeds maximum of {MAX_NAMED_PREDICATES} clauses (got {})", reqs.len()));
    }
    reqs.iter().map(parse_one_named_predicate).collect()
}

/// Convert optional built-in and `RGRAPH01` named hot-column predicate bounds into a validated
/// [`OwnedEdgePredicate`].
///
/// # Errors
///
/// Returns an error message if any built-in or named predicate bound is malformed or invalid.
pub fn parse_edge_predicate_with_named(
    min_ts: Option<i64>,
    max_ts: Option<i64>,
    min_amount: Option<f64>,
    max_amount: Option<f64>,
    named: Option<&[NamedPredicateRequest]>,
) -> Result<OwnedEdgePredicate, String> {
    let named_specs = parse_named_predicates(named)?;
    let owned = OwnedEdgePredicate { min_ts, max_ts, min_amount, max_amount, named: named_specs };
    let borrowed = owned.borrowed_named();
    owned.as_edge_predicate(&borrowed).validate()?;
    Ok(owned)
}

/// Parse optional [`TemporalRequest`] into validated [`TemporalBounds`].
///
/// # Errors
///
/// Returns an error message if temporal bounds are inverted or negative where disallowed.
pub fn parse_temporal(req: Option<&TemporalRequest>) -> Result<TemporalBounds, String> {
    let Some(r) = req else {
        return Ok(TemporalBounds::none());
    };
    let bounds = TemporalBounds {
        monotonic: r.monotonic,
        min_ts: r.min_ts,
        max_ts: r.max_ts,
        min_gap: r.min_gap,
        max_gap: r.max_gap,
    };
    bounds.validate()?;
    Ok(bounds)
}

/// Parse optional `hopTemplate` stages into a validated [`HopTemplate`].
///
/// # Errors
///
/// Returns an error message if the stage count exceeds `max_stages` or references unknown schema names.
pub fn parse_hop_template(
    schema: &Schema,
    stages: Option<&[HopStageRequest]>,
    max_stages: usize,
) -> Result<Option<HopTemplate>, String> {
    let Some(stages) = stages else {
        return Ok(None);
    };
    if stages.is_empty() {
        return Ok(None);
    }
    let specs: Vec<HopStageSpec> = stages
        .iter()
        .map(|st| HopStageSpec {
            edge_types: st.edge_types.clone().filter(|v| !v.is_empty()),
            target_labels: st.target_labels.clone().filter(|v| !v.is_empty()),
        })
        .collect();
    compile_hop_stages(schema, &specs, Some(max_stages)).map(Some).map_err(|e| e.to_string())
}

/// Edge addition item for `POST /admin/delta`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeltaEdgeIn {
    pub from: String,
    pub to: String,
    #[serde(rename = "type")]
    pub edge_type: String,
    #[serde(default)]
    pub weight: Option<f32>,
    #[serde(default)]
    pub timestamp: Option<i64>,
    #[serde(default)]
    pub amount: Option<f64>,
}

/// Edge tombstone item for `POST /admin/delta`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeltaDeleteEdgeIn {
    pub from: String,
    pub to: String,
    #[serde(rename = "type")]
    pub edge_type: String,
}

/// Node attribute patch item for `POST /admin/delta`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeltaNodePatchIn {
    pub node: String,
    pub attrs: BTreeMap<String, Value>,
}

/// Request body for `POST /admin/delta`.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeltaApplyRequest {
    #[serde(default)]
    pub add_edges: Vec<DeltaEdgeIn>,
    #[serde(default)]
    pub delete_edges: Vec<DeltaDeleteEdgeIn>,
    #[serde(default)]
    pub patch_node_attrs: Vec<DeltaNodePatchIn>,
}

/// Response body for `GET /admin/delta`, `POST /admin/delta`, and `DELETE /admin/delta`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaStatsOut {
    pub revision: u64,
    pub added_edges: usize,
    pub deleted_edges: usize,
    pub patched_nodes: usize,
    pub max_added_edges: usize,
    pub max_deleted_edges: usize,
    pub max_patched_nodes: usize,
}

impl From<DeltaStats> for DeltaStatsOut {
    fn from(s: DeltaStats) -> Self {
        Self {
            revision: s.revision,
            added_edges: s.added_edges,
            deleted_edges: s.deleted_edges,
            patched_nodes: s.patched_nodes,
            max_added_edges: s.max_added_edges,
            max_deleted_edges: s.max_deleted_edges,
            max_patched_nodes: s.max_patched_nodes,
        }
    }
}

/// Convert a scalar JSON value into an [`AttrValue`] for delta node attribute patches.
///
/// # Errors
///
/// Returns an error message if `val` is not a string, boolean, or finite number.
pub fn json_to_attr_value(val: &Value) -> Result<AttrValue, String> {
    match val {
        Value::String(s) => Ok(AttrValue::String(s.clone())),
        Value::Bool(b) => Ok(AttrValue::Bool(*b)),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(AttrValue::Int(i))
            } else if let Some(u) = n.as_u64() {
                #[expect(
                    clippy::cast_precision_loss,
                    reason = "u64 JSON integers above i64::MAX fall back to f64 in AttrValue::Float"
                )]
                let fallback = AttrValue::Float(u as f64);
                Ok(i64::try_from(u).map_or(fallback, AttrValue::Int))
            } else if let Some(f) = n.as_f64().filter(|f| f.is_finite()) {
                Ok(AttrValue::Float(f))
            } else {
                Err("attribute number must be finite".to_string())
            }
        }
        _ => Err("attribute patch values must be JSON string, number, or boolean".to_string()),
    }
}

fn attr_to_json(v: &AttrValue) -> Value {
    match v {
        AttrValue::String(s) => Value::String(s.clone()),
        AttrValue::Int(i) => Value::from(*i),
        AttrValue::Float(f) => serde_json::Number::from_f64(*f).map_or(Value::Null, Value::Number),
        AttrValue::Bool(b) => Value::Bool(*b),
        _ => Value::Null,
    }
}

fn attrs_to_map(attrs: &[(String, AttrValue)]) -> Map<String, Value> {
    let mut map = Map::with_capacity(attrs.len());
    for (k, v) in attrs {
        map.insert(k.clone(), attr_to_json(v));
    }
    map
}
