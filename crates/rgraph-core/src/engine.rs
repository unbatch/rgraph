//! Unified [`QueryEngine`] facade consolidating profile resolution, view construction,
//! predicate/temporal/template/delta dispatch, cooperative cancellation, and delta-aware
//! structured hydration across `rgraph-cli`, `rgraph-service` (HTTP + MCP), `rgraph-ffi`,
//! `rgraph-py`, and `rgraph-wasm`.

use std::collections::BTreeMap;
use std::fmt::{self, Write as _};

use crate::accel::{AccelScratch, ProfileAccelerator};
use crate::analytics::{CyclesResult, MeetResult, PprResult, ReachResult};
use crate::attrs::AttrValue;
use crate::components::{self, Components};
use crate::delta::{DeltaEdge, DeltaError, DeltaOverlay, DeltaStats};
use crate::enumerate::Enumerated;
use crate::expand::Neighbourhood;
use crate::graph::{ALL_LABELS, CancelToken, HopRules, NodeId, NoopHopFilter, View};
use crate::hot_cols::{EdgePredicate, HotColBound, HotColScope, NamedHotPredicate};
use crate::query::{CyclesQuery, EnumerateQuery, ExpandQuery, MeetQuery, PairQuery, PprQuery, ReachQuery, YenQuery};
use crate::report::{self, json_str};
use crate::schema::{Direction, Profile, Schema};
use crate::search::{Path, SearchStats, Searcher};
use crate::snapshot::Snapshot;
use crate::temporal::{HopStage, HopTemplate, TemporalBounds};
use crate::yen::{Ranked, YenStats};

/// Structured error returned by [`QueryEngine`] operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineError {
    /// Invalid parameter, unknown profile/label/edge-type, malformed JSON, or invalid predicate/temporal bounds.
    InvalidArgument(String),
    /// Referenced node ID or external key does not exist in the snapshot.
    NotFound(String),
    /// Query was cooperatively cancelled via [`CancelToken`].
    Cancelled(String),
    /// [`DeltaOverlay`] validation or capacity limit error.
    Delta(DeltaError),
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidArgument(msg) | Self::NotFound(msg) | Self::Cancelled(msg) => f.write_str(msg),
            Self::Delta(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for EngineError {}

impl From<DeltaError> for EngineError {
    fn from(value: DeltaError) -> Self {
        Self::Delta(value)
    }
}

/// One typed hop stage specified by edge-type names and target-label names.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct HopStageSpec {
    pub edge_types: Option<Vec<String>>,
    pub target_labels: Option<Vec<String>>,
}

/// Owned typed predicate bound for an extensible `RGRAPH01` named hot column inside [`QuerySpec`].
#[derive(Debug, Clone, PartialEq)]
pub enum NamedHotBoundSpec {
    I64 { min: Option<i64>, max: Option<i64> },
    U32Range { min: Option<u32>, max: Option<u32> },
    U32In(Vec<u32>),
    F32 { min: Option<f32>, max: Option<f32> },
    F64 { min: Option<f64>, max: Option<f64> },
}

/// Owned predicate clause targeting an extensible `RGRAPH01` named hot column inside [`QuerySpec`].
#[derive(Debug, Clone, PartialEq)]
pub struct NamedHotPredicateSpec {
    pub name: String,
    pub scope: HotColScope,
    pub bound: NamedHotBoundSpec,
}

impl NamedHotPredicateSpec {
    /// Borrow as a zero-copy [`NamedHotPredicate`] for [`EdgePredicate`] pushdown.
    #[must_use]
    pub fn as_borrowed(&self) -> NamedHotPredicate<'_> {
        let bound = match &self.bound {
            NamedHotBoundSpec::I64 { min, max } => HotColBound::I64 { min: *min, max: *max },
            NamedHotBoundSpec::U32Range { min, max } => HotColBound::U32Range { min: *min, max: *max },
            NamedHotBoundSpec::U32In(vals) => HotColBound::U32In(vals.as_slice()),
            NamedHotBoundSpec::F32 { min, max } => HotColBound::F32 { min: *min, max: *max },
            NamedHotBoundSpec::F64 { min, max } => HotColBound::F64 { min: *min, max: *max },
        };
        NamedHotPredicate { name: self.name.as_str(), scope: self.scope, bound }
    }
}

/// Unified query specification accepted by [`QueryEngine`] across CLI, HTTP/MCP, FFI, Python, and WASM.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct QuerySpec {
    pub profile: Option<String>,
    pub direction: Option<Direction>,
    pub hub_threshold: Option<u32>,
    /// Raw edge-type bitmask override (`allowedTypes`).
    pub allowed_types: Option<u64>,
    /// Named edge-type override (`edgeTypes`).
    pub edge_types: Option<Vec<String>>,
    /// Restrict intermediate nodes to these label names (`allowedLabels`).
    pub allowed_labels: Option<Vec<String>>,
    /// Exclude intermediate nodes with these label names (`excludeLabels`).
    pub exclude_labels: Option<Vec<String>>,
    /// Direct 256-bit label mask override (if precomputed by caller).
    pub label_mask: Option<[u64; 4]>,
    // Hot-column predicate (`EdgePredicate`)
    pub min_ts: Option<i64>,
    pub max_ts: Option<i64>,
    pub min_amount: Option<f64>,
    pub max_amount: Option<f64>,
    pub allowed_node_codes: Option<Vec<u32>>,
    pub min_node_score: Option<f32>,
    pub max_node_score: Option<f32>,
    /// Optional additional predicates targeting extensible `RGRAPH01` named hot columns.
    pub named_predicates: Vec<NamedHotPredicateSpec>,
    // Temporal & HopTemplate
    pub temporal: Option<TemporalBounds>,
    pub hop_template_spec: Option<String>,
    pub hop_template_stages: Option<Vec<HopStageSpec>>,
    /// Optional upper bound on `hop_template` stage count (e.g. `16` in `rgraph-service`).
    pub max_template_stages: Option<usize>,
    // Algorithm parameters
    pub max_hops: Option<u8>,
    pub min_hops: Option<u8>,
    pub cost_cap: Option<f64>,
    pub limit: Option<usize>,
    pub max_candidates: Option<usize>,
    pub budget: Option<u64>,
    pub use_potential: Option<bool>,
    pub min_seeds: Option<usize>,
    pub alpha: Option<f64>,
    pub eps: Option<f64>,
    pub max_pushes: Option<usize>,
    pub include_attrs: bool,
}

impl QuerySpec {
    /// Parse a JSON options object into [`QuerySpec`] (zero external dependencies).
    ///
    /// Accepts both `camelCase` and `snake_case` keys for all scalar, predicate, temporal,
    /// hop-template, edge-type, and label-filter options.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if the JSON syntax, field names, or value types are invalid.
    #[expect(
        clippy::too_many_lines,
        reason = "multi-step routine kept inline for sequential readability and performance"
    )]
    pub fn from_json(raw: Option<&str>) -> Result<Self, EngineError> {
        let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(Self::default());
        };
        let mut p = JsonParser::new(text);
        p.expect_byte(b'{').map_err(EngineError::InvalidArgument)?;
        let mut spec = Self::default();
        let mut flat_monotonic: Option<bool> = None;
        let mut flat_min_gap: Option<i64> = None;
        let mut flat_max_gap: Option<i64> = None;

        p.skip_ws();
        if p.peek() == Some(b'}') {
            p.pos += 1;
            p.skip_ws();
            if p.pos != p.bytes.len() {
                return Err(EngineError::InvalidArgument("trailing characters after JSON object".to_string()));
            }
            return Ok(spec);
        }

        loop {
            let key = p.parse_string().map_err(EngineError::InvalidArgument)?;
            p.expect_byte(b':').map_err(EngineError::InvalidArgument)?;
            p.skip_ws();
            if p.eat_null() {
                // Explicit null leaves field unset.
            } else {
                match key.as_str() {
                    "profile" => spec.profile = Some(p.parse_string().map_err(EngineError::InvalidArgument)?),
                    "direction" => {
                        let d = p.parse_string().map_err(EngineError::InvalidArgument)?;
                        spec.direction = Some(parse_direction_str(&d)?);
                    }
                    "maxHops" | "max_hops" => spec.max_hops = Some(p.parse_u8().map_err(EngineError::InvalidArgument)?),
                    "minHops" | "min_hops" => spec.min_hops = Some(p.parse_u8().map_err(EngineError::InvalidArgument)?),
                    "costCap" | "cost_cap" => {
                        spec.cost_cap = Some(p.parse_f64().map_err(EngineError::InvalidArgument)?);
                    }
                    "limit" => spec.limit = Some(p.parse_usize().map_err(EngineError::InvalidArgument)?),
                    "maxCandidates" | "max_candidates" => {
                        spec.max_candidates = Some(p.parse_usize().map_err(EngineError::InvalidArgument)?);
                    }
                    "budget" => spec.budget = Some(p.parse_u64().map_err(EngineError::InvalidArgument)?),
                    "usePotential" | "use_potential" => {
                        spec.use_potential = Some(p.parse_bool().map_err(EngineError::InvalidArgument)?);
                    }
                    "includeAttrs" | "include_attrs" => {
                        spec.include_attrs = p.parse_bool().map_err(EngineError::InvalidArgument)?;
                    }
                    "hubThreshold" | "hub_threshold" | "hubDegree" | "hub_degree" => {
                        spec.hub_threshold = Some(p.parse_u32().map_err(EngineError::InvalidArgument)?);
                    }
                    "allowedTypes" | "allowed_types" => {
                        spec.allowed_types = Some(p.parse_u64().map_err(EngineError::InvalidArgument)?);
                    }
                    "edgeTypes" | "edge_types" => {
                        spec.edge_types = Some(p.parse_string_array().map_err(EngineError::InvalidArgument)?);
                    }
                    "allowedLabels" | "allowed_labels" => {
                        spec.allowed_labels = Some(p.parse_string_array().map_err(EngineError::InvalidArgument)?);
                    }
                    "excludeLabels" | "exclude_labels" => {
                        spec.exclude_labels = Some(p.parse_string_array().map_err(EngineError::InvalidArgument)?);
                    }
                    "minSeeds" | "min_seeds" => {
                        spec.min_seeds = Some(p.parse_usize().map_err(EngineError::InvalidArgument)?);
                    }
                    "alpha" => spec.alpha = Some(p.parse_f64().map_err(EngineError::InvalidArgument)?),
                    "eps" => spec.eps = Some(p.parse_f64().map_err(EngineError::InvalidArgument)?),
                    "maxPushes" | "max_pushes" => {
                        spec.max_pushes = Some(p.parse_usize().map_err(EngineError::InvalidArgument)?);
                    }
                    "minTs" | "min_ts" => spec.min_ts = Some(p.parse_i64().map_err(EngineError::InvalidArgument)?),
                    "maxTs" | "max_ts" => spec.max_ts = Some(p.parse_i64().map_err(EngineError::InvalidArgument)?),
                    "minAmount" | "min_amount" => {
                        spec.min_amount = Some(p.parse_f64().map_err(EngineError::InvalidArgument)?);
                    }
                    "maxAmount" | "max_amount" => {
                        spec.max_amount = Some(p.parse_f64().map_err(EngineError::InvalidArgument)?);
                    }
                    "allowedNodeCodes" | "allowed_node_codes" => {
                        spec.allowed_node_codes = Some(p.parse_u32_array().map_err(EngineError::InvalidArgument)?);
                    }
                    "minNodeScore" | "min_node_score" => {
                        let v = narrow_finite_f32(p.parse_f64().map_err(EngineError::InvalidArgument)?, || {
                            "minNodeScore must be finite".to_string()
                        })
                        .map_err(EngineError::InvalidArgument)?;
                        spec.min_node_score = Some(v);
                    }
                    "maxNodeScore" | "max_node_score" => {
                        let v = narrow_finite_f32(p.parse_f64().map_err(EngineError::InvalidArgument)?, || {
                            "maxNodeScore must be finite".to_string()
                        })
                        .map_err(EngineError::InvalidArgument)?;
                        spec.max_node_score = Some(v);
                    }
                    "monotonic" => flat_monotonic = Some(p.parse_bool().map_err(EngineError::InvalidArgument)?),
                    "minGap" | "min_gap" => flat_min_gap = Some(p.parse_i64().map_err(EngineError::InvalidArgument)?),
                    "maxGap" | "max_gap" => flat_max_gap = Some(p.parse_i64().map_err(EngineError::InvalidArgument)?),
                    "temporal" => {
                        spec.temporal = Some(parse_temporal_object(&mut p).map_err(EngineError::InvalidArgument)?);
                    }
                    "predicate" => {
                        parse_predicate_object(&mut p, &mut spec).map_err(EngineError::InvalidArgument)?;
                    }
                    "namedPredicates" | "named_predicates" => {
                        spec.named_predicates
                            .extend(parse_named_predicates_array(&mut p).map_err(EngineError::InvalidArgument)?);
                    }
                    "hopTemplate" | "hop_template" => {
                        p.skip_ws();
                        if p.peek() == Some(b'"') {
                            spec.hop_template_spec = Some(p.parse_string().map_err(EngineError::InvalidArgument)?);
                        } else if p.peek() == Some(b'[') {
                            spec.hop_template_stages =
                                Some(parse_hop_stages_array(&mut p).map_err(EngineError::InvalidArgument)?);
                        } else {
                            return Err(EngineError::InvalidArgument(
                                "hopTemplate must be a string spec or array of stage objects".to_string(),
                            ));
                        }
                    }
                    other => return Err(EngineError::InvalidArgument(format!("unknown option '{other}'"))),
                }
            }
            p.skip_ws();
            match p.peek() {
                Some(b',') => p.pos += 1,
                Some(b'}') => {
                    p.pos += 1;
                    break;
                }
                _ => return Err(EngineError::InvalidArgument("expected ',' or '}' in options JSON".to_string())),
            }
        }
        p.skip_ws();
        if p.pos != p.bytes.len() {
            return Err(EngineError::InvalidArgument("trailing characters after JSON object".to_string()));
        }
        if flat_monotonic.is_some() || flat_min_gap.is_some() || flat_max_gap.is_some() {
            let mut tb = spec.temporal.unwrap_or_else(TemporalBounds::none);
            if let Some(m) = flat_monotonic
                && spec.temporal.is_none()
            {
                tb.monotonic = m;
            }
            if let Some(g) = flat_min_gap
                && tb.min_gap.is_none()
            {
                tb.min_gap = Some(g);
            }
            if let Some(g) = flat_max_gap
                && tb.max_gap.is_none()
            {
                tb.max_gap = Some(g);
            }
            spec.temporal = Some(tb);
        }
        Ok(spec)
    }

    /// Borrow an [`EdgePredicate`] over this specification's built-in hot-column bounds.
    ///
    /// Note: to include [`Self::named_predicates`], use [`Self::borrowed_named_predicates`] with
    /// [`Self::edge_predicate_with_named`].
    #[must_use]
    pub fn edge_predicate(&self) -> EdgePredicate<'_> {
        EdgePredicate {
            min_ts: self.min_ts,
            max_ts: self.max_ts,
            min_amount: self.min_amount,
            max_amount: self.max_amount,
            allowed_node_codes: self.allowed_node_codes.as_deref(),
            min_node_score: self.min_node_score,
            max_node_score: self.max_node_score,
            named: &[],
        }
    }

    /// Borrow an [`EdgePredicate`] combining built-in bounds with a caller-owned borrowed slice
    /// of [`NamedHotPredicate`]s (produced from [`Self::named_predicates`]).
    #[must_use]
    pub fn edge_predicate_with_named<'a>(&'a self, named: &'a [NamedHotPredicate<'a>]) -> EdgePredicate<'a> {
        EdgePredicate {
            min_ts: self.min_ts,
            max_ts: self.max_ts,
            min_amount: self.min_amount,
            max_amount: self.max_amount,
            allowed_node_codes: self.allowed_node_codes.as_deref(),
            min_node_score: self.min_node_score,
            max_node_score: self.max_node_score,
            named,
        }
    }

    /// Borrow all [`NamedHotPredicate`] clauses configured on this specification (zero allocations
    /// when `named_predicates` is empty).
    #[must_use]
    pub fn borrowed_named_predicates(&self) -> Vec<NamedHotPredicate<'_>> {
        if self.named_predicates.is_empty() {
            Vec::new()
        } else {
            self.named_predicates.iter().map(NamedHotPredicateSpec::as_borrowed).collect()
        }
    }
}

/// Parse a direction name (`undirected`/`both`, `outgoing`/`out`/`forward`,
/// `incoming`/`in`/`reverse`, `schema`/`mixed`, `schema_reverse`/`schema-reverse`).
///
/// # Errors
///
/// Returns [`EngineError::InvalidArgument`] if `raw` is not a recognized direction name.
pub fn parse_direction_str(raw: &str) -> Result<Direction, EngineError> {
    let trimmed = raw.trim();
    if let Some(d) = Direction::from_name(trimmed) {
        return Ok(d);
    }
    match trimmed.to_ascii_lowercase().as_str() {
        "out" => Ok(Direction::Outgoing),
        "in" => Ok(Direction::Incoming),
        "schema-reverse" => Ok(Direction::SchemaReverse),
        other => Err(EngineError::InvalidArgument(format!("invalid direction '{other}'"))),
    }
}

/// Resolve a slice of edge-type names into a 64-bit mask against `schema`.
///
/// # Errors
///
/// Returns [`EngineError::InvalidArgument`] if `names` is empty or contains an unknown edge type.
pub fn parse_edge_types_mask(schema: &Schema, names: &[String]) -> Result<u64, EngineError> {
    if names.is_empty() {
        return Err(EngineError::InvalidArgument("edgeTypes must not be empty".to_string()));
    }
    let mut mask = 0u64;
    for raw in names {
        let name = raw.trim();
        let id = schema
            .edge_type_by_name(name)
            .ok_or_else(|| EngineError::InvalidArgument(format!("unknown edge type '{name}'")))?;
        mask |= 1u64 << id;
    }
    Ok(mask)
}

/// Resolve optional `allowed_labels` / `exclude_labels` slices into a 256-bit label mask.
///
/// # Errors
///
/// Returns [`EngineError::InvalidArgument`] if a provided list is empty or names an unknown label.
pub fn parse_label_mask(
    schema: &Schema,
    allowed: Option<&[String]>,
    exclude: Option<&[String]>,
) -> Result<Option<[u64; 4]>, EngineError> {
    if allowed.is_none() && exclude.is_none() {
        return Ok(None);
    }
    let mut mask = if let Some(list) = allowed {
        if list.is_empty() {
            return Err(EngineError::InvalidArgument("allowedLabels must not be empty".to_string()));
        }
        let mut m = [0u64; 4];
        for raw in list {
            let name = raw.trim();
            let id = schema
                .label_by_name(name)
                .ok_or_else(|| EngineError::InvalidArgument(format!("unknown label '{name}'")))?;
            m[(id >> 6) as usize] |= 1u64 << (id & 63);
        }
        m
    } else {
        ALL_LABELS
    };
    if let Some(list) = exclude {
        if list.is_empty() {
            return Err(EngineError::InvalidArgument("excludeLabels must not be empty".to_string()));
        }
        for raw in list {
            let name = raw.trim();
            let id = schema
                .label_by_name(name)
                .ok_or_else(|| EngineError::InvalidArgument(format!("unknown label '{name}'")))?;
            mask[(id >> 6) as usize] &= !(1u64 << (id & 63));
        }
    }
    Ok(Some(mask))
}

/// Compile a slice of [`HopStageSpec`] into a validated [`HopTemplate`].
///
/// # Errors
///
/// Returns [`EngineError::InvalidArgument`] if `stages` is empty, exceeds `max_stages`,
/// or references unknown edge types or labels.
pub fn compile_hop_stages(
    schema: &Schema,
    stages: &[HopStageSpec],
    max_stages: Option<usize>,
) -> Result<HopTemplate, EngineError> {
    if stages.is_empty() {
        return Err(EngineError::InvalidArgument("hopTemplate must contain at least one stage".to_string()));
    }
    if let Some(cap) = max_stages
        && stages.len() > cap
    {
        return Err(EngineError::InvalidArgument(format!(
            "hopTemplate length ({}) exceeds maximum ({cap})",
            stages.len()
        )));
    }
    let mut compiled = Vec::with_capacity(stages.len());
    for (idx, st) in stages.iter().enumerate() {
        let allowed_types = match st.edge_types.as_deref() {
            None => schema.all_edge_types_mask(),
            Some([]) => {
                return Err(EngineError::InvalidArgument(format!("hopTemplate[{idx}].edgeTypes must not be empty")));
            }
            Some(list) => {
                let mut m = 0u64;
                for raw in list {
                    let name = raw.trim();
                    if name == "*" {
                        m = schema.all_edge_types_mask();
                        break;
                    }
                    let id = schema.edge_type_by_name(name).ok_or_else(|| {
                        EngineError::InvalidArgument(format!("hopTemplate[{idx}]: unknown edge type '{name}'"))
                    })?;
                    m |= 1u64 << id;
                }
                m
            }
        };
        let target_labels = match st.target_labels.as_deref() {
            None => ALL_LABELS,
            Some([]) => {
                return Err(EngineError::InvalidArgument(format!("hopTemplate[{idx}].targetLabels must not be empty")));
            }
            Some(list) => {
                let mut m = [0u64; 4];
                for raw in list {
                    let name = raw.trim();
                    if name == "*" {
                        m = ALL_LABELS;
                        break;
                    }
                    let id = schema.label_by_name(name).ok_or_else(|| {
                        EngineError::InvalidArgument(format!("hopTemplate[{idx}]: unknown label '{name}'"))
                    })?;
                    m[(id >> 6) as usize] |= 1u64 << (id & 63);
                }
                m
            }
        };
        compiled.push(HopStage::new(allowed_types, target_labels));
    }
    Ok(HopTemplate::new(compiled))
}

/// Validated, pre-resolved execution context built from a [`QuerySpec`] against a [`Snapshot`].
#[derive(Debug, Clone)]
pub struct ResolvedQuery {
    pub profile: Profile,
    pub rules: HopRules,
    pub direction_override: Option<Direction>,
    pub hub_override: Option<u32>,
    pub edge_types_override: Option<u64>,
    pub label_mask: Option<[u64; 4]>,
    pub temporal: TemporalBounds,
    pub hop_template: Option<HopTemplate>,
    pub max_hops: u8,
    pub cost_cap: f64,
}

impl ResolvedQuery {
    /// Returns `true` if a Tier 2 [`ProfileAccelerator`] for `self.profile` can answer this query
    /// exactly (i.e. no ad-hoc overrides, no predicates, no temporal/template constraints, and no
    /// active delta topology mutations).
    #[must_use]
    pub fn can_use_accelerator(&self, pred: &EdgePredicate<'_>, has_delta_topology: bool) -> bool {
        !has_delta_topology
            && self.direction_override.is_none()
            && self.hub_override.is_none()
            && self.edge_types_override.is_none()
            && self.label_mask.is_none_or(|m| m == ALL_LABELS)
            && pred.is_empty()
            && !self.temporal.is_active()
            && self.hop_template.is_none()
    }

    /// Construct a base [`View`] applying profile, compiled [`HopRules`], optional [`DeltaOverlay`],
    /// and all resolved overrides.
    #[must_use]
    pub fn view<'a>(&'a self, snap: &'a Snapshot, delta: Option<&'a DeltaOverlay>) -> View<'a, NoopHopFilter> {
        let mut view = snap.view_with_rules(&self.profile, &self.rules);
        if let Some(d) = delta {
            view = view.with_delta(d);
        }
        if let Some(dir) = self.direction_override {
            view = view.with_direction(dir);
        }
        if let Some(hub) = self.hub_override {
            view = view.with_hub_threshold(hub);
        }
        if let Some(et) = self.edge_types_override {
            view = view.with_allowed_types(et);
        }
        if let Some(lm) = self.label_mask {
            view = view.with_allowed_labels(lm);
        }
        view
    }
}

/// Structured hydrated node (with delta-merged attributes when requested).
#[derive(Debug, Clone, PartialEq)]
pub struct HydratedNode {
    pub id: NodeId,
    pub label: String,
    pub key: String,
    pub name: String,
    pub degree: u32,
    pub attrs: Vec<(String, AttrValue)>,
}

/// Structured hydrated path hop (with delta-merged edge attributes when requested).
#[derive(Debug, Clone, PartialEq)]
pub struct HydratedHop {
    pub from: NodeId,
    pub to: NodeId,
    pub edge_type: String,
    pub forward: bool,
    pub attrs: Vec<(String, AttrValue)>,
}

/// Structured hydrated weighted path.
#[derive(Debug, Clone, PartialEq)]
pub struct HydratedPath {
    pub cost: f64,
    pub hops: usize,
    pub nodes: Vec<HydratedNode>,
    pub edges: Vec<HydratedHop>,
}

/// Structured hydrated node inside an expanded neighbourhood.
#[derive(Debug, Clone, PartialEq)]
pub struct HydratedExpandNode {
    pub node: HydratedNode,
    pub hop: u8,
}

/// Structured hydrated induced edge inside an expanded neighbourhood.
#[derive(Debug, Clone, PartialEq)]
pub struct HydratedExpandEdge {
    pub from: NodeId,
    pub to: NodeId,
    pub edge_type: String,
    pub attrs: Vec<(String, AttrValue)>,
}

/// Structured hydrated neighbourhood subgraph.
#[derive(Debug, Clone, PartialEq)]
pub struct HydratedNeighbourhood {
    pub nodes: Vec<HydratedExpandNode>,
    pub edges: Vec<HydratedExpandEdge>,
    pub truncated: bool,
    pub hubs_held: usize,
}

/// One edge addition entry in a [`DeltaMutation`] batch.
#[derive(Debug, Clone, PartialEq)]
pub struct DeltaAddEdgeSpec {
    pub from: String,
    pub to: String,
    pub edge_type: String,
    pub weight: Option<f32>,
    pub timestamp: Option<i64>,
    pub amount: Option<f64>,
}

/// One base-edge tombstone entry in a [`DeltaMutation`] batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeltaDeleteEdgeSpec {
    pub from: String,
    pub to: String,
    pub edge_type: String,
}

/// One node attribute patch entry in a [`DeltaMutation`] batch.
#[derive(Debug, Clone, PartialEq)]
pub struct DeltaPatchNodeSpec {
    pub node: String,
    pub attrs: Vec<(String, AttrValue)>,
}

/// Transactional CDC mutation batch targeting a [`DeltaOverlay`].
#[derive(Debug, Default, Clone, PartialEq)]
pub struct DeltaMutation {
    pub add_edges: Vec<DeltaAddEdgeSpec>,
    pub delete_edges: Vec<DeltaDeleteEdgeSpec>,
    pub patch_nodes: Vec<DeltaPatchNodeSpec>,
}

impl DeltaMutation {
    /// Parse a JSON delta mutation payload (`{ "addEdges": [...], "deleteEdges": [...], "patchNodes": [...] }`).
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if the JSON syntax, field names, or entry values are invalid.
    pub fn from_json(raw: &str) -> Result<Self, EngineError> {
        let mut p = JsonParser::new(raw.trim());
        p.expect_byte(b'{').map_err(EngineError::InvalidArgument)?;
        let mut out = Self::default();
        p.skip_ws();
        if p.peek() == Some(b'}') {
            p.pos += 1;
            p.skip_ws();
            if p.pos != p.bytes.len() {
                return Err(EngineError::InvalidArgument("trailing characters after JSON object".to_string()));
            }
            return Ok(out);
        }
        loop {
            let key = p.parse_string().map_err(EngineError::InvalidArgument)?;
            p.expect_byte(b':').map_err(EngineError::InvalidArgument)?;
            p.skip_ws();
            if p.eat_null() {
                // Ignore null.
            } else {
                match key.as_str() {
                    "addEdges" | "add_edges" => {
                        out.add_edges = parse_add_edges_array(&mut p).map_err(EngineError::InvalidArgument)?;
                    }
                    "deleteEdges" | "delete_edges" => {
                        out.delete_edges = parse_delete_edges_array(&mut p).map_err(EngineError::InvalidArgument)?;
                    }
                    "patchNodes" | "patch_nodes" => {
                        out.patch_nodes = parse_patch_nodes_array(&mut p).map_err(EngineError::InvalidArgument)?;
                    }
                    other => {
                        return Err(EngineError::InvalidArgument(format!("unknown delta mutation field '{other}'")));
                    }
                }
            }
            p.skip_ws();
            match p.peek() {
                Some(b',') => p.pos += 1,
                Some(b'}') => {
                    p.pos += 1;
                    break;
                }
                _ => return Err(EngineError::InvalidArgument("expected ',' or '}' in delta JSON".to_string())),
            }
        }
        p.skip_ws();
        if p.pos != p.bytes.len() {
            return Err(EngineError::InvalidArgument("trailing characters after delta JSON".to_string()));
        }
        Ok(out)
    }

    /// Transactionally validate and apply this mutation batch to `base`, returning the updated
    /// [`DeltaOverlay`] on success or leaving `base` untouched on any validation/capacity error.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError`] if any referenced node/edge type is missing or a delta capacity/validation check fails.
    pub fn apply_to(&self, snap: &Snapshot, base: &DeltaOverlay) -> Result<DeltaOverlay, EngineError> {
        let mut next = base.clone();
        let resolve_node_spec = |spec: &str, role: &str| -> Result<NodeId, EngineError> {
            if let Some(id) = snap.resolve_ref(spec) {
                return Ok(id);
            }
            if let Ok(raw_id) = spec.trim().parse::<NodeId>()
                && (raw_id as usize) < snap.graph.node_count()
            {
                return Ok(raw_id);
            }
            Err(EngineError::NotFound(format!("{role} node '{spec}' not found")))
        };
        let resolve_edge_type = |spec: &str| -> Result<u8, EngineError> {
            if let Some(id) = snap.schema.edge_type_by_name(spec.trim()) {
                return Ok(id);
            }
            if let Ok(id) = spec.trim().parse::<u8>()
                && (id as usize) < snap.schema.edge_types.len()
            {
                return Ok(id);
            }
            Err(EngineError::InvalidArgument(format!("unknown edge type '{spec}'")))
        };

        for e in &self.add_edges {
            let u = resolve_node_spec(&e.from, "from")?;
            let v = resolve_node_spec(&e.to, "to")?;
            let et = resolve_edge_type(&e.edge_type)?;
            let mut de = DeltaEdge::new(u, v, et);
            if let Some(w) = e.weight {
                de = de.with_weight(w);
            }
            if let Some(ts) = e.timestamp {
                de = de.with_timestamp(ts);
            }
            if let Some(amt) = e.amount {
                de = de.with_amount(amt);
            }
            next.add_edge(de)?;
        }
        for e in &self.delete_edges {
            let u = resolve_node_spec(&e.from, "from")?;
            let v = resolve_node_spec(&e.to, "to")?;
            let et = resolve_edge_type(&e.edge_type)?;
            next.delete_edge(u, v, et)?;
        }
        for p in &self.patch_nodes {
            let nid = resolve_node_spec(&p.node, "patch")?;
            for (k, v) in &p.attrs {
                next.patch_node_attr(nid, k.clone(), v.clone())?;
            }
        }
        Ok(next)
    }
}

/// Format [`DeltaStats`] as a zero-dependency JSON object string.
#[must_use]
pub fn delta_stats_to_json(stats: &DeltaStats) -> String {
    format!(
        "{{\"revision\":{},\"addedEdges\":{},\"deletedEdges\":{},\"patchedNodes\":{},\"maxAddedEdges\":{},\"maxDeletedEdges\":{},\"maxPatchedNodes\":{}}}",
        stats.revision,
        stats.added_edges,
        stats.deleted_edges,
        stats.patched_nodes,
        stats.max_added_edges,
        stats.max_deleted_edges,
        stats.max_patched_nodes
    )
}

/// Shared execution facade over a [`Snapshot`] with optional default profile name and optional
/// [`DeltaOverlay`].
#[derive(Debug, Clone, Copy)]
pub struct QueryEngine<'a> {
    snap: &'a Snapshot,
    default_profile: Option<&'a str>,
    delta: Option<&'a DeltaOverlay>,
}

impl<'a> QueryEngine<'a> {
    /// Create a [`QueryEngine`] over `snap`.
    #[must_use]
    pub const fn new(snap: &'a Snapshot) -> Self {
        Self { snap, default_profile: None, delta: None }
    }

    /// Override the fallback default profile name used when `QuerySpec::profile` is `None`.
    #[must_use]
    pub const fn with_default_profile(mut self, name: &'a str) -> Self {
        self.default_profile = Some(name);
        self
    }

    /// Attach a [`DeltaOverlay`] for both traversal and attribute hydration.
    #[must_use]
    pub const fn with_delta(mut self, delta: &'a DeltaOverlay) -> Self {
        self.delta = Some(delta);
        self
    }

    /// Attach an optional [`DeltaOverlay`].
    #[must_use]
    pub const fn with_optional_delta(mut self, delta: Option<&'a DeltaOverlay>) -> Self {
        self.delta = delta;
        self
    }

    #[must_use]
    #[inline]
    pub const fn snapshot(&self) -> &'a Snapshot {
        self.snap
    }

    #[must_use]
    #[inline]
    pub const fn delta(&self) -> Option<&'a DeltaOverlay> {
        self.delta
    }

    /// Resolve a node reference (`"Label:key"`, raw key, or `"#id"`).
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::NotFound`] if `spec` does not resolve to a node in the snapshot.
    pub fn resolve_node(&self, spec: &str) -> Result<NodeId, EngineError> {
        self.snap.resolve_ref(spec).ok_or_else(|| EngineError::NotFound(format!("node '{spec}' not found")))
    }

    /// Resolve a profile name using consistent cross-surface rules:
    /// 1. Explicit non-empty `requested` -> exact match in `schema.profiles`, or `"default"` fallback.
    /// 2. `None` -> configured `default_profile` (if any), else schema's `"default"` profile, else
    ///    `schema.default_profile()`.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if an explicit profile name is unknown.
    pub fn resolve_profile(&self, requested: Option<&str>) -> Result<Profile, EngineError> {
        let req = requested.map(str::trim).filter(|s| !s.is_empty());
        if let Some(name) = req {
            if let Some(p) = self.snap.schema.profile_by_name(name) {
                return Ok(p.clone());
            }
            if name == "default" {
                return Ok(self.snap.schema.default_profile());
            }
            return Err(EngineError::InvalidArgument(format!("unknown profile '{name}'")));
        }
        if let Some(def) = self.default_profile
            && let Some(p) = self.snap.schema.profile_by_name(def)
        {
            return Ok(p.clone());
        }
        Ok(self.snap.schema.default_profile())
    }

    /// Validate and resolve a [`QuerySpec`] into a [`ResolvedQuery`] ready for view construction and dispatch.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if the profile, filters, bounds, temporal rules,
    /// or hop template are invalid.
    pub fn resolve(&self, spec: &QuerySpec) -> Result<ResolvedQuery, EngineError> {
        let profile = self.resolve_profile(spec.profile.as_deref())?;
        let rules = self.snap.profile_rules(&profile);

        let edge_types_override = if let Some(ref names) = spec.edge_types {
            Some(parse_edge_types_mask(&self.snap.schema, names)?)
        } else {
            spec.allowed_types
        };

        let label_mask = if let Some(mask) = spec.label_mask {
            Some(mask)
        } else {
            parse_label_mask(&self.snap.schema, spec.allowed_labels.as_deref(), spec.exclude_labels.as_deref())?
        };

        let named_borrowed = spec.borrowed_named_predicates();
        let pred = spec.edge_predicate_with_named(&named_borrowed);
        pred.validate().map_err(EngineError::InvalidArgument)?;

        let mut temporal = spec.temporal.unwrap_or_else(TemporalBounds::none);
        if temporal.is_active() {
            if let Some(lo) = pred.min_ts {
                temporal.min_ts = Some(temporal.min_ts.map_or(lo, |cur| cur.max(lo)));
            }
            if let Some(hi) = pred.max_ts {
                temporal.max_ts = Some(temporal.max_ts.map_or(hi, |cur| cur.min(hi)));
            }
        }
        temporal.validate().map_err(EngineError::InvalidArgument)?;

        let hop_template = if let Some(ref stages) = spec.hop_template_stages {
            Some(compile_hop_stages(&self.snap.schema, stages, spec.max_template_stages)?)
        } else if let Some(ref raw_spec) = spec.hop_template_spec {
            let trimmed = raw_spec.trim();
            if trimmed.is_empty() {
                None
            } else {
                let tpl = HopTemplate::parse(&self.snap.schema, trimmed).map_err(EngineError::InvalidArgument)?;
                if let Some(cap) = spec.max_template_stages
                    && tpl.len() > cap
                {
                    return Err(EngineError::InvalidArgument(format!(
                        "hopTemplate length ({}) exceeds maximum ({cap})",
                        tpl.len()
                    )));
                }
                Some(tpl)
            }
        } else {
            None
        };

        let max_hops = spec.max_hops.unwrap_or(profile.max_hops);
        let cost_cap = spec.cost_cap.unwrap_or(profile.default_cost_cap);
        if !cost_cap.is_finite() || cost_cap <= 0.0 {
            return Err(EngineError::InvalidArgument(format!("costCap must be finite and > 0.0, got {cost_cap}")));
        }

        Ok(ResolvedQuery {
            profile,
            rules,
            direction_override: spec.direction,
            hub_override: spec.hub_threshold,
            edge_types_override,
            label_mask,
            temporal,
            hop_template,
            max_hops,
            cost_cap,
        })
    }

    /// Search nodes by case-insensitive key/name substring or top degree, respecting optional label filter.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if `label` is unknown in the snapshot schema.
    pub fn search_nodes(
        &self,
        query: &str,
        label: Option<&str>,
        limit: usize,
        sort_by_degree: bool,
        cancel: CancelToken<'_>,
    ) -> Result<Vec<NodeId>, EngineError> {
        let label_filter = match label.map(str::trim).filter(|s| !s.is_empty()) {
            Some(name) => Some(
                self.snap
                    .schema
                    .label_by_name(name)
                    .ok_or_else(|| EngineError::InvalidArgument(format!("unknown label '{name}'")))?,
            ),
            None => None,
        };
        let lim = if limit == 0 { 20 } else { limit };
        let nodes = if sort_by_degree {
            self.snap.search_nodes_by_degree(query, label_filter, lim, cancel)
        } else {
            self.snap.search_nodes(query, label_filter, lim, cancel)
        };
        Ok(nodes)
    }

    /// Validate that a non-temporal query (`enumerate`, `expand`, `reach`, `meet`, `ppr`,
    /// `components`) does not silently ignore unsupported chronological `temporal` (`monotonic` /
    /// `min_gap` / `max_gap`) or `hop_template` options, and fold any pure `[min_ts, max_ts]`
    /// window from `resolved.temporal` into `pred`.
    fn fold_non_temporal_constraints<'s>(
        query_name: &str,
        resolved: &ResolvedQuery,
        mut pred: EdgePredicate<'s>,
    ) -> Result<EdgePredicate<'s>, EngineError> {
        if resolved.hop_template.is_some() {
            return Err(EngineError::InvalidArgument(format!(
                "hopTemplate is only supported on pair and yens queries, not {query_name}"
            )));
        }
        if resolved.temporal.monotonic || resolved.temporal.min_gap.is_some() || resolved.temporal.max_gap.is_some() {
            return Err(EngineError::InvalidArgument(format!(
                "temporal chronological constraints (monotonic/minGap/maxGap) are only supported on pair, yens, and cycles queries, not {query_name}"
            )));
        }
        if let Some(lo) = resolved.temporal.min_ts {
            pred.min_ts = Some(pred.min_ts.map_or(lo, |cur| cur.max(lo)));
        }
        if let Some(hi) = resolved.temporal.max_ts {
            pred.max_ts = Some(pred.max_ts.map_or(hi, |cur| cur.min(hi)));
        }
        pred.validate().map_err(EngineError::InvalidArgument)?;
        Ok(pred)
    }

    /// Execute a hop-constrained weighted shortest-path query (`source -> target`), dispatching
    /// automatically across Tier 2 [`ProfileAccelerator`] (when provided and eligible),
    /// temporal / hop-template solver, and predicate-pushed Bellman-Ford / A*.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if `spec` fails validation.
    #[expect(
        clippy::too_many_arguments,
        reason = "public engine entry point accepts explicit query inputs and optional accelerator"
    )]
    pub fn pair_with_accel(
        &self,
        searcher: &mut Searcher,
        accel: Option<&ProfileAccelerator>,
        scratch: Option<&mut AccelScratch>,
        source: NodeId,
        target: NodeId,
        spec: &QuerySpec,
        cancel: CancelToken<'_>,
    ) -> Result<(Option<Path>, SearchStats), EngineError> {
        let resolved = self.resolve(spec)?;
        let named_borrowed = spec.borrowed_named_predicates();
        let pred = spec.edge_predicate_with_named(&named_borrowed);
        let has_delta_topo = self.delta.is_some_and(DeltaOverlay::has_topology_changes);
        if let (Some(acc), Some(sc)) = (accel, scratch)
            && resolved.can_use_accelerator(&pred, has_delta_topo)
            && acc.matches_profile(&self.snap.graph, &resolved.profile)
        {
            return Ok(acc.pair_with_cancel(
                &self.snap.graph,
                sc,
                source,
                target,
                resolved.cost_cap,
                resolved.max_hops,
                cancel,
            ));
        }
        let view = resolved.view(self.snap, self.delta);
        let mut q = PairQuery::new(source, target)
            .max_hops(resolved.max_hops)
            .cost_cap(resolved.cost_cap)
            .use_potential(spec.use_potential.unwrap_or(true))
            .temporal(resolved.temporal)
            .cancel(cancel);
        if let Some(ref tpl) = resolved.hop_template {
            q = q.hop_template(tpl);
        }
        Ok(if pred.is_empty() { q.run(searcher, view) } else { q.run(searcher, view.with_filter(pred)) })
    }

    /// Execute a hop-constrained weighted shortest-path query (`source -> target`).
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if `spec` fails validation.
    pub fn pair(
        &self,
        searcher: &mut Searcher,
        source: NodeId,
        target: NodeId,
        spec: &QuerySpec,
        cancel: CancelToken<'_>,
    ) -> Result<(Option<Path>, SearchStats), EngineError> {
        self.pair_with_accel(searcher, None, None, source, target, spec, cancel)
    }

    /// Execute Yen's `k`-shortest simple paths (`source -> target`), with full temporal/template/predicate/delta dispatch.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if `spec` fails validation.
    pub fn yens(
        &self,
        searcher: &mut Searcher,
        source: NodeId,
        target: NodeId,
        k: usize,
        spec: &QuerySpec,
        cancel: CancelToken<'_>,
    ) -> Result<(Vec<Ranked>, YenStats), EngineError> {
        let resolved = self.resolve(spec)?;
        let named_borrowed = spec.borrowed_named_predicates();
        let pred = spec.edge_predicate_with_named(&named_borrowed);
        let view = resolved.view(self.snap, self.delta);
        let mut q = YenQuery::new(source, target, k.max(1))
            .max_hops(resolved.max_hops)
            .cost_cap(resolved.cost_cap)
            .max_candidates(spec.max_candidates.unwrap_or(100))
            .temporal(resolved.temporal)
            .cancel(cancel);
        if let Some(ref tpl) = resolved.hop_template {
            q = q.hop_template(tpl);
        }
        Ok(if pred.is_empty() { q.run(searcher, view) } else { q.run(searcher, view.with_filter(pred)) })
    }

    /// Execute hop-bounded simple-path enumeration (`shortest_only` or `[min_hops..=max_hops]`).
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if `spec` is invalid, uses unsupported temporal/template options,
    /// or has `minHops > maxHops`.
    pub fn enumerate(
        &self,
        source: NodeId,
        target: NodeId,
        shortest_only: bool,
        spec: &QuerySpec,
        cancel: CancelToken<'_>,
    ) -> Result<Enumerated, EngineError> {
        let resolved = self.resolve(spec)?;
        let named_borrowed = spec.borrowed_named_predicates();
        let qname = if shortest_only { "shortest" } else { "pattern" };
        let pred =
            Self::fold_non_temporal_constraints(qname, &resolved, spec.edge_predicate_with_named(&named_borrowed))?;
        let view = resolved.view(self.snap, self.delta);
        let min_hops = spec.min_hops.unwrap_or(1).max(1);
        if min_hops > resolved.max_hops {
            return Err(EngineError::InvalidArgument(format!(
                "minHops ({min_hops}) must be <= maxHops ({})",
                resolved.max_hops
            )));
        }
        let q = EnumerateQuery::new(source, target)
            .min_hops(min_hops)
            .max_hops(resolved.max_hops)
            .limit(spec.limit.unwrap_or(50).max(1))
            .budget(spec.budget.unwrap_or(0))
            .shortest_only(shortest_only)
            .cancel(cancel);
        Ok(if pred.is_empty() { q.run(view) } else { q.run(view.with_filter(pred)) })
    }

    /// Expand the deterministic `depth`-hop induced neighbourhood around `source`.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if `spec` fails validation or specifies unsupported options.
    pub fn expand(
        &self,
        source: NodeId,
        depth: u8,
        spec: &QuerySpec,
        cancel: CancelToken<'_>,
    ) -> Result<Neighbourhood, EngineError> {
        let resolved = self.resolve(spec)?;
        let named_borrowed = spec.borrowed_named_predicates();
        let pred =
            Self::fold_non_temporal_constraints("expand", &resolved, spec.edge_predicate_with_named(&named_borrowed))?;
        let view = resolved.view(self.snap, self.delta);
        let q = ExpandQuery::new(source).depth(depth).limit(spec.limit.unwrap_or(200).max(1)).cancel(cancel);
        Ok(if pred.is_empty() { q.run(view) } else { q.run(view.with_filter(pred)) })
    }

    /// Execute bounded single-source shortest-path reachability from `source`.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if `spec` fails validation or specifies unsupported options.
    pub fn reach(
        &self,
        searcher: &mut Searcher,
        source: NodeId,
        spec: &QuerySpec,
        cancel: CancelToken<'_>,
    ) -> Result<ReachResult, EngineError> {
        let resolved = self.resolve(spec)?;
        let named_borrowed = spec.borrowed_named_predicates();
        let pred =
            Self::fold_non_temporal_constraints("reach", &resolved, spec.edge_predicate_with_named(&named_borrowed))?;
        let view = resolved.view(self.snap, self.delta);
        let q = ReachQuery::new(source)
            .max_hops(resolved.max_hops)
            .cost_cap(resolved.cost_cap)
            .limit(spec.limit.unwrap_or(200).max(1))
            .cancel(cancel);
        Ok(if pred.is_empty() { q.run(searcher, view) } else { q.run(searcher, view.with_filter(pred)) })
    }

    /// Execute multi-source bridge / meeting-point discovery across `seeds`.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if `spec` fails validation or specifies unsupported options.
    pub fn meet(
        &self,
        searcher: &mut Searcher,
        seeds: &[NodeId],
        spec: &QuerySpec,
        cancel: CancelToken<'_>,
    ) -> Result<MeetResult, EngineError> {
        let resolved = self.resolve(spec)?;
        let named_borrowed = spec.borrowed_named_predicates();
        let pred =
            Self::fold_non_temporal_constraints("meet", &resolved, spec.edge_predicate_with_named(&named_borrowed))?;
        let view = resolved.view(self.snap, self.delta);
        let q = MeetQuery::new(seeds)
            .max_hops(resolved.max_hops)
            .cost_cap(resolved.cost_cap)
            .min_seeds(spec.min_seeds.unwrap_or(2).max(2))
            .limit(spec.limit.unwrap_or(100).max(1))
            .cancel(cancel);
        Ok(if pred.is_empty() { q.run(searcher, view) } else { q.run(searcher, view.with_filter(pred)) })
    }

    /// Detect bounded simple cycles returning to `seed`, with optional chronological [`TemporalBounds`].
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if `spec` fails validation, uses unsupported `hopTemplate`,
    /// or has `minHops > maxHops`.
    pub fn cycles(&self, seed: NodeId, spec: &QuerySpec, cancel: CancelToken<'_>) -> Result<CyclesResult, EngineError> {
        let resolved = self.resolve(spec)?;
        if resolved.hop_template.is_some() {
            return Err(EngineError::InvalidArgument(
                "hopTemplate is only supported on pair and yens queries, not cycles".to_string(),
            ));
        }
        let named_borrowed = spec.borrowed_named_predicates();
        let pred = spec.edge_predicate_with_named(&named_borrowed);
        let view = resolved.view(self.snap, self.delta);
        let default_cycle_max = resolved.profile.max_hops.min(6);
        let min_hops = spec.min_hops.unwrap_or(2).max(2);
        let max_hops = spec.max_hops.unwrap_or(default_cycle_max);
        if min_hops > max_hops {
            return Err(EngineError::InvalidArgument(format!("minHops ({min_hops}) must be <= maxHops ({max_hops})")));
        }
        let q = CyclesQuery::new(seed)
            .min_hops(min_hops)
            .max_hops(max_hops)
            .cost_cap(resolved.cost_cap)
            .limit(spec.limit.unwrap_or(50).max(1))
            .budget(spec.budget.unwrap_or(0))
            .temporal(resolved.temporal)
            .cancel(cancel);
        Ok(if pred.is_empty() { q.run(view) } else { q.run(view.with_filter(pred)) })
    }

    /// Execute Local Push Personalized `PageRank` around `seeds`.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if `spec`, `alpha`, or `eps` are invalid.
    pub fn ppr(&self, seeds: &[NodeId], spec: &QuerySpec, cancel: CancelToken<'_>) -> Result<PprResult, EngineError> {
        let resolved = self.resolve(spec)?;
        let named_borrowed = spec.borrowed_named_predicates();
        let pred =
            Self::fold_non_temporal_constraints("ppr", &resolved, spec.edge_predicate_with_named(&named_borrowed))?;
        let view = resolved.view(self.snap, self.delta);
        let alpha = spec.alpha.unwrap_or(0.15);
        if !alpha.is_finite() || alpha <= 0.0 || alpha >= 1.0 {
            return Err(EngineError::InvalidArgument(format!("alpha must be in (0.0, 1.0), got {alpha}")));
        }
        let eps = spec.eps.unwrap_or(1e-4);
        if !eps.is_finite() || eps <= 0.0 {
            return Err(EngineError::InvalidArgument(format!("eps must be finite and > 0.0, got {eps}")));
        }
        let q = PprQuery::new(seeds)
            .alpha(alpha)
            .eps(eps)
            .max_pushes(spec.max_pushes.unwrap_or(200_000).max(1))
            .limit(spec.limit.unwrap_or(50).max(1))
            .cancel(cancel);
        Ok(if pred.is_empty() { q.run(view) } else { q.run(view.with_filter(pred)) })
    }

    /// Compute weakly connected components under `spec` (respecting predicates, label filters, and delta).
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if `spec` fails validation or specifies unsupported options.
    pub fn components(&self, spec: &QuerySpec, cancel: CancelToken<'_>) -> Result<Option<Components>, EngineError> {
        let resolved = self.resolve(spec)?;
        let named_borrowed = spec.borrowed_named_predicates();
        let pred = Self::fold_non_temporal_constraints(
            "components",
            &resolved,
            spec.edge_predicate_with_named(&named_borrowed),
        )?;
        let view = resolved.view(self.snap, self.delta);
        Ok(if pred.is_empty() {
            components::compute_with_cancel(view, cancel)
        } else {
            components::compute_with_cancel(view.with_filter(pred), cancel)
        })
    }

    // --- Structured delta-aware hydration ---

    /// Collect merged `(key, value)` node attributes (cold snapshot + [`DeltaOverlay`] patches).
    #[must_use]
    pub fn hydrate_node_attrs(&self, node: NodeId) -> Vec<(String, AttrValue)> {
        let base = self.snap.node_attrs.get_all(node);
        let Some(patches) = self.delta.and_then(|d| d.node_attr_patch(node)) else {
            return base;
        };
        let mut merged: BTreeMap<String, AttrValue> = base.into_iter().collect();
        for (k, v) in patches {
            merged.insert(k.clone(), v.clone());
        }
        merged.into_iter().collect()
    }

    /// Collect merged `(key, value)` edge attributes for a directed edge `(from -> to, edge_type)`.
    ///
    /// When the base snapshot edge is tombstoned in [`DeltaOverlay`], cold snapshot attributes are
    /// suppressed so deleted/sensitive base metadata is never resurrected onto a replacement delta edge.
    #[must_use]
    pub fn hydrate_edge_attrs_directed(&self, from: NodeId, to: NodeId, edge_type: u8) -> Vec<(String, AttrValue)> {
        let tombstoned = self.delta.is_some_and(|d| d.is_tombstoned(from, to, edge_type));
        let base = if tombstoned { Vec::new() } else { self.snap.edge_attrs.get_all_directed(from, to, edge_type) };
        let Some(d) = self.delta else {
            return base;
        };
        let delta_arc =
            d.delta_arcs(from).iter().rev().find(|a| a.target == to && a.edge_type() == edge_type && a.is_forward());
        let Some(arc) = delta_arc else {
            return base;
        };
        if arc.timestamp.is_none() && arc.amount.is_none() {
            return base;
        }
        let mut merged: BTreeMap<String, AttrValue> = base.into_iter().collect();
        if let Some(ts) = arc.timestamp
            && (tombstoned || !merged.contains_key("timestamp"))
        {
            merged.insert("timestamp".to_string(), AttrValue::Int(ts));
        }
        if let Some(amt) = arc.amount
            && (tombstoned || !merged.contains_key("amount"))
        {
            merged.insert("amount".to_string(), AttrValue::Float(amt));
        }
        merged.into_iter().collect()
    }

    /// Collect merged `(key, value)` edge attributes for an oriented hop.
    #[must_use]
    pub fn hydrate_edge_attrs_oriented(
        &self,
        from: NodeId,
        to: NodeId,
        edge_type: u8,
        forward: bool,
    ) -> Vec<(String, AttrValue)> {
        if forward {
            self.hydrate_edge_attrs_directed(from, to, edge_type)
        } else {
            self.hydrate_edge_attrs_directed(to, from, edge_type)
        }
    }

    /// Hydrate one node into a structured [`HydratedNode`].
    #[must_use]
    pub fn hydrate_node(&self, node: NodeId, include_attrs: bool) -> HydratedNode {
        HydratedNode {
            id: node,
            label: self.snap.schema.label_name(self.snap.graph.label(node)).to_string(),
            key: self.snap.key_of(node).to_string(),
            name: self.snap.name_of(node).to_string(),
            degree: self.snap.graph.degree(node),
            attrs: if include_attrs { self.hydrate_node_attrs(node) } else { Vec::new() },
        }
    }

    /// Hydrate a [`Path`] into a structured [`HydratedPath`].
    #[must_use]
    pub fn hydrate_path(&self, path: &Path, include_attrs: bool) -> HydratedPath {
        let nodes = path.nodes.iter().map(|&n| self.hydrate_node(n, include_attrs)).collect();
        let edges = path
            .hops
            .iter()
            .map(|h| HydratedHop {
                from: h.from,
                to: h.to,
                edge_type: self.snap.schema.edge_type_name(h.edge_type).to_string(),
                forward: h.forward,
                attrs: if include_attrs {
                    self.hydrate_edge_attrs_oriented(h.from, h.to, h.edge_type, h.forward)
                } else {
                    Vec::new()
                },
            })
            .collect();
        HydratedPath { cost: path.cost, hops: path.len(), nodes, edges }
    }

    /// Hydrate a [`Neighbourhood`] into a structured [`HydratedNeighbourhood`].
    #[must_use]
    pub fn hydrate_neighbourhood(&self, n: &Neighbourhood, include_attrs: bool) -> HydratedNeighbourhood {
        let nodes = n
            .nodes
            .iter()
            .zip(&n.hops)
            .map(|(&id, &hop)| HydratedExpandNode { node: self.hydrate_node(id, include_attrs), hop })
            .collect();
        let edges = n
            .edges
            .iter()
            .map(|&(u, v, et, u_to_v)| {
                let (from, to) = if u_to_v { (u, v) } else { (v, u) };
                HydratedExpandEdge {
                    from,
                    to,
                    edge_type: self.snap.schema.edge_type_name(et).to_string(),
                    attrs: if include_attrs { self.hydrate_edge_attrs_directed(from, to, et) } else { Vec::new() },
                }
            })
            .collect();
        HydratedNeighbourhood { nodes, edges, truncated: n.truncated, hubs_held: n.hubs_held }
    }

    // --- Delta-aware JSON serializers (shared across FFI, Python, WASM, CLI) ---

    fn write_node_json(&self, out: &mut String, node: NodeId, include_attrs: bool) {
        let _ = write!(
            out,
            "{{\"id\":{},\"label\":{},\"key\":{},\"name\":{},\"degree\":{}",
            node,
            json_str(self.snap.schema.label_name(self.snap.graph.label(node))),
            json_str(self.snap.key_of(node)),
            json_str(self.snap.name_of(node)),
            self.snap.graph.degree(node)
        );
        if include_attrs {
            let attrs = self.hydrate_node_attrs(node);
            if !attrs.is_empty() {
                out.push_str(",\"attrs\":");
                write_attrs_json(out, &attrs);
            }
        }
        out.push('}');
    }

    fn write_path_json(&self, out: &mut String, path: &Path, include_attrs: bool) {
        let cost = if path.cost.is_finite() { path.cost } else { 0.0 };
        let _ = write!(out, "{{\"cost\":{cost:.6},\"hops\":{},\"nodes\":[", path.len());
        for (i, &n) in path.nodes.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            self.write_node_json(out, n, include_attrs);
        }
        out.push_str("],\"edges\":[");
        for (i, h) in path.hops.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let et_name = self.snap.schema.edge_type_name(h.edge_type);
            let _ = write!(
                out,
                "{{\"from\":{},\"to\":{},\"type\":{},\"forward\":{}",
                h.from,
                h.to,
                json_str(et_name),
                h.forward
            );
            if include_attrs {
                let attrs = self.hydrate_edge_attrs_oriented(h.from, h.to, h.edge_type, h.forward);
                if !attrs.is_empty() {
                    out.push_str(",\"attrs\":");
                    write_attrs_json(out, &attrs);
                }
            }
            out.push('}');
        }
        out.push_str("]}");
    }

    /// Format one node (with delta-merged attributes if `include_attrs`) as JSON.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::NotFound`] if `node_id` is out of range for the snapshot.
    pub fn node_json(&self, node_id: NodeId, include_attrs: bool) -> Result<String, EngineError> {
        if (node_id as usize) >= self.snap.graph.node_count() {
            return Err(EngineError::NotFound(format!(
                "node id {node_id} out of range (node_count={})",
                self.snap.graph.node_count()
            )));
        }
        let mut out = String::new();
        self.write_node_json(&mut out, node_id, include_attrs);
        Ok(out)
    }

    /// Search nodes and return a JSON array with delta-merged attributes.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if `label` is unknown in the snapshot schema.
    pub fn search_nodes_json(
        &self,
        query: &str,
        label: Option<&str>,
        limit: usize,
        sort_by_degree: bool,
        include_attrs: bool,
        cancel: CancelToken<'_>,
    ) -> Result<String, EngineError> {
        let nodes = self.search_nodes(query, label, limit, sort_by_degree, cancel)?;
        let mut out = String::from("[");
        for (i, &nid) in nodes.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            self.write_node_json(&mut out, nid, include_attrs);
        }
        out.push(']');
        Ok(out)
    }

    /// Run `pair` and serialize the delta-hydrated JSON result.
    ///
    /// # Errors
    ///
    /// Propagates any [`EngineError`] from [`Self::pair`].
    pub fn pair_json(
        &self,
        searcher: &mut Searcher,
        source: NodeId,
        target: NodeId,
        spec: &QuerySpec,
        cancel: CancelToken<'_>,
    ) -> Result<String, EngineError> {
        let (path, stats) = self.pair(searcher, source, target, spec, cancel)?;
        let mut out = String::from("{\"found\":");
        match path {
            Some(ref p) => {
                out.push_str("true,\"path\":");
                self.write_path_json(&mut out, p, spec.include_attrs);
            }
            None => out.push_str("false,\"path\":null"),
        }
        let _ = write!(
            out,
            ",\"stats\":{{\"settled\":{},\"relaxed\":{},\"rounds\":{},\"cancelled\":{}}}}}",
            stats.settled, stats.relaxed, stats.rounds, stats.cancelled
        );
        Ok(out)
    }

    /// Run `yens` and serialize the delta-hydrated JSON result.
    ///
    /// # Errors
    ///
    /// Propagates any [`EngineError`] from [`Self::yens`].
    pub fn yens_json(
        &self,
        searcher: &mut Searcher,
        source: NodeId,
        target: NodeId,
        k: usize,
        spec: &QuerySpec,
        cancel: CancelToken<'_>,
    ) -> Result<String, EngineError> {
        let (paths, stats) = self.yens(searcher, source, target, k, spec, cancel)?;
        let mut out = String::from("{\"paths\":[");
        for (i, r) in paths.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            self.write_path_json(&mut out, &r.path, spec.include_attrs);
        }
        let _ = write!(
            out,
            "],\"stats\":{{\"spurSearches\":{},\"candidates\":{},\"rejected\":{},\"settled\":{},\"relaxed\":{},\"budgetExhausted\":{},\"pathLost\":{},\"cancelled\":{}}}}}",
            stats.spur_searches,
            stats.candidates,
            stats.rejected,
            stats.settled,
            stats.relaxed,
            stats.budget_exhausted,
            stats.path_lost,
            stats.cancelled
        );
        Ok(out)
    }

    /// Run `enumerate` (`shortest_only = true` or `false`) and serialize the delta-hydrated JSON result.
    ///
    /// # Errors
    ///
    /// Propagates any [`EngineError`] from [`Self::enumerate`].
    pub fn enumerate_json(
        &self,
        source: NodeId,
        target: NodeId,
        shortest_only: bool,
        spec: &QuerySpec,
        cancel: CancelToken<'_>,
    ) -> Result<String, EngineError> {
        let en = self.enumerate(source, target, shortest_only, spec, cancel)?;
        let mut out = String::from("{\"paths\":[");
        for (i, p) in en.paths.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            self.write_path_json(&mut out, p, spec.include_attrs);
        }
        let _ = write!(
            out,
            "],\"truncated\":{},\"cancelled\":{},\"relaxed\":{},\"rejected\":{}}}",
            en.truncated, en.cancelled, en.relaxed, en.rejected
        );
        Ok(out)
    }

    /// Run `expand` and serialize the delta-hydrated JSON result.
    ///
    /// # Errors
    ///
    /// Propagates any [`EngineError`] from [`Self::expand`].
    pub fn expand_json(
        &self,
        source: NodeId,
        depth: u8,
        spec: &QuerySpec,
        cancel: CancelToken<'_>,
    ) -> Result<String, EngineError> {
        let n = self.expand(source, depth, spec, cancel)?;
        let mut out = String::new();
        let _ = write!(
            out,
            "{{\"nodeCount\":{},\"edgeCount\":{},\"truncated\":{},\"hubsHeld\":{},\"nodes\":[",
            n.nodes.len(),
            n.edges.len(),
            n.truncated,
            n.hubs_held
        );
        for (i, (&node, &hop)) in n.nodes.iter().zip(&n.hops).enumerate() {
            if i > 0 {
                out.push(',');
            }
            let _ = write!(
                out,
                "{{\"id\":{},\"label\":{},\"key\":{},\"name\":{},\"degree\":{},\"hop\":{}",
                node,
                json_str(self.snap.schema.label_name(self.snap.graph.label(node))),
                json_str(self.snap.key_of(node)),
                json_str(self.snap.name_of(node)),
                self.snap.graph.degree(node),
                hop
            );
            if spec.include_attrs {
                let attrs = self.hydrate_node_attrs(node);
                if !attrs.is_empty() {
                    out.push_str(",\"attrs\":");
                    write_attrs_json(&mut out, &attrs);
                }
            }
            out.push('}');
        }
        out.push_str("],\"edges\":[");
        for (i, &(u, v, et, u_to_v)) in n.edges.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let (from, to) = if u_to_v { (u, v) } else { (v, u) };
            let _ = write!(
                out,
                "{{\"from\":{},\"to\":{},\"type\":{}",
                from,
                to,
                json_str(self.snap.schema.edge_type_name(et))
            );
            if spec.include_attrs {
                let attrs = self.hydrate_edge_attrs_directed(from, to, et);
                if !attrs.is_empty() {
                    out.push_str(",\"attrs\":");
                    write_attrs_json(&mut out, &attrs);
                }
            }
            out.push('}');
        }
        out.push_str("]}");
        Ok(out)
    }

    /// Run `reach` and serialize the delta-hydrated JSON result.
    ///
    /// # Errors
    ///
    /// Propagates any [`EngineError`] from [`Self::reach`].
    pub fn reach_json(
        &self,
        searcher: &mut Searcher,
        source: NodeId,
        spec: &QuerySpec,
        cancel: CancelToken<'_>,
    ) -> Result<String, EngineError> {
        let reach = self.reach(searcher, source, spec, cancel)?;
        let mut out = String::from("{\"entries\":[");
        for (i, entry) in reach.entries.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str("{\"node\":");
            self.write_node_json(&mut out, entry.node, spec.include_attrs);
            let cost = if entry.cost.is_finite() { entry.cost } else { 0.0 };
            let _ = write!(out, ",\"cost\":{cost:.6},\"hops\":{}}}", entry.hops);
        }
        let _ = write!(
            out,
            "],\"totalReached\":{},\"truncated\":{},\"stats\":{{\"settled\":{},\"relaxed\":{},\"rounds\":{},\"cancelled\":{}}}}}",
            reach.total_reached,
            reach.truncated,
            reach.stats.settled,
            reach.stats.relaxed,
            reach.stats.rounds,
            reach.stats.cancelled
        );
        Ok(out)
    }

    /// Run `meet` and serialize the delta-hydrated JSON result.
    ///
    /// # Errors
    ///
    /// Propagates any [`EngineError`] from [`Self::meet`].
    pub fn meet_json(
        &self,
        searcher: &mut Searcher,
        seeds: &[NodeId],
        spec: &QuerySpec,
        cancel: CancelToken<'_>,
    ) -> Result<String, EngineError> {
        let meet = self.meet(searcher, seeds, spec, cancel)?;
        let mut out = String::from("{\"bridges\":[");
        for (i, bridge) in meet.bridges.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str("{\"node\":");
            self.write_node_json(&mut out, bridge.node, spec.include_attrs);
            let total_cost = if bridge.total_cost.is_finite() { bridge.total_cost } else { 0.0 };
            let max_cost = if bridge.max_cost.is_finite() { bridge.max_cost } else { 0.0 };
            let _ = write!(
                out,
                ",\"seedsReached\":{},\"totalCost\":{total_cost:.6},\"maxCost\":{max_cost:.6},\"maxHops\":{},\"legs\":[",
                bridge.seeds_reached, bridge.max_hops
            );
            for (j, &(seed, cost, hops)) in bridge.legs.iter().enumerate() {
                if j > 0 {
                    out.push(',');
                }
                let leg_cost = if cost.is_finite() { cost } else { 0.0 };
                let _ = write!(out, "{{\"seed\":{seed},\"cost\":{leg_cost:.6},\"hops\":{hops}}}");
            }
            out.push_str("]}");
        }
        let _ = write!(
            out,
            "],\"totalCandidates\":{},\"stats\":{{\"settled\":{},\"relaxed\":{},\"rounds\":{},\"cancelled\":{}}}}}",
            meet.total_candidates, meet.stats.settled, meet.stats.relaxed, meet.stats.rounds, meet.stats.cancelled
        );
        Ok(out)
    }

    /// Run `cycles` and serialize the delta-hydrated JSON result.
    ///
    /// # Errors
    ///
    /// Propagates any [`EngineError`] from [`Self::cycles`].
    pub fn cycles_json(&self, seed: NodeId, spec: &QuerySpec, cancel: CancelToken<'_>) -> Result<String, EngineError> {
        let cycles = self.cycles(seed, spec, cancel)?;
        let mut out = String::from("{\"cycles\":[");
        for (i, path) in cycles.cycles.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            self.write_path_json(&mut out, path, spec.include_attrs);
        }
        let _ = write!(
            out,
            "],\"truncated\":{},\"cancelled\":{},\"relaxed\":{}}}",
            cycles.truncated, cycles.cancelled, cycles.relaxed
        );
        Ok(out)
    }

    /// Run `ppr` and serialize the delta-hydrated JSON result.
    ///
    /// # Errors
    ///
    /// Propagates any [`EngineError`] from [`Self::ppr`].
    pub fn ppr_json(&self, seeds: &[NodeId], spec: &QuerySpec, cancel: CancelToken<'_>) -> Result<String, EngineError> {
        let ppr = self.ppr(seeds, spec, cancel)?;
        let mut out = String::from("{\"scores\":[");
        for (i, &(node, score)) in ppr.scores.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str("{\"node\":");
            self.write_node_json(&mut out, node, spec.include_attrs);
            let _ = write!(out, ",\"score\":{score:.8}}}");
        }
        let _ = write!(
            out,
            "],\"pushes\":{},\"residualSum\":{:.8},\"cancelled\":{}}}",
            ppr.pushes, ppr.residual_sum, ppr.cancelled
        );
        Ok(out)
    }

    /// Run `components` and serialize the JSON result.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidArgument`] if `spec` is invalid or [`EngineError::Cancelled`] if cancelled.
    pub fn components_json(
        &self,
        top: usize,
        spec: &QuerySpec,
        elapsed_ms: f64,
        cancel: CancelToken<'_>,
    ) -> Result<String, EngineError> {
        let Some(comp) = self.components(spec, cancel)? else {
            return Err(EngineError::Cancelled("components computation cancelled".to_string()));
        };
        let top_n = if top == 0 { 10 } else { top };
        Ok(report::components_to_json(self.snap, &comp, top_n, elapsed_ms))
    }
}

fn write_attrs_json(out: &mut String, attrs: &[(String, AttrValue)]) {
    out.push('{');
    for (i, (k, v)) in attrs.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&json_str(k));
        out.push(':');
        match v {
            AttrValue::String(s) => out.push_str(&json_str(s)),
            AttrValue::Int(n) => {
                let _ = write!(out, "{n}");
            }
            AttrValue::Float(f) => {
                if f.is_finite() {
                    let _ = write!(out, "{f}");
                } else {
                    out.push_str("null");
                }
            }
            AttrValue::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        }
    }
    out.push('}');
}

// --- Zero-dependency hardened JSON parser for QuerySpec & DeltaMutation ---

struct JsonParser<'a> {
    text: &'a str,
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    const fn new(s: &'a str) -> Self {
        Self { text: s, bytes: s.as_bytes(), pos: 0 }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while let Some(b) = self.peek() {
            if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn expect_byte(&mut self, expected: u8) -> Result<(), String> {
        self.skip_ws();
        if self.peek() == Some(expected) {
            self.pos += 1;
            Ok(())
        } else {
            Err(format!("expected '{}' at offset {}", expected as char, self.pos))
        }
    }

    fn eat_null(&mut self) -> bool {
        self.skip_ws();
        if self.bytes[self.pos..].starts_with(b"null") {
            self.pos += 4;
            true
        } else {
            false
        }
    }

    fn parse_bool(&mut self) -> Result<bool, String> {
        self.skip_ws();
        if self.bytes[self.pos..].starts_with(b"true") {
            self.pos += 4;
            Ok(true)
        } else if self.bytes[self.pos..].starts_with(b"false") {
            self.pos += 5;
            Ok(false)
        } else {
            Err(format!("expected boolean at offset {}", self.pos))
        }
    }

    fn parse_string(&mut self) -> Result<String, String> {
        self.expect_byte(b'"')?;
        let mut out = String::new();
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            self.pos += 1;
            match b {
                b'"' => return Ok(out),
                b'\\' => {
                    if self.pos >= self.bytes.len() {
                        return Err("unterminated escape sequence".to_string());
                    }
                    let esc = self.bytes[self.pos];
                    self.pos += 1;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000C}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let code = self.parse_hex4()?;
                            if (0xD800..=0xDBFF).contains(&code) {
                                if self.bytes.get(self.pos..self.pos + 2) != Some(b"\\u") {
                                    return Err("unpaired high UTF-16 surrogate in JSON string".to_string());
                                }
                                self.pos += 2;
                                let low = self.parse_hex4()?;
                                if !(0xDC00..=0xDFFF).contains(&low) {
                                    return Err("invalid low UTF-16 surrogate in JSON string".to_string());
                                }
                                let cp = 0x10000 + ((u32::from(code) - 0xD800) << 10) + (u32::from(low) - 0xDC00);
                                let ch = char::from_u32(cp)
                                    .ok_or_else(|| "invalid Unicode scalar in JSON string".to_string())?;
                                out.push(ch);
                            } else if (0xDC00..=0xDFFF).contains(&code) {
                                return Err("unpaired low UTF-16 surrogate in JSON string".to_string());
                            } else {
                                let ch = char::from_u32(u32::from(code))
                                    .ok_or_else(|| "invalid Unicode scalar in JSON string".to_string())?;
                                out.push(ch);
                            }
                        }
                        _ => return Err(format!("unsupported JSON escape '\\{}'", esc as char)),
                    }
                }
                0x00..=0x1F => {
                    return Err(format!("unescaped control character 0x{b:02X} in JSON string"));
                }
                _ => {
                    let rest = &self.text[self.pos - 1..];
                    let ch = rest.chars().next().ok_or_else(|| "unexpected EOF in string".to_string())?;
                    out.push(ch);
                    self.pos += ch.len_utf8() - 1;
                }
            }
        }
        Err("unterminated JSON string".to_string())
    }

    fn parse_hex4(&mut self) -> Result<u16, String> {
        let Some(slice) = self.bytes.get(self.pos..self.pos + 4) else {
            return Err("truncated \\uXXXX escape in JSON string".to_string());
        };
        let s = std::str::from_utf8(slice).map_err(|_| "invalid \\uXXXX escape".to_string())?;
        let v = u16::from_str_radix(s, 16).map_err(|_| format!("invalid hex escape '\\u{s}'"))?;
        self.pos += 4;
        Ok(v)
    }

    fn parse_number_token(&mut self) -> Result<&'a str, String> {
        self.skip_ws();
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => {
                self.pos += 1;
                if self.peek().is_some_and(|b| b.is_ascii_digit()) {
                    return Err(format!("leading zeros are not allowed in JSON number at offset {start}"));
                }
            }
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                    self.pos += 1;
                }
            }
            _ => return Err(format!("expected number at offset {start}")),
        }
        if self.peek() == Some(b'.') {
            self.pos += 1;
            let frac_start = self.pos;
            while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                self.pos += 1;
            }
            if self.pos == frac_start {
                return Err(format!("expected fractional digits in JSON number at offset {start}"));
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            let exp_start = self.pos;
            while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                self.pos += 1;
            }
            if self.pos == exp_start {
                return Err(format!("expected exponent digits in JSON number at offset {start}"));
            }
        }
        Ok(&self.text[start..self.pos])
    }

    fn parse_u8(&mut self) -> Result<u8, String> {
        let tok = self.parse_number_token()?;
        tok.parse::<u8>().map_err(|_| format!("invalid u8 '{tok}'"))
    }

    fn parse_u32(&mut self) -> Result<u32, String> {
        let tok = self.parse_number_token()?;
        tok.parse::<u32>().map_err(|_| format!("invalid u32 '{tok}'"))
    }

    fn parse_u64(&mut self) -> Result<u64, String> {
        let tok = self.parse_number_token()?;
        tok.parse::<u64>().map_err(|_| format!("invalid u64 '{tok}'"))
    }

    fn parse_i64(&mut self) -> Result<i64, String> {
        let tok = self.parse_number_token()?;
        tok.parse::<i64>().map_err(|_| format!("invalid i64 '{tok}'"))
    }

    fn parse_usize(&mut self) -> Result<usize, String> {
        let tok = self.parse_number_token()?;
        tok.parse::<usize>().map_err(|_| format!("invalid usize '{tok}'"))
    }

    fn parse_f64(&mut self) -> Result<f64, String> {
        let tok = self.parse_number_token()?;
        let v = tok.parse::<f64>().map_err(|_| format!("invalid f64 '{tok}'"))?;
        if !v.is_finite() {
            return Err(format!("non-finite float '{tok}'"));
        }
        Ok(v)
    }

    fn parse_string_or_u32(&mut self) -> Result<String, String> {
        self.skip_ws();
        if self.peek() == Some(b'"') { self.parse_string() } else { Ok(self.parse_u32()?.to_string()) }
    }

    fn parse_node_ref_or_u32(&mut self) -> Result<String, String> {
        self.skip_ws();
        if self.peek() == Some(b'"') { self.parse_string() } else { Ok(format!("#{}", self.parse_u32()?)) }
    }

    fn parse_string_array(&mut self) -> Result<Vec<String>, String> {
        self.expect_byte(b'[')?;
        let mut out = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(out);
        }
        loop {
            out.push(self.parse_string()?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err("expected ',' or ']' in string array".to_string()),
            }
        }
        Ok(out)
    }

    fn parse_u32_array(&mut self) -> Result<Vec<u32>, String> {
        self.expect_byte(b'[')?;
        let mut out = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(out);
        }
        loop {
            out.push(self.parse_u32()?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err("expected ',' or ']' in u32 array".to_string()),
            }
        }
        Ok(out)
    }

    fn parse_attr_value(&mut self) -> Result<AttrValue, String> {
        self.skip_ws();
        match self.peek() {
            Some(b'"') => Ok(AttrValue::String(self.parse_string()?)),
            Some(b't' | b'f') => Ok(AttrValue::Bool(self.parse_bool()?)),
            Some(_) => {
                let tok = self.parse_number_token()?;
                if !tok.contains(['.', 'e', 'E'])
                    && let Ok(i) = tok.parse::<i64>()
                {
                    return Ok(AttrValue::Int(i));
                }
                let f = tok.parse::<f64>().map_err(|_| format!("invalid attribute number '{tok}'"))?;
                if !f.is_finite() {
                    return Err(format!("non-finite attribute float '{tok}'"));
                }
                Ok(AttrValue::Float(f))
            }
            None => Err("unexpected EOF while parsing attribute value".to_string()),
        }
    }
}

fn narrow_finite_f32(raw: f64, err_msg: impl FnOnce() -> String) -> Result<f32, String> {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "JSON numbers parse as f64 and intentionally narrow to f32 with finiteness check"
    )]
    let v = raw as f32;
    if !v.is_finite() {
        return Err(err_msg());
    }
    Ok(v)
}

fn parse_temporal_object(p: &mut JsonParser<'_>) -> Result<TemporalBounds, String> {
    p.expect_byte(b'{')?;
    let mut tb = TemporalBounds::none();
    p.skip_ws();
    if p.peek() == Some(b'}') {
        p.pos += 1;
        return Ok(tb);
    }
    loop {
        let key = p.parse_string()?;
        p.expect_byte(b':')?;
        p.skip_ws();
        if !p.eat_null() {
            match key.as_str() {
                "monotonic" => tb.monotonic = p.parse_bool()?,
                "minTs" | "min_ts" => tb.min_ts = Some(p.parse_i64()?),
                "maxTs" | "max_ts" => tb.max_ts = Some(p.parse_i64()?),
                "minGap" | "min_gap" => tb.min_gap = Some(p.parse_i64()?),
                "maxGap" | "max_gap" => tb.max_gap = Some(p.parse_i64()?),
                other => return Err(format!("unknown temporal option '{other}'")),
            }
        }
        p.skip_ws();
        match p.peek() {
            Some(b',') => p.pos += 1,
            Some(b'}') => {
                p.pos += 1;
                break;
            }
            _ => return Err("expected ',' or '}' in temporal object".to_string()),
        }
    }
    Ok(tb)
}

fn parse_predicate_object(p: &mut JsonParser<'_>, spec: &mut QuerySpec) -> Result<(), String> {
    p.expect_byte(b'{')?;
    p.skip_ws();
    if p.peek() == Some(b'}') {
        p.pos += 1;
        return Ok(());
    }
    loop {
        let key = p.parse_string()?;
        p.expect_byte(b':')?;
        p.skip_ws();
        if !p.eat_null() {
            match key.as_str() {
                "minTs" | "min_ts" => spec.min_ts = Some(p.parse_i64()?),
                "maxTs" | "max_ts" => spec.max_ts = Some(p.parse_i64()?),
                "minAmount" | "min_amount" => spec.min_amount = Some(p.parse_f64()?),
                "maxAmount" | "max_amount" => spec.max_amount = Some(p.parse_f64()?),
                "allowedNodeCodes" | "allowed_node_codes" => spec.allowed_node_codes = Some(p.parse_u32_array()?),
                "minNodeScore" | "min_node_score" => {
                    spec.min_node_score =
                        Some(narrow_finite_f32(p.parse_f64()?, || "minNodeScore must be finite".to_string())?);
                }
                "maxNodeScore" | "max_node_score" => {
                    spec.max_node_score =
                        Some(narrow_finite_f32(p.parse_f64()?, || "maxNodeScore must be finite".to_string())?);
                }
                "named" | "namedPredicates" | "named_predicates" => {
                    spec.named_predicates.extend(parse_named_predicates_array(p)?);
                }
                other => return Err(format!("unknown predicate option '{other}'")),
            }
        }
        p.skip_ws();
        match p.peek() {
            Some(b',') => p.pos += 1,
            Some(b'}') => {
                p.pos += 1;
                break;
            }
            _ => return Err("expected ',' or '}' in predicate object".to_string()),
        }
    }
    Ok(())
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn parse_named_predicates_array(p: &mut JsonParser<'_>) -> Result<Vec<NamedHotPredicateSpec>, String> {
    p.expect_byte(b'[')?;
    let mut out = Vec::new();
    p.skip_ws();
    if p.peek() == Some(b']') {
        p.pos += 1;
        return Ok(out);
    }
    loop {
        p.expect_byte(b'{')?;
        let mut name: Option<String> = None;
        let mut scope: Option<HotColScope> = None;
        let mut col_type: Option<String> = None;
        let mut min_raw: Option<String> = None;
        let mut max_raw: Option<String> = None;
        let mut in_u32: Option<Vec<u32>> = None;

        p.skip_ws();
        if p.peek() == Some(b'}') {
            p.pos += 1;
        } else {
            loop {
                let key = p.parse_string()?;
                p.expect_byte(b':')?;
                p.skip_ws();
                if !p.eat_null() {
                    match key.as_str() {
                        "name" => name = Some(p.parse_string()?),
                        "scope" => {
                            let s = p.parse_string()?;
                            scope = Some(match s.trim().to_ascii_lowercase().as_str() {
                                "node" => HotColScope::Node,
                                "arc" | "edge" => HotColScope::Arc,
                                other => return Err(format!("invalid named predicate scope '{other}'")),
                            });
                        }
                        "type" | "colType" | "col_type" => col_type = Some(p.parse_string()?),
                        "min" => min_raw = Some(p.parse_number_token()?.to_string()),
                        "max" => max_raw = Some(p.parse_number_token()?.to_string()),
                        "in" | "values" | "allowed" => in_u32 = Some(p.parse_u32_array()?),
                        other => return Err(format!("unknown named predicate field '{other}'")),
                    }
                }
                p.skip_ws();
                match p.peek() {
                    Some(b',') => p.pos += 1,
                    Some(b'}') => {
                        p.pos += 1;
                        break;
                    }
                    _ => return Err("expected ',' or '}' in named predicate".to_string()),
                }
            }
        }

        let col_name = name.ok_or_else(|| "named predicate missing 'name'".to_string())?;
        let col_scope = scope.ok_or_else(|| format!("named predicate '{col_name}' missing 'scope'"))?;
        let ty = col_type.unwrap_or_else(|| if in_u32.is_some() { "u32".to_string() } else { "f64".to_string() });
        let bound = match ty.trim().to_ascii_lowercase().as_str() {
            "i64" => {
                if in_u32.is_some() {
                    return Err(format!("named predicate '{col_name}': 'in' is only supported for type 'u32'"));
                }
                let min = min_raw
                    .as_deref()
                    .map(|t| t.parse::<i64>().map_err(|_| format!("invalid i64 min '{t}'")))
                    .transpose()?;
                let max = max_raw
                    .as_deref()
                    .map(|t| t.parse::<i64>().map_err(|_| format!("invalid i64 max '{t}'")))
                    .transpose()?;
                NamedHotBoundSpec::I64 { min, max }
            }
            "u32" => {
                if let Some(vals) = in_u32 {
                    if min_raw.is_some() || max_raw.is_some() {
                        return Err(format!(
                            "named predicate '{col_name}': 'in' cannot be combined with 'min' or 'max'"
                        ));
                    }
                    NamedHotBoundSpec::U32In(vals)
                } else {
                    let min = min_raw
                        .as_deref()
                        .map(|t| t.parse::<u32>().map_err(|_| format!("invalid u32 min '{t}'")))
                        .transpose()?;
                    let max = max_raw
                        .as_deref()
                        .map(|t| t.parse::<u32>().map_err(|_| format!("invalid u32 max '{t}'")))
                        .transpose()?;
                    NamedHotBoundSpec::U32Range { min, max }
                }
            }
            "f32" => {
                if in_u32.is_some() {
                    return Err(format!("named predicate '{col_name}': 'in' is only supported for type 'u32'"));
                }
                let min = min_raw
                    .as_deref()
                    .map(|t| {
                        let raw = t.parse::<f64>().map_err(|_| format!("invalid f32 min '{t}'"))?;
                        narrow_finite_f32(raw, || format!("non-finite f32 min '{t}'"))
                    })
                    .transpose()?;
                let max = max_raw
                    .as_deref()
                    .map(|t| {
                        let raw = t.parse::<f64>().map_err(|_| format!("invalid f32 max '{t}'"))?;
                        narrow_finite_f32(raw, || format!("non-finite f32 max '{t}'"))
                    })
                    .transpose()?;
                NamedHotBoundSpec::F32 { min, max }
            }
            "f64" => {
                if in_u32.is_some() {
                    return Err(format!("named predicate '{col_name}': 'in' is only supported for type 'u32'"));
                }
                let min = min_raw
                    .as_deref()
                    .map(|t| {
                        let v = t.parse::<f64>().map_err(|_| format!("invalid f64 min '{t}'"))?;
                        if !v.is_finite() {
                            return Err(format!("non-finite f64 min '{t}'"));
                        }
                        Ok(v)
                    })
                    .transpose()?;
                let max = max_raw
                    .as_deref()
                    .map(|t| {
                        let v = t.parse::<f64>().map_err(|_| format!("invalid f64 max '{t}'"))?;
                        if !v.is_finite() {
                            return Err(format!("non-finite f64 max '{t}'"));
                        }
                        Ok(v)
                    })
                    .transpose()?;
                NamedHotBoundSpec::F64 { min, max }
            }
            other => return Err(format!("invalid named predicate type '{other}' (expected i64, u32, f32, or f64)")),
        };
        out.push(NamedHotPredicateSpec { name: col_name, scope: col_scope, bound });

        p.skip_ws();
        match p.peek() {
            Some(b',') => p.pos += 1,
            Some(b']') => {
                p.pos += 1;
                break;
            }
            _ => return Err("expected ',' or ']' in named predicates array".to_string()),
        }
    }
    Ok(out)
}

fn parse_hop_stages_array(p: &mut JsonParser<'_>) -> Result<Vec<HopStageSpec>, String> {
    p.expect_byte(b'[')?;
    let mut stages = Vec::new();
    p.skip_ws();
    if p.peek() == Some(b']') {
        p.pos += 1;
        return Ok(stages);
    }
    loop {
        p.expect_byte(b'{')?;
        let mut st = HopStageSpec::default();
        p.skip_ws();
        if p.peek() == Some(b'}') {
            p.pos += 1;
        } else {
            loop {
                let key = p.parse_string()?;
                p.expect_byte(b':')?;
                p.skip_ws();
                if !p.eat_null() {
                    match key.as_str() {
                        "edgeTypes" | "edge_types" => st.edge_types = Some(p.parse_string_array()?),
                        "targetLabels" | "target_labels" => st.target_labels = Some(p.parse_string_array()?),
                        other => return Err(format!("unknown hopTemplate stage option '{other}'")),
                    }
                }
                p.skip_ws();
                match p.peek() {
                    Some(b',') => p.pos += 1,
                    Some(b'}') => {
                        p.pos += 1;
                        break;
                    }
                    _ => return Err("expected ',' or '}' in hopTemplate stage".to_string()),
                }
            }
        }
        stages.push(st);
        p.skip_ws();
        match p.peek() {
            Some(b',') => p.pos += 1,
            Some(b']') => {
                p.pos += 1;
                break;
            }
            _ => return Err("expected ',' or ']' in hopTemplate array".to_string()),
        }
    }
    Ok(stages)
}

fn parse_add_edges_array(p: &mut JsonParser<'_>) -> Result<Vec<DeltaAddEdgeSpec>, String> {
    p.expect_byte(b'[')?;
    let mut out = Vec::new();
    p.skip_ws();
    if p.peek() == Some(b']') {
        p.pos += 1;
        return Ok(out);
    }
    loop {
        p.expect_byte(b'{')?;
        let mut from = None;
        let mut to = None;
        let mut edge_type = None;
        let mut weight = None;
        let mut timestamp = None;
        let mut amount = None;
        p.skip_ws();
        if p.peek() == Some(b'}') {
            p.pos += 1;
        } else {
            loop {
                let key = p.parse_string()?;
                p.expect_byte(b':')?;
                p.skip_ws();
                if !p.eat_null() {
                    match key.as_str() {
                        "from" | "src" | "source" => from = Some(p.parse_node_ref_or_u32()?),
                        "to" | "dst" | "target" => to = Some(p.parse_node_ref_or_u32()?),
                        "edgeType" | "edge_type" | "type" => edge_type = Some(p.parse_string_or_u32()?),
                        "weight" => {
                            weight = Some(narrow_finite_f32(p.parse_f64()?, || "weight must be finite".to_string())?);
                        }
                        "timestamp" | "ts" => timestamp = Some(p.parse_i64()?),
                        "amount" => amount = Some(p.parse_f64()?),
                        other => return Err(format!("unknown addEdges field '{other}'")),
                    }
                }
                p.skip_ws();
                match p.peek() {
                    Some(b',') => p.pos += 1,
                    Some(b'}') => {
                        p.pos += 1;
                        break;
                    }
                    _ => return Err("expected ',' or '}' in addEdges item".to_string()),
                }
            }
        }
        out.push(DeltaAddEdgeSpec {
            from: from.ok_or_else(|| "addEdges item missing 'from'".to_string())?,
            to: to.ok_or_else(|| "addEdges item missing 'to'".to_string())?,
            edge_type: edge_type.ok_or_else(|| "addEdges item missing 'edgeType'".to_string())?,
            weight,
            timestamp,
            amount,
        });
        p.skip_ws();
        match p.peek() {
            Some(b',') => p.pos += 1,
            Some(b']') => {
                p.pos += 1;
                break;
            }
            _ => return Err("expected ',' or ']' in addEdges array".to_string()),
        }
    }
    Ok(out)
}

fn parse_delete_edges_array(p: &mut JsonParser<'_>) -> Result<Vec<DeltaDeleteEdgeSpec>, String> {
    p.expect_byte(b'[')?;
    let mut out = Vec::new();
    p.skip_ws();
    if p.peek() == Some(b']') {
        p.pos += 1;
        return Ok(out);
    }
    loop {
        p.expect_byte(b'{')?;
        let mut from = None;
        let mut to = None;
        let mut edge_type = None;
        p.skip_ws();
        if p.peek() == Some(b'}') {
            p.pos += 1;
        } else {
            loop {
                let key = p.parse_string()?;
                p.expect_byte(b':')?;
                p.skip_ws();
                if !p.eat_null() {
                    match key.as_str() {
                        "from" | "src" | "source" => from = Some(p.parse_node_ref_or_u32()?),
                        "to" | "dst" | "target" => to = Some(p.parse_node_ref_or_u32()?),
                        "edgeType" | "edge_type" | "type" => edge_type = Some(p.parse_string_or_u32()?),
                        other => return Err(format!("unknown deleteEdges field '{other}'")),
                    }
                }
                p.skip_ws();
                match p.peek() {
                    Some(b',') => p.pos += 1,
                    Some(b'}') => {
                        p.pos += 1;
                        break;
                    }
                    _ => return Err("expected ',' or '}' in deleteEdges item".to_string()),
                }
            }
        }
        out.push(DeltaDeleteEdgeSpec {
            from: from.ok_or_else(|| "deleteEdges item missing 'from'".to_string())?,
            to: to.ok_or_else(|| "deleteEdges item missing 'to'".to_string())?,
            edge_type: edge_type.ok_or_else(|| "deleteEdges item missing 'edgeType'".to_string())?,
        });
        p.skip_ws();
        match p.peek() {
            Some(b',') => p.pos += 1,
            Some(b']') => {
                p.pos += 1;
                break;
            }
            _ => return Err("expected ',' or ']' in deleteEdges array".to_string()),
        }
    }
    Ok(out)
}

fn parse_patch_nodes_array(p: &mut JsonParser<'_>) -> Result<Vec<DeltaPatchNodeSpec>, String> {
    p.expect_byte(b'[')?;
    let mut out = Vec::new();
    p.skip_ws();
    if p.peek() == Some(b']') {
        p.pos += 1;
        return Ok(out);
    }
    loop {
        p.expect_byte(b'{')?;
        let mut node = None;
        let mut attrs = Vec::new();
        p.skip_ws();
        if p.peek() == Some(b'}') {
            p.pos += 1;
        } else {
            loop {
                let key = p.parse_string()?;
                p.expect_byte(b':')?;
                p.skip_ws();
                if !p.eat_null() {
                    match key.as_str() {
                        "node" | "id" => node = Some(p.parse_node_ref_or_u32()?),
                        "attrs" | "properties" => {
                            p.expect_byte(b'{')?;
                            p.skip_ws();
                            if p.peek() == Some(b'}') {
                                p.pos += 1;
                            } else {
                                loop {
                                    let ak = p.parse_string()?;
                                    p.expect_byte(b':')?;
                                    let av = p.parse_attr_value()?;
                                    attrs.push((ak, av));
                                    p.skip_ws();
                                    match p.peek() {
                                        Some(b',') => p.pos += 1,
                                        Some(b'}') => {
                                            p.pos += 1;
                                            break;
                                        }
                                        _ => return Err("expected ',' or '}' in patchNodes attrs".to_string()),
                                    }
                                }
                            }
                        }
                        other => return Err(format!("unknown patchNodes field '{other}'")),
                    }
                }
                p.skip_ws();
                match p.peek() {
                    Some(b',') => p.pos += 1,
                    Some(b'}') => {
                        p.pos += 1;
                        break;
                    }
                    _ => return Err("expected ',' or '}' in patchNodes item".to_string()),
                }
            }
        }
        out.push(DeltaPatchNodeSpec { node: node.ok_or_else(|| "patchNodes item missing 'node'".to_string())?, attrs });
        p.skip_ws();
        match p.peek() {
            Some(b',') => p.pos += 1,
            Some(b']') => {
                p.pos += 1;
                break;
            }
            _ => return Err("expected ',' or ']' in patchNodes array".to_string()),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attrs::{EdgeAttrsBuilder, NodeAttrsBuilder};
    use crate::graph::build_csr_with_hot_cols;
    use crate::snapshot::Provenance;

    fn sample_hot_snapshot() -> Snapshot {
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let person = s.add_label("Person", false).unwrap();
        let account = s.add_label("Account", false).unwrap();
        let owns = s.add_edge_type("OWNS", 1.0, true).unwrap();
        let wire = s.add_edge_type("WIRE", 1.0, true).unwrap();

        // 0(Person) -OWNS(ts=100, amt=50)-> 1(Account) -WIRE(ts=200, amt=5000)-> 3(Account)
        // 0(Person) -WIRE(ts=300, amt=100)-> 2(Account) -WIRE(ts=150, amt=100)-> 3(Account)  (non-monotonic!)
        let edges =
            vec![(0, 1, owns, Some(1.0)), (1, 3, wire, Some(1.0)), (0, 2, wire, Some(0.5)), (2, 3, wire, Some(0.5))];
        let ts = vec![100i64, 200, 300, 150];
        let amt = vec![50.0, 5000.0, 100.0, 100.0];
        let codes = vec![1u32, 10, 20, 10];
        let scores = vec![0.1f32, 0.8, 0.2, 0.9];
        let g = build_csr_with_hot_cols(
            &s,
            4,
            vec![person, account, account, account],
            &edges,
            None,
            Some(&ts),
            Some(&amt),
            Some(codes),
            Some(scores),
        );
        let mut nb = NodeAttrsBuilder::new();
        nb.push(0, "country", &AttrValue::String("DE".into()));
        let mut eb = EdgeAttrsBuilder::new();
        eb.push(0, 1, owns, "secret", &AttrValue::String("old-base".into()));
        let prov =
            Provenance { node_count: 4, edge_count: 4, created_at: 1_700_000_000, dataset: "engine-test".into() };
        Snapshot::from_parts(
            s,
            prov,
            g,
            nb.finish(),
            eb.finish(),
            &["p0".into(), "a1".into(), "a2".into(), "a3".into()],
            &["Alice".into(), "Acct 1".into(), "Acct 2".into(), "Acct 3".into()],
        )
    }

    #[test]
    fn query_spec_json_parses_predicates_temporal_templates_and_unicode() {
        let raw = r#"{
            "profile": "default",
            "direction": "outgoing",
            "maxHops": 5,
            "costCap": 15.0,
            "includeAttrs": true,
            "edgeTypes": ["OWNS", "WIRE"],
            "allowedLabels": ["Account"],
            "minTs": 50,
            "maxTs": 500,
            "minAmount": 10.0,
            "allowedNodeCodes": [10, 20],
            "minNodeScore": 0.5,
            "temporal": {"monotonic": true, "minGap": 10, "maxGap": 200},
            "hopTemplate": [{"edgeTypes": ["OWNS"], "targetLabels": ["Account"]}, {"edgeTypes": ["WIRE"]}]
        }"#;
        let spec = QuerySpec::from_json(Some(raw)).expect("parse spec");
        assert_eq!(spec.direction, Some(Direction::Outgoing));
        assert_eq!(spec.allowed_node_codes.as_deref(), Some(&[10u32, 20][..]));
        assert_eq!(spec.min_node_score, Some(0.5));
        assert!(spec.temporal.unwrap().monotonic);
        assert_eq!(spec.temporal.unwrap().max_gap, Some(200));
        assert_eq!(spec.hop_template_stages.as_ref().unwrap().len(), 2);

        // Surrogate pair & Go HTML-escaped JSON strings.
        let esc = QuerySpec::from_json(Some(r#"{"profile":"aml\u0026risk\u003e1"}"#)).expect("esc");
        assert_eq!(esc.profile.as_deref(), Some("aml&risk>1"));
        let surr = QuerySpec::from_json(Some(r#"{"profile":"p\uD83D\uDE00"}"#)).expect("surrogate");
        assert_eq!(surr.profile.as_deref(), Some("p\u{1F600}"));
        let utf8 = QuerySpec::from_json(Some(r#"{"profile":"profil-日本語-🔥"}"#)).expect("utf8");
        assert_eq!(utf8.profile.as_deref(), Some("profil-日本語-🔥"));
    }

    #[test]
    fn query_engine_dispatches_predicates_temporal_templates_and_delta_hydration() {
        let snap = sample_hot_snapshot();
        let mut sc = Searcher::new(snap.graph.node_count());
        let engine = QueryEngine::new(&snap);

        // Unfiltered picks cheap non-monotonic route 0 -> 2 -> 3 (cost 1.0).
        let spec0 = QuerySpec::from_json(Some(r#"{"direction":"outgoing","maxHops":4}"#)).unwrap();
        let (p0, _) = engine.pair(&mut sc, 0, 3, &spec0, CancelToken::none()).unwrap();
        assert_eq!(p0.unwrap().nodes, vec![0, 2, 3]);

        // Monotonic temporal picks 0 -> 1 -> 3 (ts 100 -> 200).
        let spec_t = QuerySpec::from_json(Some(
            r#"{"direction":"outgoing","maxHops":4,"temporal":{"monotonic":true,"minGap":50,"maxGap":150}}"#,
        ))
        .unwrap();
        let (pt, _) = engine.pair(&mut sc, 0, 3, &spec_t, CancelToken::none()).unwrap();
        assert_eq!(pt.unwrap().nodes, vec![0, 1, 3]);

        // HopTemplate string spec "OWNS:Account,WIRE:*" picks 0 -> 1 -> 3.
        let spec_tpl =
            QuerySpec::from_json(Some(r#"{"direction":"outgoing","hopTemplate":"OWNS:Account,WIRE:*"}"#)).unwrap();
        let (ptpl, _) = engine.pair(&mut sc, 0, 3, &spec_tpl, CancelToken::none()).unwrap();
        assert_eq!(ptpl.unwrap().nodes, vec![0, 1, 3]);

        // DeltaMutation adds a shortcut 0 -WIRE(ts=120, amt=9999)-> 3 and patches node 0 attr!
        let mut_json = r#"{
            "addEdges": [{"from":"p0","to":"a3","edgeType":"WIRE","weight":0.25,"timestamp":120,"amount":9999.0}],
            "deleteEdges": [{"from":"p0","to":"a2","edgeType":"WIRE"}],
            "patchNodes": [{"node":"p0","attrs":{"tier":"vip","risk":0.95}}]
        }"#;
        let mutation = DeltaMutation::from_json(mut_json).expect("parse delta");
        let delta = mutation.apply_to(&snap, &DeltaOverlay::new()).expect("apply delta");
        let d_engine = QueryEngine::new(&snap).with_delta(&delta);

        let pair_json = d_engine
            .pair_json(
                &mut sc,
                0,
                3,
                &QuerySpec::from_json(Some(r#"{"direction":"outgoing","includeAttrs":true}"#)).unwrap(),
                CancelToken::none(),
            )
            .expect("delta pair json");
        assert!(pair_json.contains("\"hops\":1"), "{pair_json}");
        assert!(pair_json.contains("\"tier\":\"vip\""), "{pair_json}");
        assert!(pair_json.contains("\"amount\":9999"), "{pair_json}");

        // Tombstoning a base edge and re-adding it must NOT resurrect cold base attrs ("secret").
        let mut tomb_delta = DeltaOverlay::new();
        let owns_id = snap.schema.edge_type_by_name("OWNS").unwrap();
        tomb_delta.delete_edge(0, 1, owns_id).unwrap();
        tomb_delta.add_edge(DeltaEdge::new(0, 1, owns_id).with_timestamp(999)).unwrap();
        let t_engine = QueryEngine::new(&snap).with_delta(&tomb_delta);
        let attrs = t_engine.hydrate_edge_attrs_directed(0, 1, owns_id);
        assert!(attrs.iter().all(|(k, _)| k != "secret"), "resurrected base attr: {attrs:?}");
        assert!(attrs.iter().any(|(k, v)| k == "timestamp" && *v == AttrValue::Int(999)), "{attrs:?}");
    }

    #[test]
    fn non_temporal_queries_reject_chronological_or_template_and_fold_ts_window() {
        let snap = sample_hot_snapshot();
        let mut sc = Searcher::new(snap.graph.node_count());
        let engine = QueryEngine::new(&snap);

        // Monotonic / gap / hopTemplate must fail clearly on reach / expand / enumerate / ppr / components.
        // Cycles supports chronological temporal bounds, while still rejecting hopTemplate.
        let mono_spec = QuerySpec::from_json(Some(r#"{"temporal":{"monotonic":true}}"#)).unwrap();
        assert!(matches!(
            engine.reach(&mut sc, 0, &mono_spec, CancelToken::none()),
            Err(EngineError::InvalidArgument(_))
        ));
        assert!(matches!(engine.expand(0, 2, &mono_spec, CancelToken::none()), Err(EngineError::InvalidArgument(_))));
        assert!(matches!(
            engine.enumerate(0, 3, true, &mono_spec, CancelToken::none()),
            Err(EngineError::InvalidArgument(_))
        ));
        assert!(engine.cycles(0, &mono_spec, CancelToken::none()).is_ok());
        assert!(matches!(engine.ppr(&[0], &mono_spec, CancelToken::none()), Err(EngineError::InvalidArgument(_))));
        assert!(matches!(engine.components(&mono_spec, CancelToken::none()), Err(EngineError::InvalidArgument(_))));

        let tpl_spec = QuerySpec::from_json(Some(r#"{"hopTemplate":"OWNS:*,WIRE:*"}"#)).unwrap();
        assert!(matches!(
            engine.reach(&mut sc, 0, &tpl_spec, CancelToken::none()),
            Err(EngineError::InvalidArgument(_))
        ));
        assert!(matches!(
            engine.enumerate(0, 3, false, &tpl_spec, CancelToken::none()),
            Err(EngineError::InvalidArgument(_))
        ));
        assert!(matches!(engine.cycles(0, &tpl_spec, CancelToken::none()), Err(EngineError::InvalidArgument(_))));

        // Pure timestamp window without monotonic/gaps is folded into EdgePredicate and filters edges cleanly!
        let ts_window =
            QuerySpec::from_json(Some(r#"{"direction":"outgoing","temporal":{"minTs":180,"maxTs":250}}"#)).unwrap();
        let reached = engine.reach(&mut sc, 0, &ts_window, CancelToken::none()).expect("ts window reach");
        // From node 0, outgoing edges have ts=100 and ts=300 — neither is in [180, 250].
        assert_eq!(reached.total_reached, 0);
    }

    #[test]
    fn delta_json_integer_node_ids_resolve_by_internal_id_not_numeric_key() {
        let mut s = Schema::new(0.0);
        let n_lbl = s.add_label("N", false).unwrap();
        let _ = s.add_edge_type("E", 1.0, true).unwrap();
        let g = crate::graph::build_csr(&s, 2, vec![n_lbl, n_lbl], &[], None);
        // Intentionally swap numeric string keys: node 0 has key "1", node 1 has key "0"!
        let snap = Snapshot::from_parts(
            s,
            Provenance { node_count: 2, edge_count: 0, created_at: 0, dataset: "id-test".into() },
            g,
            NodeAttrsBuilder::new().finish(),
            EdgeAttrsBuilder::new().finish(),
            &["1".into(), "0".into()],
            &[],
        );
        // JSON integer `from: 0, to: 1` MUST resolve to internal NodeId(0) -> NodeId(1), NOT key "0" -> key "1"!
        let m = DeltaMutation::from_json(
            r#"{"addEdges":[{"from":0,"to":1,"edgeType":"E"}],"patchNodes":[{"node":0,"attrs":{"ok":true}}]}"#,
        )
        .unwrap();
        let delta = m.apply_to(&snap, &DeltaOverlay::new()).expect("apply");
        let eng = QueryEngine::new(&snap).with_delta(&delta);
        let mut sc = Searcher::new(2);
        let spec = QuerySpec::from_json(Some(r#"{"direction":"outgoing","includeAttrs":true}"#)).unwrap();
        let (path, _) = eng.pair(&mut sc, 0, 1, &spec, CancelToken::none()).unwrap();
        assert_eq!(path.expect("0->1 edge").nodes, vec![0, 1]);
        assert!(eng.hydrate_node_attrs(0).iter().any(|(k, v)| k == "ok" && *v == AttrValue::Bool(true)));
        assert_eq!(eng.hydrate_node_attrs(1), Vec::new());
    }

    #[test]
    fn query_spec_json_named_hot_column_predicates_dispatch_end_to_end() {
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let acc = s.add_label("Account", false).unwrap();
        let wire = s.add_edge_type("WIRE", 1.0, true).unwrap();
        let edges =
            vec![(0, 1, wire, Some(1.0)), (1, 3, wire, Some(1.0)), (0, 2, wire, Some(2.0)), (2, 3, wire, Some(2.0))];
        let named_edges = vec![
            crate::hot_cols::NamedEdgeHotInput::U32 { name: "currency_id".into(), values: vec![840, 840, 978, 978] },
            crate::hot_cols::NamedEdgeHotInput::F64 { name: "fee_usd".into(), values: vec![1.0, 2.0, 10.0, 20.0] },
        ];
        let named_nodes = vec![crate::hot_cols::NamedHotCol::node_i64("onboarded_ts", vec![100, 200, 500, 600])];
        let g = crate::graph::build_csr_with_named_hot_cols(
            &s,
            4,
            vec![acc; 4],
            &edges,
            None,
            None,
            None,
            None,
            None,
            &named_edges,
            named_nodes,
        );
        let snap = Snapshot::from_parts(
            s,
            Provenance { node_count: 4, edge_count: 4, created_at: 0, dataset: "named-pred".into() },
            g,
            NodeAttrsBuilder::new().finish(),
            EdgeAttrsBuilder::new().finish(),
            &["a0".into(), "a1".into(), "a2".into(), "a3".into()],
            &[],
        );

        let spec = QuerySpec::from_json(Some(
            r#"{
                "direction": "outgoing",
                "predicate": {
                    "named": [
                        {"name": "currency_id", "scope": "arc", "type": "u32", "in": [978]},
                        {"name": "onboarded_ts", "scope": "node", "type": "i64", "min": 400}
                    ]
                }
            }"#,
        ))
        .expect("parse named predicates");
        let engine = QueryEngine::new(&snap);
        let mut sc = Searcher::new(4);
        let (path, _) = engine.pair(&mut sc, 0, 3, &spec, CancelToken::none()).expect("pair");
        assert_eq!(path.expect("route via 2").nodes, vec![0, 2, 3]);

        // Combining top-level `namedPredicates` with `predicate.named` merges both clauses (no clobber).
        let merged_spec = QuerySpec::from_json(Some(
            r#"{
                "direction": "outgoing",
                "predicate": {"named": [{"name": "currency_id", "scope": "arc", "type": "u32", "in": [978]}]},
                "namedPredicates": [{"name": "onboarded_ts", "scope": "node", "type": "i64", "min": 400}]
            }"#,
        ))
        .expect("merged named predicates");
        assert_eq!(merged_spec.named_predicates.len(), 2);
        let (path_m, _) = engine.pair(&mut sc, 0, 3, &merged_spec, CancelToken::none()).expect("merged pair");
        assert_eq!(path_m.expect("merged route via 2").nodes, vec![0, 2, 3]);

        // Boundary values (`i64::MIN`, `i64::MAX`, `u32::MAX`) parse cleanly; overflows and `in`+`min`/`max` fail.
        let boundary = QuerySpec::from_json(Some(
            r#"{
                "direction": "outgoing",
                "namedPredicates": [
                    {"name": "onboarded_ts", "scope": "node", "type": "i64", "min": -9223372036854775808, "max": 9223372036854775807},
                    {"name": "currency_id", "scope": "arc", "type": "u32", "min": 0, "max": 4294967295}
                ]
            }"#,
        ))
        .expect("boundary named predicates");
        let (path_b, _) = engine.pair(&mut sc, 0, 3, &boundary, CancelToken::none()).expect("boundary pair");
        assert!(path_b.is_some());

        for bad_json in [
            r#"{"namedPredicates":[{"name":"currency_id","scope":"arc","type":"u32","in":[840],"min":100}]}"#,
            r#"{"namedPredicates":[{"name":"currency_id","scope":"arc","in":[840],"max":900}]}"#,
            r#"{"namedPredicates":[{"name":"currency_id","scope":"arc","type":"u32","max":4294967296}]}"#,
            r#"{"namedPredicates":[{"name":"fee_usd","scope":"arc","type":"f32","max":1e39}]}"#,
        ] {
            assert!(QuerySpec::from_json(Some(bad_json)).is_err(), "expected InvalidArgument for {bad_json}");
        }
    }

    #[test]
    fn query_engine_cycles_temporal_dispatches_monotonic_and_gaps() {
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let acc = s.add_label("Account", false).unwrap();
        let wire = s.add_edge_type("WIRE", 1.0, true).unwrap();

        // Chronological round-trip 0 -> 1 (t=100) -> 2 (t=140) -> 0 (t=180)
        // Out-of-order round-trip  0 -> 3 (t=100) -> 4 (t=200) -> 0 (t=150)
        let edges = [
            (0, 1, wire, Some(1.0)),
            (1, 2, wire, Some(1.0)),
            (2, 0, wire, Some(1.0)),
            (0, 3, wire, Some(1.0)),
            (3, 4, wire, Some(1.0)),
            (4, 0, wire, Some(1.0)),
        ];
        let ts = [100i64, 140, 180, 100, 200, 150];
        let g = build_csr_with_hot_cols(&s, 5, vec![acc; 5], &edges, None, Some(&ts), None, None, None);
        let snap = Snapshot::from_parts(
            s,
            Provenance { node_count: 5, edge_count: 6, created_at: 0, dataset: "temporal-cycles".into() },
            g,
            NodeAttrsBuilder::new().finish(),
            EdgeAttrsBuilder::new().finish(),
            &["a0".into(), "a1".into(), "a2".into(), "a3".into(), "a4".into()],
            &[],
        );
        let engine = QueryEngine::new(&snap);

        let spec = QuerySpec::from_json(Some(
            r#"{"direction":"outgoing","minHops":2,"maxHops":4,"temporal":{"monotonic":true,"minGap":20,"maxGap":50}}"#,
        ))
        .unwrap();
        let res = engine.cycles(0, &spec, CancelToken::none()).expect("temporal cycles");
        assert_eq!(res.cycles.len(), 1);
        assert_eq!(res.cycles[0].nodes, vec![0, 1, 2, 0]);

        let json = engine.cycles_json(0, &spec, CancelToken::none()).expect("temporal cycles json");
        assert!(json.contains("\"key\":\"a1\"") && json.contains("\"key\":\"a2\""), "{json}");
        assert!(!json.contains("\"key\":\"a3\""), "{json}");

        let too_tight = QuerySpec::from_json(Some(
            r#"{"direction":"outgoing","minHops":2,"maxHops":4,"temporal":{"monotonic":true,"maxGap":30}}"#,
        ))
        .unwrap();
        let empty = engine.cycles(0, &too_tight, CancelToken::none()).expect("tight temporal cycles");
        assert_eq!(empty.cycles, Vec::new());
    }
}
