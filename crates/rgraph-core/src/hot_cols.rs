//! Hot CSR-aligned fixed-width edge/node attribute columns and zero-allocation predicate pushdown.
//!
//! Optional `RGRAPH01` sections (`SECTION_OPTIONAL`) store dense fixed-width arrays aligned 1:1
//! with CSR arcs (`2M` entries) and nodes (`N` entries):
//! - `CsrArcTimestamps` (`Region<i64>`, [`MISSING_TIMESTAMP`] sentinel)
//! - `CsrArcAmounts` (`Region<f64>`, [`MISSING_AMOUNT`] sentinel)
//! - `NodeHotCodes` (`Region<u32>`, [`UNSET_NODE_CODE`] sentinel)
//! - `NodeHotScores` (`Region<f32>`, [`UNSET_NODE_SCORE`] sentinel)
//!
//! [`EdgePredicate`] (also aliased as [`PredicateFilter`]) implements [`HopFilter`] so numeric
//! and categorical predicates evaluate directly inside Bellman-Ford, Yen, enumerate, expand,
//! reach, meet, cycles, and PPR hot loops without touching cold string-dictionary `EdgeAttrs`
//! or `NodeAttrs`.

use crate::attrs::AttrValue;
use crate::graph::{Graph, HopFilter, NodeId};
use crate::region::{Region, as_bytes};
use crate::schema::EdgeTypeId;

/// Scope of an extensible named hot column in `RGRAPH01`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum HotColScope {
    /// Node-aligned column (`len == node_count`).
    Node = 1,
    /// CSR-arc-aligned column (`len == arc_count`, kept aligned with sorted CSR rows).
    Arc = 2,
}

impl HotColScope {
    #[must_use]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Node),
            2 => Some(Self::Arc),
            _ => None,
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Arc => "arc",
        }
    }
}

/// Element type of an extensible named hot column in `RGRAPH01`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum HotColType {
    /// Signed 64-bit integer (`i64::MIN` sentinel when missing).
    I64 = 1,
    /// Unsigned 32-bit integer (`0` sentinel when unset).
    U32 = 2,
    /// 32-bit float (`f32::NAN` sentinel when unset).
    F32 = 3,
    /// 64-bit float (`f64::NAN` sentinel when unset).
    F64 = 4,
}

impl HotColType {
    #[must_use]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::I64),
            2 => Some(Self::U32),
            3 => Some(Self::F32),
            4 => Some(Self::F64),
            _ => None,
        }
    }

    #[must_use]
    pub const fn elem_size(self) -> usize {
        match self {
            Self::I64 | Self::F64 => 8,
            Self::U32 | Self::F32 => 4,
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::I64 => "i64",
            Self::U32 => "u32",
            Self::F32 => "f32",
            Self::F64 => "f64",
        }
    }
}

/// Metadata summary of a named hot column stored in an `RGRAPH01` snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HotColMeta {
    pub name: String,
    pub scope: HotColScope,
    pub col_type: HotColType,
    pub elem_len: u64,
}

/// Zero-copy typed payload of a named hot column.
#[derive(Debug, Clone)]
pub enum HotColData {
    I64(Region<i64>),
    U32(Region<u32>),
    F32(Region<f32>),
    F64(Region<f64>),
}

impl HotColData {
    #[must_use]
    pub const fn col_type(&self) -> HotColType {
        match self {
            Self::I64(_) => HotColType::I64,
            Self::U32(_) => HotColType::U32,
            Self::F32(_) => HotColType::F32,
            Self::F64(_) => HotColType::F64,
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::I64(r) => r.len(),
            Self::U32(r) => r.len(),
            Self::F32(r) => r.len(),
            Self::F64(r) => r.len(),
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[must_use]
    pub fn byte_len(&self) -> usize {
        match self {
            Self::I64(r) => r.byte_len(),
            Self::U32(r) => r.byte_len(),
            Self::F32(r) => r.byte_len(),
            Self::F64(r) => r.byte_len(),
        }
    }

    #[must_use]
    pub fn owned_bytes(&self) -> usize {
        match self {
            Self::I64(r) => r.owned_bytes(),
            Self::U32(r) => r.owned_bytes(),
            Self::F32(r) => r.owned_bytes(),
            Self::F64(r) => r.owned_bytes(),
        }
    }

    #[must_use]
    pub fn raw_bytes(&self) -> &[u8] {
        match self {
            Self::I64(r) => as_bytes(r),
            Self::U32(r) => as_bytes(r),
            Self::F32(r) => as_bytes(r),
            Self::F64(r) => as_bytes(r),
        }
    }

    pub fn advise_willneed(&self) {
        match self {
            Self::I64(r) => r.advise_willneed(),
            Self::U32(r) => r.advise_willneed(),
            Self::F32(r) => r.advise_willneed(),
            Self::F64(r) => r.advise_willneed(),
        }
    }

    pub fn advise_random(&self) {
        match self {
            Self::I64(r) => r.advise_random(),
            Self::U32(r) => r.advise_random(),
            Self::F32(r) => r.advise_random(),
            Self::F64(r) => r.advise_random(),
        }
    }

    pub fn prefault(&self) {
        match self {
            Self::I64(r) => {
                crate::region::prefault(r);
            }
            Self::U32(r) => {
                crate::region::prefault(r);
            }
            Self::F32(r) => {
                crate::region::prefault(r);
            }
            Self::F64(r) => {
                crate::region::prefault(r);
            }
        }
    }
}

/// Extensible named typed hot column attached to a [`Graph`].
#[derive(Debug, Clone)]
pub struct NamedHotCol {
    pub name: String,
    pub scope: HotColScope,
    pub data: HotColData,
}

impl NamedHotCol {
    #[must_use]
    pub fn node_i64(name: impl Into<String>, values: Vec<i64>) -> Self {
        Self { name: name.into(), scope: HotColScope::Node, data: HotColData::I64(values.into()) }
    }

    #[must_use]
    pub fn node_u32(name: impl Into<String>, values: Vec<u32>) -> Self {
        Self { name: name.into(), scope: HotColScope::Node, data: HotColData::U32(values.into()) }
    }

    #[must_use]
    pub fn node_f32(name: impl Into<String>, values: Vec<f32>) -> Self {
        Self { name: name.into(), scope: HotColScope::Node, data: HotColData::F32(values.into()) }
    }

    #[must_use]
    pub fn node_f64(name: impl Into<String>, values: Vec<f64>) -> Self {
        Self { name: name.into(), scope: HotColScope::Node, data: HotColData::F64(values.into()) }
    }

    #[must_use]
    pub fn meta(&self) -> HotColMeta {
        HotColMeta {
            name: self.name.clone(),
            scope: self.scope,
            col_type: self.data.col_type(),
            elem_len: self.data.len() as u64,
        }
    }

    #[must_use]
    #[inline]
    pub fn get_i64(&self, idx: usize) -> Option<i64> {
        match &self.data {
            HotColData::I64(r) => r.get(idx).copied().filter(|&v| v != MISSING_TIMESTAMP),
            _ => None,
        }
    }

    #[must_use]
    #[inline]
    pub fn get_u32(&self, idx: usize) -> Option<u32> {
        match &self.data {
            HotColData::U32(r) => r.get(idx).copied().filter(|&v| v != UNSET_NODE_CODE),
            _ => None,
        }
    }

    #[must_use]
    #[inline]
    pub fn get_f32(&self, idx: usize) -> Option<f32> {
        match &self.data {
            HotColData::F32(r) => r.get(idx).copied().filter(|v| v.is_finite()),
            _ => None,
        }
    }

    #[must_use]
    #[inline]
    pub fn get_f64(&self, idx: usize) -> Option<f64> {
        match &self.data {
            HotColData::F64(r) => r.get(idx).copied().filter(|v| v.is_finite()),
            _ => None,
        }
    }
}

/// Edge-indexed input column passed to [`crate::graph::build_csr_with_named_hot_cols`] so
/// arc-aligned named hot columns are automatically duplicated across forward/reverse arcs and
/// permuted in lockstep with CSR row sorting.
#[derive(Debug, Clone)]
pub enum NamedEdgeHotInput {
    I64 { name: String, values: Vec<i64> },
    U32 { name: String, values: Vec<u32> },
    F32 { name: String, values: Vec<f32> },
    F64 { name: String, values: Vec<f64> },
}

impl NamedEdgeHotInput {
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::I64 { name, .. } | Self::U32 { name, .. } | Self::F32 { name, .. } | Self::F64 { name, .. } => name,
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::I64 { values, .. } => values.len(),
            Self::U32 { values, .. } => values.len(),
            Self::F32 { values, .. } => values.len(),
            Self::F64 { values, .. } => values.len(),
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Typed predicate bound evaluated against an extensible [`NamedHotCol`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum HotColBound<'a> {
    I64 { min: Option<i64>, max: Option<i64> },
    U32Range { min: Option<u32>, max: Option<u32> },
    U32In(&'a [u32]),
    F32 { min: Option<f32>, max: Option<f32> },
    F64 { min: Option<f64>, max: Option<f64> },
}

/// One predicate clause targeting a named hot column on either the traversed arc or target node.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NamedHotPredicate<'a> {
    pub name: &'a str,
    pub scope: HotColScope,
    pub bound: HotColBound<'a>,
}

impl NamedHotPredicate<'_> {
    /// Validate the predicate name and numeric bounds.
    ///
    /// # Errors
    ///
    /// Returns an error message if the name is empty or bounds are non-finite or inverted (`min > max`).
    pub fn validate(&self) -> Result<(), String> {
        if self.name.trim().is_empty() {
            return Err("named hot column predicate name must not be empty".to_string());
        }
        match self.bound {
            HotColBound::I64 { min: Some(lo), max: Some(hi) } if lo > hi => {
                Err(format!("hot column '{}' min ({lo}) must be <= max ({hi})", self.name))
            }
            HotColBound::U32Range { min: Some(lo), max: Some(hi) } if lo > hi => {
                Err(format!("hot column '{}' min ({lo}) must be <= max ({hi})", self.name))
            }
            HotColBound::F32 { min, max } => {
                if let Some(lo) = min
                    && !lo.is_finite()
                {
                    return Err(format!("hot column '{}' min must be finite, got {lo}", self.name));
                }
                if let Some(hi) = max
                    && !hi.is_finite()
                {
                    return Err(format!("hot column '{}' max must be finite, got {hi}", self.name));
                }
                if let (Some(lo), Some(hi)) = (min, max)
                    && lo > hi
                {
                    return Err(format!("hot column '{}' min ({lo}) must be <= max ({hi})", self.name));
                }
                Ok(())
            }
            HotColBound::F64 { min, max } => {
                if let Some(lo) = min
                    && !lo.is_finite()
                {
                    return Err(format!("hot column '{}' min must be finite, got {lo}", self.name));
                }
                if let Some(hi) = max
                    && !hi.is_finite()
                {
                    return Err(format!("hot column '{}' max must be finite, got {hi}", self.name));
                }
                if let (Some(lo), Some(hi)) = (min, max)
                    && lo > hi
                {
                    return Err(format!("hot column '{}' min ({lo}) must be <= max ({hi})", self.name));
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    #[must_use]
    #[inline]
    pub fn matches(&self, graph: &Graph, v: NodeId, arc: Option<usize>) -> bool {
        let Some(col) = graph.named_hot_col(self.scope, self.name) else {
            return false;
        };
        let idx = match self.scope {
            HotColScope::Node => v as usize,
            HotColScope::Arc => match arc {
                Some(a) => a,
                None => return false,
            },
        };
        match self.bound {
            HotColBound::I64 { min, max } => {
                let Some(val) = col.get_i64(idx) else {
                    return false;
                };
                min.is_none_or(|lo| val >= lo) && max.is_none_or(|hi| val <= hi)
            }
            HotColBound::U32Range { min, max } => {
                let Some(val) = col.get_u32(idx) else {
                    return false;
                };
                min.is_none_or(|lo| val >= lo) && max.is_none_or(|hi| val <= hi)
            }
            HotColBound::U32In(allowed) => {
                let Some(val) = col.get_u32(idx) else {
                    return false;
                };
                allowed.contains(&val)
            }
            HotColBound::F32 { min, max } => {
                let Some(val) = col.get_f32(idx) else {
                    return false;
                };
                min.is_none_or(|lo| val >= lo) && max.is_none_or(|hi| val <= hi)
            }
            HotColBound::F64 { min, max } => {
                let Some(val) = col.get_f64(idx) else {
                    return false;
                };
                min.is_none_or(|lo| val >= lo) && max.is_none_or(|hi| val <= hi)
            }
        }
    }
}

/// Sentinel stored in `CsrArcTimestamps` when an arc has no timestamp.
pub const MISSING_TIMESTAMP: i64 = i64::MIN;

/// Sentinel stored in `CsrArcAmounts` when an arc has no amount.
pub const MISSING_AMOUNT: f64 = f64::NAN;

/// Sentinel stored in `NodeHotCodes` when a node has no category/jurisdiction code.
pub const UNSET_NODE_CODE: u32 = 0;

/// Sentinel stored in `NodeHotScores` when a node has no risk/hot score.
pub const UNSET_NODE_SCORE: f32 = f32::NAN;

/// Hot-loop edge and target-node predicate implementing [`HopFilter`].
///
/// Every active bound requires the corresponding hot column value to be present and within range;
/// arcs or nodes carrying a missing sentinel fail the active predicate.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub struct EdgePredicate<'a> {
    pub min_ts: Option<i64>,
    pub max_ts: Option<i64>,
    pub min_amount: Option<f64>,
    pub max_amount: Option<f64>,
    pub allowed_node_codes: Option<&'a [u32]>,
    pub min_node_score: Option<f32>,
    pub max_node_score: Option<f32>,
    /// Optional additional predicates targeting extensible `RGRAPH01` named hot columns.
    pub named: &'a [NamedHotPredicate<'a>],
}

/// Alias for [`EdgePredicate`] when used as a [`HopFilter`] on a [`crate::graph::View`].
pub type PredicateFilter<'a> = EdgePredicate<'a>;

impl<'a> EdgePredicate<'a> {
    /// Construct an empty predicate that allows every arc.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            min_ts: None,
            max_ts: None,
            min_amount: None,
            max_amount: None,
            allowed_node_codes: None,
            min_node_score: None,
            max_node_score: None,
            named: &[],
        }
    }

    #[must_use]
    pub const fn with_min_ts(mut self, min_ts: i64) -> Self {
        self.min_ts = Some(min_ts);
        self
    }

    #[must_use]
    pub const fn with_max_ts(mut self, max_ts: i64) -> Self {
        self.max_ts = Some(max_ts);
        self
    }

    #[must_use]
    pub const fn with_min_amount(mut self, min_amount: f64) -> Self {
        self.min_amount = Some(min_amount);
        self
    }

    #[must_use]
    pub const fn with_max_amount(mut self, max_amount: f64) -> Self {
        self.max_amount = Some(max_amount);
        self
    }

    #[must_use]
    pub const fn with_allowed_node_codes(mut self, codes: &'a [u32]) -> Self {
        self.allowed_node_codes = Some(codes);
        self
    }

    #[must_use]
    pub const fn with_min_node_score(mut self, min_score: f32) -> Self {
        self.min_node_score = Some(min_score);
        self
    }

    #[must_use]
    pub const fn with_max_node_score(mut self, max_score: f32) -> Self {
        self.max_node_score = Some(max_score);
        self
    }

    #[must_use]
    pub const fn with_named(mut self, named: &'a [NamedHotPredicate<'a>]) -> Self {
        self.named = named;
        self
    }

    /// Returns `true` when no predicate bounds are configured.
    #[must_use]
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.min_ts.is_none()
            && self.max_ts.is_none()
            && self.min_amount.is_none()
            && self.max_amount.is_none()
            && self.allowed_node_codes.is_none()
            && self.min_node_score.is_none()
            && self.max_node_score.is_none()
            && self.named.is_empty()
    }

    /// Validate that numeric bounds are finite and well-ordered (`min <= max`).
    ///
    /// # Errors
    ///
    /// Returns an error message if any numeric bound is non-finite or inverted (`min > max`).
    pub fn validate(&self) -> Result<(), String> {
        if let (Some(lo), Some(hi)) = (self.min_ts, self.max_ts)
            && lo > hi
        {
            return Err(format!("minTs ({lo}) must be <= maxTs ({hi})"));
        }
        if let Some(lo) = self.min_amount
            && !lo.is_finite()
        {
            return Err(format!("minAmount must be finite, got {lo}"));
        }
        if let Some(hi) = self.max_amount
            && !hi.is_finite()
        {
            return Err(format!("maxAmount must be finite, got {hi}"));
        }
        if let (Some(lo), Some(hi)) = (self.min_amount, self.max_amount)
            && lo > hi
        {
            return Err(format!("minAmount ({lo}) must be <= maxAmount ({hi})"));
        }
        if let Some(lo) = self.min_node_score
            && !lo.is_finite()
        {
            return Err(format!("minNodeScore must be finite, got {lo}"));
        }
        if let Some(hi) = self.max_node_score
            && !hi.is_finite()
        {
            return Err(format!("maxNodeScore must be finite, got {hi}"));
        }
        if let (Some(lo), Some(hi)) = (self.min_node_score, self.max_node_score)
            && lo > hi
        {
            return Err(format!("minNodeScore ({lo}) must be <= maxNodeScore ({hi})"));
        }
        for np in self.named {
            np.validate()?;
        }
        Ok(())
    }

    /// Evaluate this predicate directly against explicit edge `(ts, amount)` values and target node `v`.
    #[must_use]
    #[inline]
    pub fn allows_values(&self, graph: &Graph, v: NodeId, ts: Option<i64>, amount: Option<f64>) -> bool {
        if self.min_ts.is_some() || self.max_ts.is_some() {
            let Some(t) = ts else {
                return false;
            };
            if let Some(lo) = self.min_ts
                && t < lo
            {
                return false;
            }
            if let Some(hi) = self.max_ts
                && t > hi
            {
                return false;
            }
        }
        if self.min_amount.is_some() || self.max_amount.is_some() {
            let Some(a) = amount else {
                return false;
            };
            if let Some(lo) = self.min_amount
                && a < lo
            {
                return false;
            }
            if let Some(hi) = self.max_amount
                && a > hi
            {
                return false;
            }
        }
        self.allows_node_builtin(graph, v)
    }

    /// Evaluate built-in node-scoped predicates (`allowed_node_codes`, `min/max_node_score`) on `v`.
    #[must_use]
    #[inline]
    fn allows_node_builtin(&self, graph: &Graph, v: NodeId) -> bool {
        if let Some(codes) = self.allowed_node_codes {
            let code = graph.node_hot_code(v);
            if !codes.contains(&code) {
                return false;
            }
        }
        if self.min_node_score.is_some() || self.max_node_score.is_some() {
            let Some(score) = graph.node_hot_score(v) else {
                return false;
            };
            if let Some(lo) = self.min_node_score
                && score < lo
            {
                return false;
            }
            if let Some(hi) = self.max_node_score
                && score > hi
            {
                return false;
            }
        }
        true
    }

    /// Evaluate all node-scoped predicates (built-in and `HotColScope::Node` named columns) on `v`.
    #[must_use]
    #[inline]
    pub fn allows_node(&self, graph: &Graph, v: NodeId) -> bool {
        if !self.allows_node_builtin(graph, v) {
            return false;
        }
        for np in self.named {
            if np.scope == HotColScope::Node && !np.matches(graph, v, None) {
                return false;
            }
        }
        true
    }
}

impl HopFilter for EdgePredicate<'_> {
    const IS_NOOP: bool = false;

    #[inline]
    fn allow_node(&self, graph: &Graph, v: NodeId) -> bool {
        self.allows_node(graph, v)
    }

    #[inline]
    fn allow_hop(
        &self,
        graph: &Graph,
        _u: NodeId,
        v: NodeId,
        arc: usize,
        _edge_type: EdgeTypeId,
        _forward: bool,
    ) -> bool {
        let ts = if self.min_ts.is_some() || self.max_ts.is_some() { graph.arc_timestamp(arc) } else { None };
        let amt = if self.min_amount.is_some() || self.max_amount.is_some() { graph.arc_amount(arc) } else { None };
        if !self.allows_values(graph, v, ts, amt) {
            return false;
        }
        for np in self.named {
            if !np.matches(graph, v, Some(arc)) {
                return false;
            }
        }
        true
    }

    #[inline]
    fn allow_delta_hop(
        &self,
        graph: &Graph,
        _u: NodeId,
        v: NodeId,
        _edge_type: EdgeTypeId,
        _forward: bool,
        timestamp: Option<i64>,
        amount: Option<f64>,
    ) -> bool {
        if !self.allows_values(graph, v, timestamp, amount) {
            return false;
        }
        for np in self.named {
            if !np.matches(graph, v, None) {
                return false;
            }
        }
        true
    }
}

/// Returns `true` if `col` is a standard hot edge-timestamp column name (`timestamp` or `ts`).
#[must_use]
#[inline]
pub fn is_timestamp_col(col: &str) -> bool {
    let t = col.trim();
    t.eq_ignore_ascii_case("timestamp") || t.eq_ignore_ascii_case("ts")
}

/// Returns `true` if `col` is a standard hot edge-amount column name (`amount`).
#[must_use]
#[inline]
pub fn is_amount_col(col: &str) -> bool {
    col.trim().eq_ignore_ascii_case("amount")
}

/// Returns `true` if `col` is a standard hot node-code column (`category_code` or `jurisdiction_code`).
#[must_use]
#[inline]
pub fn is_node_code_col(col: &str) -> bool {
    let t = col.trim();
    t.eq_ignore_ascii_case("category_code") || t.eq_ignore_ascii_case("jurisdiction_code")
}

/// Returns `true` if `col` is a standard hot node-score column (`risk_score` or `score`).
#[must_use]
#[inline]
pub fn is_node_score_col(col: &str) -> bool {
    let t = col.trim();
    t.eq_ignore_ascii_case("risk_score") || t.eq_ignore_ascii_case("score")
}

/// Extract a valid `i64` hot timestamp (`!= MISSING_TIMESTAMP`) from an [`AttrValue`].
#[must_use]
pub fn attr_to_timestamp(av: &AttrValue) -> Option<i64> {
    match av {
        AttrValue::Int(i) if *i != MISSING_TIMESTAMP => Some(*i),
        AttrValue::String(s) => s.trim().parse::<i64>().ok().filter(|&v| v != MISSING_TIMESTAMP),
        _ => None,
    }
}

/// Extract a finite `f64` hot amount from an [`AttrValue`].
#[must_use]
pub fn attr_to_amount(av: &AttrValue) -> Option<f64> {
    match av {
        AttrValue::Float(f) if f.is_finite() => Some(*f),
        AttrValue::Int(i) => {
            #[expect(clippy::cast_precision_loss, reason = "hot amount column stores values as f64")]
            let v = *i as f64;
            Some(v)
        }
        AttrValue::String(s) => s.trim().parse::<f64>().ok().filter(|v| v.is_finite()),
        _ => None,
    }
}

/// Extract a non-zero `u32` hot node code from an [`AttrValue`].
#[must_use]
pub fn attr_to_node_code(av: &AttrValue) -> Option<u32> {
    match av {
        AttrValue::Int(i) => u32::try_from(*i).ok().filter(|&c| c != UNSET_NODE_CODE),
        AttrValue::String(s) => s.trim().parse::<u32>().ok().filter(|&c| c != UNSET_NODE_CODE),
        _ => None,
    }
}

/// Extract a finite `f32` hot node score from an [`AttrValue`].
#[must_use]
pub fn attr_to_node_score(av: &AttrValue) -> Option<f32> {
    match av {
        AttrValue::Float(f) if f.is_finite() => {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "hot node score column stores f32 and rejects non-finite narrowed values"
            )]
            let v = *f as f32;
            v.is_finite().then_some(v)
        }
        AttrValue::Int(i) => {
            #[expect(clippy::cast_precision_loss, reason = "hot node score column stores f32")]
            let v = *i as f32;
            v.is_finite().then_some(v)
        }
        AttrValue::String(s) => s.trim().parse::<f32>().ok().filter(|v| v.is_finite()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::build_csr_with_hot_cols;
    use crate::query::{PairQuery, YenQuery};
    use crate::schema::{Direction, Schema};
    use crate::search::Searcher;

    #[test]
    fn predicate_filter_pushes_down_ts_amount_code_and_score() {
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let acc = s.add_label("Account", false).unwrap();
        let wire = s.add_edge_type("WIRE", 1.0, true).unwrap();

        // Two routes from 0 to 3:
        // Route A (via 1): cheap (1.0+1.0=2.0), ts=100..200, amount=50.0, node 1 code=10, score=0.2
        // Route B (via 2): costlier (2.0+2.0=4.0), ts=500..600, amount=5000.0, node 2 code=20, score=0.9
        let edges =
            vec![(0, 1, wire, Some(1.0)), (1, 3, wire, Some(1.0)), (0, 2, wire, Some(2.0)), (2, 3, wire, Some(2.0))];
        let ts = vec![100i64, 200, 500, 600];
        let amt = vec![50.0f64, 50.0, 5000.0, 5000.0];
        let codes = vec![1u32, 10, 20, 1];
        let scores = vec![0.1f32, 0.2, 0.9, 0.95];

        let g = build_csr_with_hot_cols(
            &s,
            4,
            vec![acc; 4],
            &edges,
            None,
            Some(&ts),
            Some(&amt),
            Some(codes),
            Some(scores),
        );
        let base = g.view(s.all_edge_types_mask(), 100, Direction::Outgoing);
        let mut sc = Searcher::new(4);

        // Unfiltered picks cheap Route A (0 -> 1 -> 3).
        let (p0, _) = PairQuery::new(0, 3).max_hops(4).cost_cap(20.0).run(&mut sc, base);
        assert_eq!(p0.unwrap().nodes, vec![0, 1, 3]);

        // min_ts=400 filters out Route A -> selects Route B (0 -> 2 -> 3).
        let p_ts = EdgePredicate::new().with_min_ts(400).with_max_ts(700);
        let (p1, _) = PairQuery::new(0, 3).max_hops(4).cost_cap(20.0).run(&mut sc, base.with_filter(p_ts));
        assert_eq!(p1.unwrap().nodes, vec![0, 2, 3]);

        // min_amount=1000 selects Route B.
        let p_amt = EdgePredicate::new().with_min_amount(1000.0);
        let (p2, _) = PairQuery::new(0, 3).max_hops(4).cost_cap(20.0).run(&mut sc, base.with_filter(p_amt));
        assert_eq!(p2.unwrap().nodes, vec![0, 2, 3]);

        // allowed_node_codes=[1, 20] blocks node 1 (code=10) -> selects Route B.
        let allowed = [1u32, 20];
        let p_code = EdgePredicate::new().with_allowed_node_codes(&allowed);
        let (p3, _) = PairQuery::new(0, 3).max_hops(4).cost_cap(20.0).run(&mut sc, base.with_filter(p_code));
        assert_eq!(p3.unwrap().nodes, vec![0, 2, 3]);

        // min_node_score=0.5 blocks node 1 (score=0.2) -> selects Route B.
        let p_score = EdgePredicate::new().with_min_node_score(0.5);
        let (p4, _) = PairQuery::new(0, 3).max_hops(4).cost_cap(20.0).run(&mut sc, base.with_filter(p_score));
        assert_eq!(p4.unwrap().nodes, vec![0, 2, 3]);

        // Yen with predicate returns only matching routes.
        let (ys, _) = YenQuery::new(0, 3, 5).max_hops(4).cost_cap(20.0).run(&mut sc, base.with_filter(p_amt));
        assert_eq!(ys.len(), 1);
        assert_eq!(ys[0].path.nodes, vec![0, 2, 3]);

        // Missing sentinel fails active predicate.
        let ts_missing = vec![MISSING_TIMESTAMP, 200, 500, 600];
        let g2 = build_csr_with_hot_cols(&s, 4, vec![acc; 4], &edges, None, Some(&ts_missing), None, None, None);
        let (p5, _) = PairQuery::new(0, 3).max_hops(4).cost_cap(20.0).run(
            &mut sc,
            g2.view(s.all_edge_types_mask(), 100, Direction::Outgoing).with_filter(EdgePredicate::new().with_min_ts(0)),
        );
        assert_eq!(p5.unwrap().nodes, vec![0, 2, 3]);
    }
}
