//! Immutable CSR graph, lightweight query views, pluggable filters, and cooperative cancellation.
//!
//! # Layout
//!
//! Each stored edge `(u, v)` occupies two CSR arcs:
//! - a **forward** arc in `u`'s adjacency list (`etype[arc] = edge_type | FORWARD`),
//! - a **reverse** arc in `v`'s adjacency list (`etype[arc] = edge_type`).
//!
//! This layout supports both undirected traversal (`Direction::Undirected`) and directed
//! traversal (`Direction::Outgoing` / `Direction::Incoming`) over the exact same zero-copy
//! CSR arrays, as well as optional per-arc weights (`Region<f32>`).
//!
//! - `NodeId = u32` supports up to 4.29 billion nodes.
//! - `ArcId = u64` supports graphs well beyond 4 billion arcs.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use crate::csr_codec::{self, RowRuns};
use crate::delta::{DeltaArc, DeltaOverlay};
use crate::hot_cols::{
    HotColData, HotColScope, MISSING_AMOUNT, MISSING_TIMESTAMP, NamedEdgeHotInput, NamedHotCol, UNSET_NODE_CODE,
    UNSET_NODE_SCORE,
};
use crate::region::Region;
use crate::schema::{Direction, EdgeTypeId, EndpointPenalty, LabelId, MAX_EDGE_TYPES, Profile, Schema};

/// Compact dense node identifier (`0..node_count`).
pub type NodeId = u32;

/// Position inside CSR arc arrays (`0..arc_count`). 64-bit so multi-billion-edge graphs fit.
pub type ArcId = u64;

/// Low 6 bits of an arc code: edge type index (`0..64`).
pub const TYPE_MASK: u8 = 0x3F;
/// High bit of an arc code: `1` if this arc follows the stored direction `(u -> v)`.
pub const FORWARD: u8 = 0x80;

/// Pack an edge type (`0..64`) and direction bit into one byte.
#[must_use]
#[inline]
pub const fn arc_code(edge_type: EdgeTypeId, forward: bool) -> u8 {
    debug_assert!((edge_type as usize) < MAX_EDGE_TYPES);
    if forward { edge_type | FORWARD } else { edge_type }
}

/// Cooperative cancellation token checked periodically inside search hot loops.
///
/// Checking an atomic flag every ~1024 relaxations costs virtually zero nanoseconds while
/// ensuring timed-out HTTP requests or cancelled batch jobs stop immediately and release
/// their search arena back to the pool.
#[derive(Debug, Default, Clone, Copy)]
pub struct CancelToken<'a> {
    flag: Option<&'a AtomicBool>,
    deadline: Option<Instant>,
}

impl<'a> CancelToken<'a> {
    /// A token that never cancels.
    #[must_use]
    pub const fn none() -> Self {
        Self { flag: None, deadline: None }
    }

    /// Cancel when `flag` becomes `true`.
    #[must_use]
    pub const fn from_flag(flag: &'a AtomicBool) -> Self {
        Self { flag: Some(flag), deadline: None }
    }

    /// Cancel once `deadline` has passed.
    #[must_use]
    pub const fn with_deadline(mut self, deadline: Instant) -> Self {
        self.deadline = Some(deadline);
        self
    }

    /// Returns `true` if a cancel flag or deadline is configured.
    #[must_use]
    #[inline]
    pub const fn is_enabled(&self) -> bool {
        self.flag.is_some() || self.deadline.is_some()
    }

    /// Returns `true` if cancellation was requested or the deadline elapsed.
    #[must_use]
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        if let Some(flag) = self.flag
            && flag.load(Ordering::Relaxed)
        {
            return true;
        }
        #[cfg(not(target_family = "wasm"))]
        if let Some(dl) = self.deadline
            && Instant::now() >= dl
        {
            return true;
        }
        false
    }
}

/// Per-hop predicate enforced directly inside the search kernel.
///
/// Implement this trait to embed domain rules (e.g., minimum edge attribute threshold,
/// temporal validity) right into Bellman-Ford, Yen, and bidirectional enumeration.
/// Because [`View`] is generic over `F`, the default [`NoopHopFilter`] compiles away completely.
pub trait HopFilter: Copy + Sync {
    /// Set to `true` only by [`NoopHopFilter`] so hot loops can skip reverse-arc lookups.
    const IS_NOOP: bool = false;

    /// Return `true` if traversing `arc` from `u` to `v` (of `edge_type`, `forward`) is allowed.
    fn allow_hop(&self, graph: &Graph, u: NodeId, v: NodeId, arc: usize, edge_type: EdgeTypeId, forward: bool) -> bool;

    /// Return `true` if `v` satisfies any node-level predicates (used by undirected component
    /// scans so both endpoints of an edge are checked symmetrically).
    #[inline]
    fn allow_node(&self, _graph: &Graph, _v: NodeId) -> bool {
        true
    }

    /// Return `true` if traversing a [`DeltaOverlay`] edge from `u` to `v` is allowed.
    #[inline]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
    )]
    fn allow_delta_hop(
        &self,
        _graph: &Graph,
        _u: NodeId,
        _v: NodeId,
        _edge_type: EdgeTypeId,
        _forward: bool,
        _timestamp: Option<i64>,
        _amount: Option<f64>,
    ) -> bool {
        true
    }

    /// Whether this filter gives the exact same result when traversing the reverse half-arc
    /// (`allow_hop(g, v, u, rev_arc, t, !fwd) == allow_hop(g, u, v, fwd_arc, t, fwd)`), and
    /// likewise for [`Self::allow_delta_hop`] when overridden.
    ///
    /// Returning `true` preserves degree-based source/target flipping in bidirectional/Yen
    /// queries and allows [`View::hop_allowed_reverse`] to evaluate in `O(1)` without searching
    /// `u`'s CSR row for the paired forward arc.
    #[inline]
    fn is_symmetric(&self) -> bool {
        false
    }
}

/// Zero-overhead default hop filter that allows every arc.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopHopFilter;

impl HopFilter for NoopHopFilter {
    const IS_NOOP: bool = true;

    #[inline]
    fn allow_hop(
        &self,
        _graph: &Graph,
        _u: NodeId,
        _v: NodeId,
        _arc: usize,
        _edge_type: EdgeTypeId,
        _forward: bool,
    ) -> bool {
        true
    }

    #[inline]
    fn is_symmetric(&self) -> bool {
        true
    }
}

/// Multi-hop path predicate applied after path reconstruction (e.g., overlapping time windows
/// across two consecutive hops, common-intermediary rules).
///
/// Used by Yen's algorithm and `/paths/pair` escalation: rejected paths are skipped and do not
/// consume result slots.
pub trait PathFilter: Sync {
    /// Return `None` to accept the path, or `Some(reason)` to reject it.
    fn reject_reason(&self, graph: &Graph, path: &crate::search::Path) -> Option<String>;

    /// Convenience predicate returning `true` when the path is accepted.
    fn is_allowed(&self, graph: &Graph, path: &crate::search::Path) -> bool {
        self.reject_reason(graph, path).is_none()
    }

    /// Whether the predicate gives the same answer on a path and its reverse.
    ///
    /// Yen's algorithm only swaps `source` and `target` by degree when both the graph view
    /// and the path filter are symmetric.
    fn is_symmetric(&self) -> bool {
        false
    }
}

/// Zero-overhead default path filter that accepts every path.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopPathFilter;

impl PathFilter for NoopPathFilter {
    #[inline]
    fn reject_reason(&self, _graph: &Graph, _path: &crate::search::Path) -> Option<String> {
        None
    }

    #[inline]
    fn is_symmetric(&self) -> bool {
        true
    }
}

/// Adaptive CSR offset array: stores `u32` (4 B/node) when total arcs fit in `u32::MAX`
/// (up to 4.29B arcs / 2.14B edges), automatically upgrading to `u64` (8 B/node) beyond that.
#[derive(Debug)]
pub(crate) enum CsrOff {
    U32(Region<u32>),
    U64(Region<u64>),
}

impl CsrOff {
    #[must_use]
    pub(crate) fn from_u64_vec(off: Vec<u64>) -> Self {
        if u32::try_from(off.last().copied().unwrap_or(0)).is_ok() {
            #[expect(clippy::cast_possible_truncation, reason = "last monotonic CSR offset was verified <= u32::MAX")]
            let compact: Vec<u32> = off.into_iter().map(|x| x as u32).collect();
            Self::U32(compact.into())
        } else {
            Self::U64(off.into())
        }
    }

    #[must_use]
    #[inline]
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::U32(r) => r.len(),
            Self::U64(r) => r.len(),
        }
    }

    #[must_use]
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[must_use]
    #[inline]
    pub(crate) fn get(&self, idx: usize) -> u64 {
        match self {
            Self::U32(r) => u64::from(r[idx]),
            Self::U64(r) => r[idx],
        }
    }

    #[must_use]
    #[inline]
    pub(crate) fn arcs(&self, u: NodeId) -> std::ops::Range<usize> {
        let i = u as usize;
        match self {
            Self::U32(r) => r[i] as usize..r[i + 1] as usize,
            #[expect(
                clippy::cast_possible_truncation,
                reason = "CSR offsets are validated <= usize::MAX at snapshot load"
            )]
            Self::U64(r) => r[i] as usize..r[i + 1] as usize,
        }
    }

    #[must_use]
    #[inline]
    pub(crate) fn degree(&self, u: NodeId) -> u32 {
        let i = u as usize;
        match self {
            Self::U32(r) => r[i + 1].saturating_sub(r[i]),
            Self::U64(r) => u32::try_from(r[i + 1].saturating_sub(r[i])).unwrap_or(u32::MAX),
        }
    }

    #[must_use]
    pub(crate) fn byte_len(&self) -> usize {
        match self {
            Self::U32(r) => r.byte_len(),
            Self::U64(r) => r.byte_len(),
        }
    }

    #[must_use]
    pub(crate) fn owned_bytes(&self) -> usize {
        match self {
            Self::U32(r) => r.owned_bytes(),
            Self::U64(r) => r.owned_bytes(),
        }
    }

    pub(crate) fn advise_willneed(&self) {
        match self {
            Self::U32(r) => r.advise_willneed(),
            Self::U64(r) => r.advise_willneed(),
        }
    }

    pub(crate) fn advise_random(&self) {
        match self {
            Self::U32(r) => r.advise_random(),
            Self::U64(r) => r.advise_random(),
        }
    }

    pub(crate) fn prefault(&self) {
        match self {
            Self::U32(r) => {
                crate::region::prefault(r);
            }
            Self::U64(r) => {
                crate::region::prefault(r);
            }
        }
    }

    #[must_use]
    pub(crate) fn is_monotonic(&self) -> bool {
        match self {
            Self::U32(r) => r.windows(2).all(|w| w[0] <= w[1]),
            Self::U64(r) => r.windows(2).all(|w| w[0] <= w[1]),
        }
    }

    #[must_use]
    pub(crate) fn as_section_bytes(&self) -> (&[u8], u32, u64) {
        match self {
            Self::U32(r) => (crate::region::as_bytes(r), 4, r.len() as u64),
            Self::U64(r) => (crate::region::as_bytes(r), 8, r.len() as u64),
        }
    }
}

/// Underlying CSR topology storage: uncompressed flat arrays or StreamVByte-4 compressed rows.
#[derive(Debug)]
pub(crate) enum CsrStorage {
    Flat { off: CsrOff, adj: Region<NodeId>, etype: Region<u8> },
    Compressed { byte_off: CsrOff, data: Region<u8>, arc_off: Option<CsrOff>, arc_count: usize },
}

/// Immutable CSR graph + per-node metadata and weight tables.
#[derive(Debug)]
pub struct Graph {
    csr: CsrStorage,
    /// Optional per-arc explicit weight (`f32`). Empty when weights come purely from the schema.
    arc_weights: Region<f32>,
    /// Optional CSR-aligned per-arc Unix timestamp (`i64`, `i64::MIN` sentinel when missing).
    arc_timestamps: Region<i64>,
    /// Optional CSR-aligned per-arc numeric amount (`f64`, `f64::NAN` sentinel when missing).
    arc_amounts: Region<f64>,
    /// Optional explicit node degree (`u32`). Empty when identical to CSR degree (`off[u+1] - off[u]`).
    degree: Region<u32>,
    /// Node label index (`LabelId`).
    label: Region<u8>,
    /// Optional precomputed `alpha * ln(1 + degree)` for penalized labels (`0.0` otherwise).
    /// May be empty (`elem_len == 0`), in which case penalties are computed on the fly when `alpha > 0.0`.
    penalty: Region<f32>,
    /// 256-bit mask of penalized [`LabelId`]s from the schema (for on-the-fly penalty computation).
    penalized_label_mask: [u64; 4],
    /// Optional node-aligned hot category/jurisdiction code (`u32`, `0` = unset).
    node_hot_codes: Region<u32>,
    /// Optional node-aligned hot risk/relevance score (`f32`, `f32::NAN` = unset).
    node_hot_scores: Region<f32>,
    /// Optional extensible `RGRAPH01` named typed hot columns (node-aligned or CSR-arc-aligned).
    named_hot_cols: Vec<NamedHotCol>,
    /// Cached base weights indexed by `etype` (`0..64`) for forward and reverse arcs.
    fwd_base: [f64; MAX_EDGE_TYPES],
    rev_base: [f64; MAX_EDGE_TYPES],
    /// Precomputed effective base weights `[usize::from(is_fwd)][etype] = base + (etype + 1) * tie_break_eps`.
    eff_base: [[f64; MAX_EDGE_TYPES]; 2],
    /// Bitmask of edge types declared `directed = true` in the schema.
    directed_mask: u64,
    /// Schema degree-penalty coefficient `alpha`.
    degree_penalty_alpha: f64,
    /// Bitmask of edge types with [`EndpointPenalty::Target`].
    endpoint_pen_target_mask: u64,
    /// Bitmask of edge types with [`EndpointPenalty::Both`].
    endpoint_pen_both_mask: u64,
    /// Union of `endpoint_pen_target_mask | endpoint_pen_both_mask`.
    endpoint_pen_any_mask: u64,
    /// Precomputed `(alpha * ln(1 + d)) as f32` LUT for degrees `0..4096`.
    penalty_lut: Box<[f32; 4096]>,
    /// Schema tie-break increment `eps`.
    tie_break_eps: f64,
    /// True when `degree_penalty_alpha > 0.0` and at least one label or edge type is penalized.
    has_penalties: bool,
    /// Whether forward and reverse weights are identical for all edge types (explicit per-edge
    /// weights stored by `build_csr` are written symmetrically onto both paired CSR arcs).
    symmetric_weights: bool,
    /// Smallest finite explicit per-arc weight (`f64::INFINITY` when `arc_weights` is empty).
    min_explicit_weight: f64,
    /// Number of edge types registered in the schema (`<= 64`).
    edge_type_count: u8,
    /// `true` when every node's CSR slice `(etype[a], adj[a])` is sorted in ascending order.
    sorted_csr: bool,
}

/// Compiled per-hop mass-context-node rules derived from a [`Profile`].
#[derive(Debug, Clone, PartialEq)]
pub struct HopRules {
    pub exempt_endpoints: bool,
    /// Degree limit per edge type (`u32::MAX` when no limit applies).
    pub limit: [u32; MAX_EDGE_TYPES],
    /// Bitmask of edge types that have a finite mass-node limit.
    pub limited_mask: u64,
    /// Smallest finite limit across all edge types (`u32::MAX` if none).
    pub min_limit: u32,
}

impl HopRules {
    #[must_use]
    pub fn from_profile(profile: &Profile) -> Self {
        let mut limit = [u32::MAX; MAX_EDGE_TYPES];
        let mut limited_mask = 0u64;
        let mut min_limit = u32::MAX;
        for (&et, &lim) in &profile.mass_limits {
            if (et as usize) < MAX_EDGE_TYPES && lim != u32::MAX {
                limit[et as usize] = lim;
                limited_mask |= 1u64 << et;
                min_limit = min_limit.min(lim);
            }
        }
        Self { exempt_endpoints: profile.exempt_endpoints, limit, limited_mask, min_limit }
    }

    /// True if no edge type has a mass-node limit.
    #[must_use]
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.limited_mask == 0
    }

    /// Bitmask of edge types whose stored-reverse arcs leaving `u` (where `u` is the stored
    /// target) are blocked by `mass_limits` given `u`'s degree and endpoint exemption.
    #[must_use]
    #[inline]
    pub(crate) fn rev_blocked_mask(&self, u_deg: u32, u_exempt: bool) -> u64 {
        if u_exempt || u_deg <= self.min_limit {
            return 0;
        }
        let mut blocked = 0u64;
        let mut m = self.limited_mask;
        while m != 0 {
            let t = m.trailing_zeros() as usize;
            m &= m - 1;
            if u_deg > self.limit[t] {
                blocked |= 1u64 << t;
            }
        }
        blocked
    }
}

/// Default label bitmask allowing all 256 possible [`LabelId`] values (`0..=255`).
pub const ALL_LABELS: [u64; 4] = [u64::MAX; 4];

/// Lightweight query view over a [`Graph`]: edge-type mask, label mask, hub cap, direction, and hop filters.
///
/// Keeping query parameters in `View` (rather than mutating [`Graph`]) allows one resident
/// `mmap` graph to serve concurrent queries with completely different profiles and filters.
#[derive(Debug, Clone, Copy)]
pub struct View<'a, F: HopFilter = NoopHopFilter> {
    g: &'a Graph,
    allowed_types: u64,
    allowed_labels: [u64; 4],
    hub_threshold: u32,
    direction: Direction,
    rules: Option<&'a HopRules>,
    delta: Option<&'a DeltaOverlay>,
    filter: F,
}

impl Graph {
    /// Assemble a graph from owned vectors and a [`Schema`].
    #[must_use]
    pub fn new(
        schema: &Schema,
        off: Vec<ArcId>,
        adj: Vec<NodeId>,
        etype: Vec<u8>,
        arc_weights: Vec<f32>,
        degree: Vec<u32>,
        label: Vec<u8>,
    ) -> Self {
        let csr_off = CsrOff::from_u64_vec(off);
        let penalty = if schema.degree_penalty_alpha <= 0.0 || !schema.labels.iter().any(|l| l.penalized) {
            Vec::new()
        } else if degree.is_empty() {
            Self::compute_penalties_from_off(schema, &csr_off, &label)
        } else {
            Self::compute_penalties(schema, &degree, &label)
        };
        Self::from_csr_parts(
            schema,
            csr_off,
            adj.into(),
            etype.into(),
            arc_weights.into(),
            degree.into(),
            label.into(),
            penalty.into(),
            false,
        )
    }

    /// Zero-copy constructor assembling a [`Graph`] directly from externally memory-mapped or
    /// owned `u32`-offset CSR [`Region`]s.
    ///
    /// Validates array lengths, offset bounds, and schema edge-type limits so corrupted external
    /// containers return [`std::io::ErrorKind::InvalidData`] instead of panicking.
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::InvalidData` if CSR dimensions, offsets, adjacency IDs, edge types,
    /// or penalties violate graph invariants.
    #[expect(
        clippy::too_many_arguments,
        reason = "internal call passes explicit algorithmic parameters without wrapper allocation"
    )]
    pub fn from_u32_regions(
        schema: &Schema,
        off: Region<u32>,
        adj: Region<NodeId>,
        etype: Region<u8>,
        degree: Region<u32>,
        label: Region<u8>,
        penalty: Region<f32>,
        sorted_csr: bool,
    ) -> std::io::Result<Self> {
        let bad = |msg: &str| std::io::Error::new(std::io::ErrorKind::InvalidData, msg.to_string());
        if off.is_empty() {
            return Err(bad("CSR offsets must have at least 1 element"));
        }
        let n = off.len() - 1;
        if n >= NodeId::MAX as usize {
            return Err(bad("CSR node count exceeds NodeId::MAX - 1"));
        }
        if off[0] != 0 {
            return Err(bad("CSR off[0] must be 0"));
        }
        if adj.len() != etype.len() {
            return Err(bad("adj and etype must have identical length"));
        }
        if off[n] as usize != adj.len() {
            return Err(bad("CSR off[node_count] must equal arc count"));
        }
        if !degree.is_empty() && degree.len() != n {
            return Err(bad("degree must be empty or cover every node"));
        }
        if label.len() != n {
            return Err(bad("label must cover every node"));
        }
        if !penalty.is_empty() && penalty.len() != n {
            return Err(bad("penalty must be empty or cover every node"));
        }
        if schema.edge_types.len() > MAX_EDGE_TYPES {
            return Err(bad("schema exceeds MAX_EDGE_TYPES"));
        }
        let mut valid_et_mask = 0u64;
        for e in &schema.edge_types {
            if (e.id as usize) >= MAX_EDGE_TYPES {
                return Err(bad("schema edge type id exceeds MAX_EDGE_TYPES"));
            }
            valid_et_mask |= 1u64 << e.id;
        }
        if !off.windows(2).all(|w| w[0] <= w[1]) {
            return Err(bad("CSR offsets must be non-decreasing"));
        }
        if penalty.iter().any(|&p| !p.is_finite() || p < 0.0) {
            return Err(bad("penalty values must be finite and non-negative"));
        }
        let n_u32 = NodeId::try_from(n).map_err(|_| bad("CSR node count exceeds NodeId::MAX - 1"))?;
        let check_slice = |adj_s: &[NodeId], et_s: &[u8]| -> bool {
            adj_s.iter().zip(et_s.iter()).all(|(&v, &code)| {
                v < n_u32 && (code & 0x40) == 0 && (valid_et_mask & (1u64 << (code & TYPE_MASK))) != 0
            })
        };
        #[cfg(not(target_family = "wasm"))]
        let arcs_ok = if adj.len() >= 1_000_000 {
            let threads = std::thread::available_parallelism().map_or(2, std::num::NonZeroUsize::get).min(8);
            let chunk = adj.len().div_ceil(threads);
            let adj_ref: &[NodeId] = &adj;
            let et_ref: &[u8] = &etype;
            std::thread::scope(|s| {
                let handles: Vec<_> = adj_ref
                    .chunks(chunk)
                    .zip(et_ref.chunks(chunk))
                    .map(|(a, e)| s.spawn(move || check_slice(a, e)))
                    .collect();
                handles.into_iter().all(|h| h.join().unwrap_or(false))
            })
        } else {
            check_slice(&adj, &etype)
        };
        #[cfg(target_family = "wasm")]
        let arcs_ok = check_slice(&adj, &etype);
        if !arcs_ok {
            return Err(bad("CSR adj/etype contains out-of-bounds target or undefined edge type"));
        }
        Ok(Self::from_csr_parts(
            schema,
            CsrOff::U32(off),
            adj,
            etype,
            Region::default(),
            degree,
            label,
            penalty,
            sorted_csr,
        ))
    }

    /// Assemble a graph from adaptive [`CsrOff`] and heap or memory-mapped [`Region`]s.
    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
    )]
    pub(crate) fn from_csr_parts(
        schema: &Schema,
        off: CsrOff,
        adj: Region<NodeId>,
        etype: Region<u8>,
        arc_weights: Region<f32>,
        degree: Region<u32>,
        label: Region<u8>,
        penalty: Region<f32>,
        sorted_csr: bool,
    ) -> Self {
        Self::from_csr_parts_with_hot_cols(
            schema,
            off,
            adj,
            etype,
            arc_weights,
            Region::default(),
            Region::default(),
            degree,
            label,
            penalty,
            Region::default(),
            Region::default(),
            sorted_csr,
        )
    }

    /// Assemble a graph from adaptive [`CsrOff`] and heap or memory-mapped [`Region`]s,
    /// including optional CSR-aligned and node-aligned hot columns.
    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
    )]
    pub(crate) fn from_csr_parts_with_hot_cols(
        schema: &Schema,
        off: CsrOff,
        adj: Region<NodeId>,
        etype: Region<u8>,
        arc_weights: Region<f32>,
        arc_timestamps: Region<i64>,
        arc_amounts: Region<f64>,
        degree: Region<u32>,
        label: Region<u8>,
        penalty: Region<f32>,
        node_hot_codes: Region<u32>,
        node_hot_scores: Region<f32>,
        sorted_csr: bool,
    ) -> Self {
        Self::from_storage_parts(
            schema,
            CsrStorage::Flat { off, adj, etype },
            arc_weights,
            arc_timestamps,
            arc_amounts,
            degree,
            label,
            penalty,
            node_hot_codes,
            node_hot_scores,
            sorted_csr,
            None,
        )
    }

    /// Assemble a graph from [`CsrStorage`] (`Flat` or `Compressed`), optional hot columns,
    /// and an optional `precomputed_min_explicit_weight` (skipping the `arc_weights` scan on
    /// trusted `VerifyMode::HeaderOnly` loads).
    #[must_use]
    #[expect(
        clippy::too_many_lines,
        reason = "multi-step routine kept inline for sequential readability and performance"
    )]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
    )]
    pub(crate) fn from_storage_parts(
        schema: &Schema,
        csr: CsrStorage,
        arc_weights: Region<f32>,
        arc_timestamps: Region<i64>,
        arc_amounts: Region<f64>,
        degree: Region<u32>,
        label: Region<u8>,
        penalty: Region<f32>,
        node_hot_codes: Region<u32>,
        node_hot_scores: Region<f32>,
        sorted_csr: bool,
        precomputed_min_explicit_weight: Option<f64>,
    ) -> Self {
        let (n, total_arcs) = match &csr {
            CsrStorage::Flat { off, adj, etype } => {
                assert!(!off.is_empty(), "CSR offsets must have at least 1 element");
                let n = off.len() - 1;
                assert_eq!(adj.len(), etype.len(), "adj and etype must be parallel");
                assert_eq!(off.get(n), adj.len() as u64, "off[n] must equal arc count");
                (n, adj.len())
            }
            CsrStorage::Compressed { byte_off, data, arc_off, arc_count } => {
                assert!(!byte_off.is_empty(), "compressed CSR byte offsets must have at least 1 element");
                let n = byte_off.len() - 1;
                assert_eq!(byte_off.get(n), data.len() as u64, "byte_off[n] must equal comp_data len");
                if let Some(ao) = arc_off {
                    assert_eq!(ao.len(), n + 1, "arc_off must have length node_count + 1");
                    assert_eq!(ao.get(n), *arc_count as u64, "arc_off[n] must equal arc_count");
                }
                (n, *arc_count)
            }
        };
        assert!(
            arc_weights.is_empty() || arc_weights.len() == total_arcs,
            "arc_weights must be empty or parallel to arcs"
        );
        assert!(
            arc_timestamps.is_empty() || arc_timestamps.len() == total_arcs,
            "arc_timestamps must be empty or parallel to arcs"
        );
        assert!(
            arc_amounts.is_empty() || arc_amounts.len() == total_arcs,
            "arc_amounts must be empty or parallel to arcs"
        );
        assert!(degree.is_empty() || degree.len() == n, "degree must be empty or cover every node");
        assert_eq!(label.len(), n, "label must cover every node");
        assert!(penalty.is_empty() || penalty.len() == n, "penalty must be empty or cover every node");
        assert!(
            node_hot_codes.is_empty() || node_hot_codes.len() == n,
            "node_hot_codes must be empty or cover every node"
        );
        assert!(
            node_hot_scores.is_empty() || node_hot_scores.len() == n,
            "node_hot_scores must be empty or cover every node"
        );

        let mut fwd_base = [1.0f64; MAX_EDGE_TYPES];
        let mut rev_base = [1.0f64; MAX_EDGE_TYPES];
        let mut eff_base = [[1.0f64; MAX_EDGE_TYPES]; 2];
        let mut directed_mask = 0u64;
        let mut endpoint_pen_target_mask = 0u64;
        let mut endpoint_pen_both_mask = 0u64;
        let mut penalized_label_mask = [0u64; 4];
        for l in &schema.labels {
            if l.penalized {
                penalized_label_mask[(l.id >> 6) as usize] |= 1u64 << (l.id & 63);
            }
        }
        let [rev_eff, fwd_eff] = &mut eff_base;
        for (t, (rev_slot, fwd_slot)) in rev_eff.iter_mut().zip(fwd_eff.iter_mut()).enumerate() {
            let eps = (f64::from(u8::try_from(t).unwrap_or(0)) + 1.0) * schema.tie_break_eps;
            *rev_slot = 1.0 + eps;
            *fwd_slot = 1.0 + eps;
        }
        for e in &schema.edge_types {
            assert!((e.id as usize) < MAX_EDGE_TYPES, "edge type id {} exceeds limit {}", e.id, MAX_EDGE_TYPES);
            let idx = e.id as usize;
            let rb = e.reverse_weight.unwrap_or(e.base_weight);
            let eps = (f64::from(e.id) + 1.0) * schema.tie_break_eps;
            fwd_base[idx] = e.base_weight;
            rev_base[idx] = rb;
            eff_base[0][idx] = rb + eps;
            eff_base[1][idx] = e.base_weight + eps;
            if e.directed {
                directed_mask |= 1u64 << e.id;
            }
            match e.endpoint_penalty {
                EndpointPenalty::LabelDefault => {}
                EndpointPenalty::Target => endpoint_pen_target_mask |= 1u64 << e.id,
                EndpointPenalty::Both => endpoint_pen_both_mask |= 1u64 << e.id,
            }
        }
        let endpoint_pen_any_mask = endpoint_pen_target_mask | endpoint_pen_both_mask;
        let mut penalty_lut = Box::new([0.0f32; 4096]);
        if schema.degree_penalty_alpha > 0.0 {
            for (d, slot) in penalty_lut.iter_mut().enumerate() {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "degree penalty LUT intentionally stores f32 values to stay L1-resident"
                )]
                let pen = (schema.degree_penalty_alpha * (1.0 + f64::from(u16::try_from(d).unwrap_or(0))).ln()) as f32;
                *slot = pen;
            }
        }

        let min_explicit_weight = if let Some(pre) = precomputed_min_explicit_weight {
            pre
        } else if arc_weights.is_empty() {
            f64::INFINITY
        } else {
            #[cfg(not(target_family = "wasm"))]
            if arc_weights.len() >= 1_000_000 {
                let slice: &[f32] = &arc_weights;
                let threads = std::thread::available_parallelism().map_or(2, std::num::NonZeroUsize::get).min(8);
                let chunk = slice.len().div_ceil(threads);
                std::thread::scope(|s| {
                    let handles: Vec<_> = slice
                        .chunks(chunk)
                        .map(|c| {
                            s.spawn(move || {
                                c.iter()
                                    .copied()
                                    .filter(|w| w.is_finite() && *w > 0.0)
                                    .map(f64::from)
                                    .fold(f64::INFINITY, f64::min)
                            })
                        })
                        .collect();
                    handles.into_iter().map(|h| h.join().unwrap_or(f64::INFINITY)).fold(f64::INFINITY, f64::min)
                })
            } else {
                arc_weights
                    .iter()
                    .copied()
                    .filter(|w| w.is_finite() && *w > 0.0)
                    .map(f64::from)
                    .fold(f64::INFINITY, f64::min)
            }
            #[cfg(target_family = "wasm")]
            {
                arc_weights
                    .iter()
                    .copied()
                    .filter(|w| w.is_finite() && *w > 0.0)
                    .map(f64::from)
                    .fold(f64::INFINITY, f64::min)
            }
        };

        let has_penalties = schema.degree_penalty_alpha > 0.0
            && (schema.labels.iter().any(|l| l.penalized) || endpoint_pen_any_mask != 0);

        Self {
            csr,
            arc_weights,
            arc_timestamps,
            arc_amounts,
            degree,
            label,
            penalty,
            penalized_label_mask,
            node_hot_codes,
            node_hot_scores,
            named_hot_cols: Vec::new(),
            fwd_base,
            rev_base,
            eff_base,
            directed_mask,
            degree_penalty_alpha: schema.degree_penalty_alpha,
            endpoint_pen_target_mask,
            endpoint_pen_both_mask,
            endpoint_pen_any_mask,
            penalty_lut,
            tie_break_eps: schema.tie_break_eps,
            has_penalties,
            symmetric_weights: schema.is_symmetric(),
            min_explicit_weight,
            edge_type_count: u8::try_from(schema.edge_types.len()).unwrap_or(64),
            sorted_csr,
        }
    }

    fn compute_penalties_from_off(schema: &Schema, off: &CsrOff, label: &[u8]) -> Vec<f32> {
        let alpha = schema.degree_penalty_alpha;
        let n = label.len();
        if alpha <= 0.0 || !schema.labels.iter().any(|l| l.penalized) {
            return Vec::new();
        }
        #[expect(clippy::cast_possible_truncation, reason = "graph node count fits in NodeId (u32)")]
        let n_u32 = n as NodeId;
        (0..n_u32)
            .map(|u| {
                if schema.label_is_penalized(label[u as usize]) { Self::penalty_of(alpha, off.degree(u)) } else { 0.0 }
            })
            .collect()
    }

    /// Precompute `alpha * ln(1 + degree)` for penalized node labels.
    #[must_use]
    pub fn compute_penalties(schema: &Schema, degree: &[u32], label: &[u8]) -> Vec<f32> {
        let alpha = schema.degree_penalty_alpha;
        if alpha <= 0.0 {
            return vec![0.0; degree.len()];
        }
        degree
            .iter()
            .zip(label)
            .map(|(&d, &l)| if schema.label_is_penalized(l) { Self::penalty_of(alpha, d) } else { 0.0 })
            .collect()
    }

    /// Logarithmic degree penalty stored as `f32`, accelerated by a 65,536-entry `ln(1 + d)` LUT.
    #[must_use]
    #[inline]
    #[expect(clippy::cast_possible_truncation, reason = "RGRAPH01 stores node degree penalties as f32")]
    pub fn penalty_of(alpha: f64, degree: u32) -> f32 {
        (alpha * Self::ln1p_fast(degree)) as f32
    }

    #[inline]
    fn ln1p_fast(degree: u32) -> f64 {
        const LUT_LEN: u32 = 65_536;
        static LUT: std::sync::OnceLock<Box<[f64]>> = std::sync::OnceLock::new();
        if degree < LUT_LEN {
            let lut = LUT
                .get_or_init(|| (0..LUT_LEN).map(|d| (1.0 + f64::from(d)).ln()).collect::<Vec<_>>().into_boxed_slice());
            lut[degree as usize]
        } else {
            (1.0 + f64::from(degree)).ln()
        }
    }

    /// Create an unfiltered view over the graph.
    #[must_use]
    pub fn view(&self, allowed_types: u64, hub_threshold: u32, direction: Direction) -> View<'_, NoopHopFilter> {
        View {
            g: self,
            allowed_types,
            allowed_labels: ALL_LABELS,
            hub_threshold,
            direction,
            rules: None,
            delta: None,
            filter: NoopHopFilter,
        }
    }

    /// Create a view matching a [`Profile`]'s edge mask, hub threshold, and direction.
    #[must_use]
    pub fn view_for(&self, profile: &Profile) -> View<'_, NoopHopFilter> {
        self.view(profile.allowed_types, profile.hub_threshold, profile.direction)
    }

    /// Touch every page of hot CSR arrays sequentially (in parallel across arrays) before serving queries.
    pub fn prefault(&self) {
        match &self.csr {
            CsrStorage::Flat { off, adj, etype } => {
                off.advise_willneed();
                adj.advise_willneed();
                etype.advise_willneed();
            }
            CsrStorage::Compressed { byte_off, data, arc_off, .. } => {
                byte_off.advise_willneed();
                data.advise_willneed();
                if let Some(ao) = arc_off {
                    ao.advise_willneed();
                }
            }
        }
        self.arc_weights.advise_willneed();
        self.arc_timestamps.advise_willneed();
        self.arc_amounts.advise_willneed();
        self.degree.advise_willneed();
        self.label.advise_willneed();
        self.penalty.advise_willneed();
        self.node_hot_codes.advise_willneed();
        self.node_hot_scores.advise_willneed();
        for col in &self.named_hot_cols {
            col.data.advise_willneed();
        }
        #[cfg(not(target_family = "wasm"))]
        std::thread::scope(|s| {
            s.spawn(|| match &self.csr {
                CsrStorage::Flat { off, .. } => off.prefault(),
                CsrStorage::Compressed { byte_off, arc_off, .. } => {
                    byte_off.prefault();
                    if let Some(ao) = arc_off {
                        ao.prefault();
                    }
                }
            });
            s.spawn(|| match &self.csr {
                CsrStorage::Flat { adj, .. } => {
                    crate::region::prefault(adj);
                }
                CsrStorage::Compressed { data, .. } => {
                    crate::region::prefault(data);
                }
            });
            s.spawn(|| {
                if let CsrStorage::Flat { etype, .. } = &self.csr {
                    crate::region::prefault(etype);
                }
                crate::region::prefault(&self.arc_weights);
                crate::region::prefault(&self.arc_timestamps);
                crate::region::prefault(&self.arc_amounts);
            });
            s.spawn(|| {
                crate::region::prefault(&self.degree);
                crate::region::prefault(&self.label);
                crate::region::prefault(&self.penalty);
                crate::region::prefault(&self.node_hot_codes);
                crate::region::prefault(&self.node_hot_scores);
                for col in &self.named_hot_cols {
                    col.data.prefault();
                }
            });
        });
        #[cfg(target_family = "wasm")]
        {
            match &self.csr {
                CsrStorage::Flat { off, adj, etype } => {
                    off.prefault();
                    crate::region::prefault(adj);
                    crate::region::prefault(etype);
                }
                CsrStorage::Compressed { byte_off, data, arc_off, .. } => {
                    byte_off.prefault();
                    if let Some(ao) = arc_off {
                        ao.prefault();
                    }
                    crate::region::prefault(data);
                }
            }
            crate::region::prefault(&self.arc_weights);
            crate::region::prefault(&self.arc_timestamps);
            crate::region::prefault(&self.arc_amounts);
            crate::region::prefault(&self.degree);
            crate::region::prefault(&self.label);
            crate::region::prefault(&self.penalty);
            crate::region::prefault(&self.node_hot_codes);
            crate::region::prefault(&self.node_hot_scores);
            for col in &self.named_hot_cols {
                col.data.prefault();
            }
        }
    }

    /// Advise the OS kernel (`MADV_RANDOM`) on large CSR edge/arc payload sections so NVMe-backed
    /// hybrid deployments avoid wasteful sequential readahead amplification.
    pub fn advise_random_csr(&self) {
        match &self.csr {
            CsrStorage::Flat { adj, etype, .. } => {
                adj.advise_random();
                etype.advise_random();
            }
            CsrStorage::Compressed { data, .. } => {
                data.advise_random();
            }
        }
        self.arc_weights.advise_random();
        self.arc_timestamps.advise_random();
        self.arc_amounts.advise_random();
        for col in &self.named_hot_cols {
            if col.scope == HotColScope::Arc {
                col.data.advise_random();
            }
        }
    }

    /// Prefault compact per-node metadata arrays (`csr.off`/`byte_off`, `label`, `degree`, `penalty`,
    /// and node-scoped hot columns) without touching large CSR adjacency payloads.
    pub fn prefault_node_arrays(&self) {
        match &self.csr {
            CsrStorage::Flat { off, .. } => {
                off.advise_willneed();
                off.prefault();
            }
            CsrStorage::Compressed { byte_off, arc_off, .. } => {
                byte_off.advise_willneed();
                byte_off.prefault();
                if let Some(ao) = arc_off {
                    ao.advise_willneed();
                    ao.prefault();
                }
            }
        }
        self.degree.advise_willneed();
        self.label.advise_willneed();
        self.penalty.advise_willneed();
        self.node_hot_codes.advise_willneed();
        self.node_hot_scores.advise_willneed();
        crate::region::prefault(&self.degree);
        crate::region::prefault(&self.label);
        crate::region::prefault(&self.penalty);
        crate::region::prefault(&self.node_hot_codes);
        crate::region::prefault(&self.node_hot_scores);
        for col in &self.named_hot_cols {
            if col.scope == HotColScope::Node {
                col.data.advise_willneed();
                col.data.prefault();
            }
        }
    }

    /// Advise `MADV_RANDOM` on per-node arrays (used by `warm_hybrid` when not pinning node arrays).
    pub(crate) fn advise_random_node_arrays(&self) {
        match &self.csr {
            CsrStorage::Flat { off, .. } => off.advise_random(),
            CsrStorage::Compressed { byte_off, arc_off, .. } => {
                byte_off.advise_random();
                if let Some(ao) = arc_off {
                    ao.advise_random();
                }
            }
        }
        self.degree.advise_random();
        self.label.advise_random();
        self.penalty.advise_random();
        self.node_hot_codes.advise_random();
        self.node_hot_scores.advise_random();
        for col in &self.named_hot_cols {
            if col.scope == HotColScope::Node {
                col.data.advise_random();
            }
        }
    }

    #[must_use]
    #[inline]
    pub fn node_count(&self) -> usize {
        match &self.csr {
            CsrStorage::Flat { off, .. } => off.len() - 1,
            CsrStorage::Compressed { byte_off, .. } => byte_off.len() - 1,
        }
    }

    #[must_use]
    #[inline]
    pub fn arc_count(&self) -> usize {
        match &self.csr {
            CsrStorage::Flat { adj, .. } => adj.len(),
            CsrStorage::Compressed { arc_count, .. } => *arc_count,
        }
    }

    /// Returns `true` when this graph is backed by StreamVByte-4 compressed CSR rows.
    #[must_use]
    #[inline]
    pub fn is_compressed_csr(&self) -> bool {
        matches!(self.csr, CsrStorage::Compressed { .. })
    }

    #[must_use]
    #[inline]
    pub fn edge_type_count(&self) -> usize {
        self.edge_type_count as usize
    }

    /// Returns `true` when every node's CSR adjacency row is sorted by `(etype_code, adj)`.
    #[must_use]
    #[inline]
    pub fn is_sorted_csr(&self) -> bool {
        self.sorted_csr
    }

    #[cfg(test)]
    pub(crate) fn set_sorted_csr_for_test(&mut self, sorted: bool) {
        self.sorted_csr = sorted;
    }

    #[must_use]
    #[inline]
    pub fn has_explicit_weights(&self) -> bool {
        !self.arc_weights.is_empty()
    }

    #[must_use]
    #[inline]
    pub fn min_explicit_weight(&self) -> f64 {
        self.min_explicit_weight
    }

    #[must_use]
    #[inline]
    pub fn is_symmetric_weights(&self) -> bool {
        self.symmetric_weights
    }

    #[must_use]
    #[inline]
    pub fn penalty_alpha(&self) -> f64 {
        self.degree_penalty_alpha
    }

    #[must_use]
    #[inline]
    pub fn endpoint_pen_target_mask(&self) -> u64 {
        self.endpoint_pen_target_mask
    }

    #[must_use]
    #[inline]
    pub fn endpoint_pen_both_mask(&self) -> u64 {
        self.endpoint_pen_both_mask
    }

    #[must_use]
    #[inline]
    pub fn endpoint_pen_any_mask(&self) -> u64 {
        self.endpoint_pen_any_mask
    }

    /// Compute logarithmic degree penalty `(alpha * ln(1 + deg)) as f32` via L1-resident LUT.
    #[must_use]
    #[inline]
    pub fn penalty_of_degree(&self, deg: u32) -> f32 {
        if (deg as usize) < 4096 {
            self.penalty_lut[deg as usize]
        } else {
            #[expect(clippy::cast_possible_truncation, reason = "degree penalties are stored and returned as f32")]
            let pen = (self.degree_penalty_alpha * (1.0 + f64::from(deg)).ln()) as f32;
            pen
        }
    }

    #[must_use]
    #[inline]
    pub(crate) fn business_penalty_of(&self, u: NodeId) -> f32 {
        let p = self.penalty(u);
        if p > 0.0 { p } else { self.penalty_of_degree(self.degree(u)) }
    }

    /// Endpoint-penalty-aware hop penalty for a stored arc at `u` pointing to `v` of type `t`.
    ///
    /// `is_fwd_from_u == true` always means `v` is the stored target; `false` always means `u`
    /// is the stored target (works identically for forward and reverse traversal).
    #[must_use]
    #[inline]
    pub(crate) fn hop_penalty(
        &self,
        u: NodeId,
        v: NodeId,
        t: usize,
        is_fwd_from_u: bool,
        u_pen: f32,
        u_biz_pen: f32,
    ) -> f32 {
        let _ = u;
        let v_pen = self.penalty(v);
        let mut pen = u_pen.max(v_pen);
        let bit = 1u64 << t;
        if (self.endpoint_pen_any_mask & bit) != 0 {
            if (self.endpoint_pen_both_mask & bit) != 0 {
                if u_pen <= 0.0 {
                    pen = pen.max(u_biz_pen);
                }
                if v_pen <= 0.0 {
                    pen = pen.max(self.penalty_of_degree(self.degree(v)));
                }
            } else if is_fwd_from_u {
                if v_pen <= 0.0 {
                    pen = pen.max(self.penalty_of_degree(self.degree(v)));
                }
            } else if u_pen <= 0.0 {
                pen = pen.max(u_biz_pen);
            }
        }
        pen
    }

    #[must_use]
    #[inline]
    pub fn tie_break_eps(&self) -> f64 {
        self.tie_break_eps
    }

    #[must_use]
    pub fn array_bytes(&self) -> usize {
        let csr_bytes = match &self.csr {
            CsrStorage::Flat { off, adj, etype } => off.byte_len() + adj.byte_len() + etype.byte_len(),
            CsrStorage::Compressed { byte_off, data, arc_off, .. } => {
                byte_off.byte_len() + data.byte_len() + arc_off.as_ref().map_or(0, CsrOff::byte_len)
            }
        };
        csr_bytes
            + self.arc_weights.byte_len()
            + self.arc_timestamps.byte_len()
            + self.arc_amounts.byte_len()
            + self.degree.byte_len()
            + self.label.byte_len()
            + self.penalty.byte_len()
            + self.node_hot_codes.byte_len()
            + self.node_hot_scores.byte_len()
            + self.named_hot_cols.iter().map(|c| c.data.byte_len()).sum::<usize>()
    }

    #[must_use]
    pub fn owned_bytes(&self) -> usize {
        let csr_bytes = match &self.csr {
            CsrStorage::Flat { off, adj, etype } => off.owned_bytes() + adj.owned_bytes() + etype.owned_bytes(),
            CsrStorage::Compressed { byte_off, data, arc_off, .. } => {
                byte_off.owned_bytes() + data.owned_bytes() + arc_off.as_ref().map_or(0, CsrOff::owned_bytes)
            }
        };
        csr_bytes
            + self.arc_weights.owned_bytes()
            + self.arc_timestamps.owned_bytes()
            + self.arc_amounts.owned_bytes()
            + self.degree.owned_bytes()
            + self.label.owned_bytes()
            + self.penalty.owned_bytes()
            + self.node_hot_codes.owned_bytes()
            + self.node_hot_scores.owned_bytes()
            + self.named_hot_cols.iter().map(|c| c.data.owned_bytes()).sum::<usize>()
    }

    #[must_use]
    #[inline]
    pub fn arcs(&self, u: NodeId) -> std::ops::Range<usize> {
        match &self.csr {
            CsrStorage::Flat { off, .. } | CsrStorage::Compressed { arc_off: Some(off), .. } => off.arcs(u),
            CsrStorage::Compressed { arc_off: None, .. } => 0..0,
        }
    }

    /// Number of stored CSR arcs in `u`'s adjacency row in `O(1)` for both flat and compressed CSR.
    #[must_use]
    #[inline]
    pub(crate) fn row_arc_count(&self, u: NodeId) -> usize {
        match &self.csr {
            CsrStorage::Flat { off, .. } | CsrStorage::Compressed { arc_off: Some(off), .. } => off.degree(u) as usize,
            CsrStorage::Compressed { arc_off: None, .. } => {
                if self.degree.is_empty() {
                    0
                } else {
                    self.degree[u as usize] as usize
                }
            }
        }
    }

    /// Return the sub-range of `u`'s CSR arcs matching `etype_code` via `O(log deg)` binary search.
    ///
    /// When [`Graph::is_sorted_csr`] is `true`, the returned range contains *only* arcs with
    /// `etype[arc] == etype_code`, ordered by ascending target [`NodeId`]. For legacy unsorted
    /// snapshots (`is_sorted_csr() == false`), returns the full [`Graph::arcs`] range.
    #[must_use]
    #[inline]
    pub fn arcs_of_code(&self, u: NodeId, etype_code: u8) -> std::ops::Range<usize> {
        match &self.csr {
            CsrStorage::Flat { off, etype, .. } => {
                let range = off.arcs(u);
                if !self.sorted_csr {
                    return range;
                }
                let slice = &etype[range.clone()];
                let lo = slice.partition_point(|&c| c < etype_code);
                let hi = lo + slice[lo..].partition_point(|&c| c == etype_code);
                (range.start + lo)..(range.start + hi)
            }
            CsrStorage::Compressed { byte_off, data, arc_off, .. } => {
                let r = byte_off.arcs(u);
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "CSR arc offsets are validated <= usize::MAX at snapshot load"
                )]
                let arc_base = arc_off.as_ref().map_or(0, |ao| ao.get(u as usize) as usize);
                for run in RowRuns::new(&data[r]) {
                    if run.code == etype_code {
                        let start = arc_base + run.arc_offset;
                        return start..(start + run.run_len);
                    }
                    if run.code > etype_code {
                        break;
                    }
                }
                0..0
            }
        }
    }

    /// Target node of flat-CSR `arc`, or `None` on compressed CSR or out-of-bounds `arc`.
    #[must_use]
    #[inline]
    pub fn arc_target(&self, arc: usize) -> Option<NodeId> {
        match &self.csr {
            CsrStorage::Flat { adj, .. } => adj.get(arc).copied(),
            CsrStorage::Compressed { .. } => None,
        }
    }

    /// Edge type ID of flat-CSR `arc`, or `None` on compressed CSR or out-of-bounds `arc`.
    #[must_use]
    #[inline]
    pub fn arc_type(&self, arc: usize) -> Option<EdgeTypeId> {
        match &self.csr {
            CsrStorage::Flat { etype, .. } => etype.get(arc).map(|&code| code & TYPE_MASK),
            CsrStorage::Compressed { .. } => None,
        }
    }

    /// Forward-direction flag of flat-CSR `arc`, or `None` on compressed CSR or out-of-bounds `arc`.
    #[must_use]
    #[inline]
    pub fn arc_forward(&self, arc: usize) -> Option<bool> {
        match &self.csr {
            CsrStorage::Flat { etype, .. } => etype.get(arc).map(|&code| code & FORWARD != 0),
            CsrStorage::Compressed { .. } => None,
        }
    }

    #[must_use]
    #[inline]
    pub fn arc_explicit_weight(&self, arc: usize) -> Option<f32> {
        self.arc_weights.get(arc).copied().filter(|w| !w.is_nan())
    }

    /// Returns `true` if the CSR-aligned `CsrArcTimestamps` column is present.
    #[must_use]
    #[inline]
    pub fn has_arc_timestamps(&self) -> bool {
        !self.arc_timestamps.is_empty()
    }

    /// Returns `true` if the CSR-aligned `CsrArcAmounts` column is present.
    #[must_use]
    #[inline]
    pub fn has_arc_amounts(&self) -> bool {
        !self.arc_amounts.is_empty()
    }

    /// Returns `true` if the node-aligned `NodeHotCodes` column is present.
    #[must_use]
    #[inline]
    pub fn has_node_hot_codes(&self) -> bool {
        !self.node_hot_codes.is_empty()
    }

    /// Returns `true` if the node-aligned `NodeHotScores` column is present.
    #[must_use]
    #[inline]
    pub fn has_node_hot_scores(&self) -> bool {
        !self.node_hot_scores.is_empty()
    }

    /// Hot CSR-aligned timestamp (`i64`) for `arc`, or `None` when absent, `MISSING_TIMESTAMP`,
    /// or out of bounds.
    #[must_use]
    #[inline]
    pub fn arc_timestamp(&self, arc: usize) -> Option<i64> {
        self.arc_timestamps.get(arc).copied().filter(|&ts| ts != MISSING_TIMESTAMP)
    }

    /// Hot CSR-aligned amount (`f64`) for `arc`, or `None` when absent, `NaN`, or out of bounds.
    #[must_use]
    #[inline]
    pub fn arc_amount(&self, arc: usize) -> Option<f64> {
        self.arc_amounts.get(arc).copied().filter(|amt| !amt.is_nan())
    }

    /// Hot node-aligned category/jurisdiction code (`0` = unset or out of bounds).
    #[must_use]
    #[inline]
    pub fn node_hot_code(&self, v: NodeId) -> u32 {
        self.node_hot_codes.get(v as usize).copied().unwrap_or(UNSET_NODE_CODE)
    }

    /// Hot node-aligned risk/hot score (`None` when absent, `NaN`, or out of bounds).
    #[must_use]
    #[inline]
    pub fn node_hot_score(&self, v: NodeId) -> Option<f32> {
        self.node_hot_scores.get(v as usize).copied().filter(|s| !s.is_nan())
    }

    /// Attach or clear CSR-aligned arc timestamps (`arc_count` entries, or empty to clear).
    ///
    /// # Panics
    ///
    /// Panics if `timestamps` is non-empty and its length does not equal `self.arc_count()`.
    pub fn set_arc_timestamps(&mut self, timestamps: Vec<i64>) {
        assert!(
            timestamps.is_empty() || timestamps.len() == self.arc_count(),
            "arc_timestamps must be empty or match arc_count"
        );
        self.arc_timestamps = timestamps.into();
    }

    /// Attach or clear CSR-aligned arc amounts (`arc_count` entries, or empty to clear).
    ///
    /// # Panics
    ///
    /// Panics if `amounts` is non-empty and its length does not equal `self.arc_count()`.
    pub fn set_arc_amounts(&mut self, amounts: Vec<f64>) {
        assert!(
            amounts.is_empty() || amounts.len() == self.arc_count(),
            "arc_amounts must be empty or match arc_count"
        );
        self.arc_amounts = amounts.into();
    }

    /// Attach or clear node-aligned hot codes (`node_count` entries, or empty to clear).
    ///
    /// # Panics
    ///
    /// Panics if `codes` is non-empty and its length does not equal `self.node_count()`.
    pub fn set_node_hot_codes(&mut self, codes: Vec<u32>) {
        assert!(
            codes.is_empty() || codes.len() == self.node_count(),
            "node_hot_codes must be empty or match node_count"
        );
        self.node_hot_codes = codes.into();
    }

    /// Attach or clear node-aligned hot scores (`node_count` entries, or empty to clear).
    ///
    /// # Panics
    ///
    /// Panics if `scores` is non-empty and its length does not equal `self.node_count()`.
    pub fn set_node_hot_scores(&mut self, scores: Vec<f32>) {
        assert!(
            scores.is_empty() || scores.len() == self.node_count(),
            "node_hot_scores must be empty or match node_count"
        );
        self.node_hot_scores = scores.into();
    }

    /// Builder-style helper attaching node hot codes.
    #[must_use]
    pub fn with_node_hot_codes(mut self, codes: Vec<u32>) -> Self {
        self.set_node_hot_codes(codes);
        self
    }

    /// Builder-style helper attaching node hot scores.
    #[must_use]
    pub fn with_node_hot_scores(mut self, scores: Vec<f32>) -> Self {
        self.set_node_hot_scores(scores);
        self
    }

    /// Return all extensible `RGRAPH01` named typed hot columns attached to this graph.
    #[must_use]
    #[inline]
    pub fn named_hot_cols(&self) -> &[NamedHotCol] {
        &self.named_hot_cols
    }

    /// Look up an extensible named hot column by `(scope, name)`.
    #[must_use]
    #[inline]
    pub fn named_hot_col(&self, scope: HotColScope, name: &str) -> Option<&NamedHotCol> {
        self.named_hot_cols.iter().find(|c| c.scope == scope && c.name == name)
    }

    /// Attach an extensible named hot column, validating length and uniqueness per `(scope, name)`.
    ///
    /// # Errors
    ///
    /// Returns an error message if the column name is empty/duplicate or its length does not match the graph.
    pub fn add_named_hot_col(&mut self, col: NamedHotCol) -> Result<(), String> {
        if col.name.trim().is_empty() {
            return Err("named hot column name must not be empty".to_string());
        }
        let expected = match col.scope {
            HotColScope::Node => self.node_count(),
            HotColScope::Arc => self.arc_count(),
        };
        if col.data.len() != expected {
            return Err(format!(
                "named hot column '{}' ({}) length {} does not match expected {}",
                col.name,
                col.scope.as_str(),
                col.data.len(),
                expected
            ));
        }
        if self.named_hot_cols.iter().any(|c| c.scope == col.scope && c.name == col.name) {
            return Err(format!("duplicate named hot column '{}' ({})", col.name, col.scope.as_str()));
        }
        self.named_hot_cols.push(col);
        Ok(())
    }

    pub(crate) fn set_named_hot_cols(&mut self, cols: Vec<NamedHotCol>) {
        self.named_hot_cols = cols;
    }

    pub(crate) fn clone_node_named_hot_cols(&self) -> Vec<NamedHotCol> {
        self.named_hot_cols.iter().filter(|c| c.scope == HotColScope::Node).cloned().collect()
    }

    #[must_use]
    #[inline]
    pub fn node_hot_i64(&self, name: &str, u: NodeId) -> Option<i64> {
        self.named_hot_col(HotColScope::Node, name)?.get_i64(u as usize)
    }

    #[must_use]
    #[inline]
    pub fn node_hot_u32(&self, name: &str, u: NodeId) -> Option<u32> {
        self.named_hot_col(HotColScope::Node, name)?.get_u32(u as usize)
    }

    #[must_use]
    #[inline]
    pub fn node_hot_f32(&self, name: &str, u: NodeId) -> Option<f32> {
        self.named_hot_col(HotColScope::Node, name)?.get_f32(u as usize)
    }

    #[must_use]
    #[inline]
    pub fn node_hot_f64(&self, name: &str, u: NodeId) -> Option<f64> {
        self.named_hot_col(HotColScope::Node, name)?.get_f64(u as usize)
    }

    #[must_use]
    #[inline]
    pub fn arc_hot_i64(&self, name: &str, arc: usize) -> Option<i64> {
        self.named_hot_col(HotColScope::Arc, name)?.get_i64(arc)
    }

    #[must_use]
    #[inline]
    pub fn arc_hot_u32(&self, name: &str, arc: usize) -> Option<u32> {
        self.named_hot_col(HotColScope::Arc, name)?.get_u32(arc)
    }

    #[must_use]
    #[inline]
    pub fn arc_hot_f32(&self, name: &str, arc: usize) -> Option<f32> {
        self.named_hot_col(HotColScope::Arc, name)?.get_f32(arc)
    }

    #[must_use]
    #[inline]
    pub fn arc_hot_f64(&self, name: &str, arc: usize) -> Option<f64> {
        self.named_hot_col(HotColScope::Arc, name)?.get_f64(arc)
    }

    #[must_use]
    #[inline]
    pub fn degree(&self, u: NodeId) -> u32 {
        if !self.degree.is_empty() {
            return self.degree[u as usize];
        }
        match &self.csr {
            CsrStorage::Flat { off, .. } | CsrStorage::Compressed { arc_off: Some(off), .. } => off.degree(u),
            CsrStorage::Compressed { arc_off: None, .. } => 0,
        }
    }

    #[must_use]
    #[inline]
    pub fn label(&self, u: NodeId) -> LabelId {
        self.label[u as usize]
    }

    #[must_use]
    #[inline]
    pub fn penalty(&self, u: NodeId) -> f32 {
        if !self.penalty.is_empty() {
            self.penalty[u as usize]
        } else if self.degree_penalty_alpha > 0.0 {
            let lbl = self.label[u as usize];
            if (self.penalized_label_mask[(lbl >> 6) as usize] & (1u64 << (lbl & 63))) != 0 {
                self.penalty_of_degree(self.degree(u))
            } else {
                0.0
            }
        } else {
            0.0
        }
    }

    #[must_use]
    #[inline]
    pub fn base_weight(&self, edge_type: EdgeTypeId, forward: bool) -> f64 {
        let idx = edge_type as usize;
        if forward { self.fwd_base[idx] } else { self.rev_base[idx] }
    }

    /// Effective traversal weight of a decoded arc `(u -> v)` with packed `code` and global `arc` id.
    #[must_use]
    #[inline]
    pub(crate) fn arc_weight_decoded(&self, u: NodeId, v: NodeId, code: u8, arc: usize) -> f64 {
        let t = (code & TYPE_MASK) as usize;
        let is_fwd_from_u = (code & FORWARD) != 0;
        let is_fwd = usize::from(is_fwd_from_u);
        let pen = if self.has_penalties {
            let u_pen = self.penalty(u);
            if (self.endpoint_pen_any_mask & (1u64 << t)) != 0 {
                let u_biz = if u_pen > 0.0 { u_pen } else { self.penalty_of_degree(self.degree(u)) };
                f64::from(self.hop_penalty(u, v, t, is_fwd_from_u, u_pen, u_biz))
            } else {
                f64::from(u_pen.max(self.penalty(v)))
            }
        } else {
            0.0
        };
        if self.arc_weights.is_empty() {
            self.eff_base[is_fwd][t] + pen
        } else {
            let w = self.arc_weights[arc];
            if w.is_nan() {
                self.eff_base[is_fwd][t] + pen
            } else {
                f64::from(w) + pen + (f64::from(code & TYPE_MASK) + 1.0) * self.tie_break_eps
            }
        }
    }

    /// Effective traversal weight of flat-CSR `arc` starting from `u`, or `None` on compressed CSR
    /// or out-of-bounds `arc`.
    ///
    /// `weight(u -> v) = base + hop_penalty(u, v, t, is_fwd) + (edge_type + 1) * tie_break_eps`
    /// where `base` is the explicit per-arc weight if present, else the schema's base weight.
    #[must_use]
    #[inline]
    pub fn arc_weight(&self, u: NodeId, arc: usize) -> Option<f64> {
        match &self.csr {
            CsrStorage::Flat { adj, etype, .. } => {
                let &v = adj.get(arc)?;
                let &code = etype.get(arc)?;
                Some(self.arc_weight_decoded(u, v, code, arc))
            }
            CsrStorage::Compressed { .. } => None,
        }
    }

    /// Find an arc `(u -> v)` matching `edge_type` and exact stored direction flag `forward`.
    ///
    /// Uses `O(log deg)` binary search on sorted flat CSR and skip-table probing on compressed CSR,
    /// falling back to a linear scan on legacy unsorted snapshots.
    #[must_use]
    pub fn find_arc_exact(&self, u: NodeId, v: NodeId, edge_type: EdgeTypeId, forward: bool) -> Option<usize> {
        let want = arc_code(edge_type, forward);
        match &self.csr {
            CsrStorage::Flat { off, adj, etype } => {
                if self.sorted_csr {
                    let code_range = self.arcs_of_code(u, want);
                    let adj_slice = &adj[code_range.clone()];
                    let pos = adj_slice.partition_point(|&target| target < v);
                    let idx = code_range.start + pos;
                    if idx < code_range.end && adj[idx] == v {
                        return Some(idx);
                    }
                    return None;
                }
                off.arcs(u).find(|&a| adj[a] == v && etype[a] == want)
            }
            CsrStorage::Compressed { byte_off, data, arc_off, .. } => {
                let r = byte_off.arcs(u);
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "CSR arc offsets are validated <= usize::MAX at snapshot load"
                )]
                let arc_base = arc_off.as_ref().map_or(0, |ao| ao.get(u as usize) as usize);
                for run in RowRuns::new(&data[r]) {
                    if run.code == want {
                        let rel = csr_codec::find_in_run(run.skip_table, run.delta_payload, run.run_len, v)?;
                        return Some(arc_base + run.arc_offset + rel);
                    }
                    if run.code > want {
                        break;
                    }
                }
                None
            }
        }
    }

    /// Visit every stored arc `(target, etype_code, arc_id)` leaving `u` for both flat and
    /// compressed CSR graphs. Stops early if `f` returns `false`.
    #[inline]
    pub(crate) fn for_each_arc(&self, u: NodeId, f: impl FnMut(NodeId, u8, usize) -> bool) {
        self.for_each_arc_matching_codes(u, |_| true, f);
    }

    /// Visit stored arcs leaving `u` whose `code` satisfies `code_ok(code)`.
    /// On compressed CSR, skips disallowed `(etype, dir)` runs in `O(1)` via `payload_bytes`.
    #[inline]
    pub(crate) fn for_each_arc_matching_codes(
        &self,
        u: NodeId,
        mut code_ok: impl FnMut(u8) -> bool,
        mut f: impl FnMut(NodeId, u8, usize) -> bool,
    ) {
        match &self.csr {
            CsrStorage::Flat { off, adj, etype } => {
                let r = off.arcs(u);
                for arc in r {
                    let code = etype[arc];
                    if code_ok(code) && !f(adj[arc], code, arc) {
                        return;
                    }
                }
            }
            CsrStorage::Compressed { byte_off, data, arc_off, .. } => {
                let r = byte_off.arcs(u);
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "CSR arc offsets are validated <= usize::MAX at snapshot load"
                )]
                let arc_base = arc_off.as_ref().map_or(0, |ao| ao.get(u as usize) as usize);
                for run in RowRuns::new(&data[r]) {
                    if !code_ok(run.code) {
                        continue;
                    }
                    let mut keep = true;
                    let run_base = arc_base + run.arc_offset;
                    csr_codec::decode_run_batches(run.delta_payload, run.run_len, |batch, rel_start| {
                        for (k, &v) in batch.iter().enumerate() {
                            if !f(v, run.code, run_base + rel_start + k) {
                                keep = false;
                                return false;
                            }
                        }
                        true
                    });
                    if !keep {
                        return;
                    }
                }
            }
        }
    }

    /// Visit every stored arc `(target, arc_id)` leaving `u` matching exact `code` (`etype | dir`).
    /// On compressed CSR, skips non-matching runs in `O(1)`. Stops early if `f` returns `false`.
    #[inline]
    pub(crate) fn for_each_arc_of_code(&self, u: NodeId, code: u8, mut f: impl FnMut(NodeId, usize) -> bool) {
        match &self.csr {
            CsrStorage::Flat { adj, etype, .. } => {
                let range = self.arcs_of_code(u, code);
                if self.sorted_csr {
                    for arc in range {
                        if !f(adj[arc], arc) {
                            return;
                        }
                    }
                } else {
                    for arc in range {
                        if etype[arc] == code && !f(adj[arc], arc) {
                            return;
                        }
                    }
                }
            }
            CsrStorage::Compressed { byte_off, data, arc_off, .. } => {
                let r = byte_off.arcs(u);
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "CSR arc offsets are validated <= usize::MAX at snapshot load"
                )]
                let arc_base = arc_off.as_ref().map_or(0, |ao| ao.get(u as usize) as usize);
                for run in RowRuns::new(&data[r]) {
                    if run.code == code {
                        let run_base = arc_base + run.arc_offset;
                        csr_codec::decode_run_batches(run.delta_payload, run.run_len, |batch, rel_start| {
                            for (k, &v) in batch.iter().enumerate() {
                                if !f(v, run_base + rel_start + k) {
                                    return false;
                                }
                            }
                            true
                        });
                        return;
                    }
                    if run.code > code {
                        return;
                    }
                }
            }
        }
    }

    /// Visit every stored arc `arc_id` leaving `u` with exact `(code, target)` (handles multigraph
    /// parallel edges). Uses binary search on flat sorted CSR and skip-table probing on compressed CSR.
    #[inline]
    pub(crate) fn for_each_arc_matching_target(
        &self,
        u: NodeId,
        code: u8,
        target: NodeId,
        mut f: impl FnMut(usize) -> bool,
    ) {
        match &self.csr {
            CsrStorage::Flat { off, adj, etype } => {
                if self.sorted_csr {
                    let code_range = self.arcs_of_code(u, code);
                    let adj_slice = &adj[code_range.clone()];
                    let pos = adj_slice.partition_point(|&dst| dst < target);
                    let mut arc = code_range.start + pos;
                    while arc < code_range.end && adj[arc] == target {
                        if !f(arc) {
                            return;
                        }
                        arc += 1;
                    }
                } else {
                    for arc in off.arcs(u) {
                        if adj[arc] == target && etype[arc] == code && !f(arc) {
                            return;
                        }
                    }
                }
            }
            CsrStorage::Compressed { byte_off, data, arc_off, .. } => {
                let r = byte_off.arcs(u);
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "CSR arc offsets are validated <= usize::MAX at snapshot load"
                )]
                let arc_base = arc_off.as_ref().map_or(0, |ao| ao.get(u as usize) as usize);
                for run in RowRuns::new(&data[r]) {
                    if run.code == code {
                        let run_base = arc_base + run.arc_offset;
                        csr_codec::for_each_match_in_run(
                            run.skip_table,
                            run.delta_payload,
                            run.run_len,
                            target,
                            |rel| f(run_base + rel),
                        );
                        return;
                    }
                    if run.code > code {
                        return;
                    }
                }
            }
        }
    }

    /// Access the underlying CSR storage for hoisted hot-loop dispatch.
    #[must_use]
    #[inline]
    pub(crate) fn csr_storage(&self) -> &CsrStorage {
        &self.csr
    }

    /// Raw node-aligned slices and arc weights for snapshot packing.
    pub(crate) fn raw_node_and_weight_parts(&self) -> (&[f32], &[u32], &[u8], &[f32]) {
        (&self.arc_weights, &self.degree, &self.label, &self.penalty)
    }

    /// Raw node label slice (`len == node_count`).
    #[must_use]
    #[inline]
    pub(crate) fn raw_label(&self) -> &[u8] {
        &self.label
    }

    /// Raw explicit degree slice (empty when identical to CSR degree).
    #[must_use]
    #[inline]
    pub(crate) fn raw_degree(&self) -> &[u32] {
        &self.degree
    }

    /// Raw optional hot-column slices for snapshot packing.
    pub(crate) fn raw_hot_parts(&self) -> (&[i64], &[f64], &[u32], &[f32]) {
        (&self.arc_timestamps, &self.arc_amounts, &self.node_hot_codes, &self.node_hot_scores)
    }

    pub(crate) fn clone_node_hot_regions(&self) -> (Region<u32>, Region<f32>) {
        (self.node_hot_codes.clone(), self.node_hot_scores.clone())
    }

    pub(crate) fn set_node_hot_regions(&mut self, codes: Region<u32>, scores: Region<f32>) {
        assert!(codes.is_empty() || codes.len() == self.node_count());
        assert!(scores.is_empty() || scores.len() == self.node_count());
        self.node_hot_codes = codes;
        self.node_hot_scores = scores;
    }

    #[must_use]
    #[inline]
    pub(crate) fn eff_base(&self) -> &[[f64; MAX_EDGE_TYPES]; 2] {
        &self.eff_base
    }

    #[must_use]
    #[inline]
    pub(crate) fn has_penalties(&self) -> bool {
        self.has_penalties
    }

    #[must_use]
    #[inline]
    pub(crate) fn directed_mask(&self) -> u64 {
        self.directed_mask
    }

    #[must_use]
    #[inline]
    pub(crate) fn raw_adj(&self) -> &[NodeId] {
        match &self.csr {
            CsrStorage::Flat { adj, .. } => adj,
            CsrStorage::Compressed { .. } => &[],
        }
    }

    #[must_use]
    #[inline]
    pub(crate) fn raw_etype(&self) -> &[u8] {
        match &self.csr {
            CsrStorage::Flat { etype, .. } => etype,
            CsrStorage::Compressed { .. } => &[],
        }
    }
}

impl<'a, F: HopFilter> View<'a, F> {
    /// Attach compiled profile mass-node rules to this view.
    #[must_use]
    pub fn with_rules(mut self, rules: &'a HopRules) -> Self {
        self.rules = (!rules.is_empty()).then_some(rules);
        self
    }

    /// Attach a [`DeltaOverlay`] to this view (no-op with zero overhead when the overlay has no
    /// edge additions or tombstones).
    #[must_use]
    pub fn with_delta(mut self, delta: &'a DeltaOverlay) -> Self {
        self.delta = delta.has_topology_changes().then_some(delta);
        self
    }

    /// Attach a custom [`HopFilter`] predicate to this view.
    #[must_use]
    pub fn with_filter<G: HopFilter>(self, filter: G) -> View<'a, G> {
        View {
            g: self.g,
            allowed_types: self.allowed_types,
            allowed_labels: self.allowed_labels,
            hub_threshold: self.hub_threshold,
            direction: self.direction,
            rules: self.rules,
            delta: self.delta,
            filter,
        }
    }

    /// Override allowed edge-type bitmask on this view.
    #[must_use]
    pub fn with_allowed_types(mut self, allowed_types: u64) -> Self {
        self.allowed_types = allowed_types;
        self
    }

    /// Override allowed node-label 256-bit mask on this view (`[u64::MAX; 4]` allows all labels).
    #[must_use]
    pub fn with_allowed_labels(mut self, allowed_labels: [u64; 4]) -> Self {
        self.allowed_labels = allowed_labels;
        self
    }

    /// Override hub degree threshold on this view.
    #[must_use]
    pub fn with_hub_threshold(mut self, hub_threshold: u32) -> Self {
        self.hub_threshold = hub_threshold;
        self
    }

    /// Override traversal direction on this view.
    #[must_use]
    pub fn with_direction(mut self, direction: Direction) -> Self {
        self.direction = direction;
        self
    }

    /// Return a view traversing in the opposite direction (for reverse A* / bidirectional BFS).
    #[must_use]
    pub fn reversed_direction(self) -> Self {
        Self { direction: self.direction.reversed(), ..self }
    }

    #[must_use]
    #[inline]
    pub fn graph(&self) -> &'a Graph {
        self.g
    }

    #[must_use]
    #[inline]
    pub fn node_count(&self) -> usize {
        self.g.node_count()
    }

    #[must_use]
    #[inline]
    pub fn allowed_types(&self) -> u64 {
        self.allowed_types
    }

    /// Return the 256-bit allowed node-label mask (`[u64::MAX; 4]` when unfiltered).
    #[must_use]
    #[inline]
    pub const fn allowed_labels(&self) -> [u64; 4] {
        self.allowed_labels
    }

    /// Returns `true` if any node label bit is cleared in `allowed_labels`.
    #[must_use]
    #[inline]
    pub const fn has_label_filter(&self) -> bool {
        (self.allowed_labels[0] & self.allowed_labels[1] & self.allowed_labels[2] & self.allowed_labels[3]) != u64::MAX
    }

    /// Returns `true` if `label` is permitted by this view's `allowed_labels` bitmask.
    #[must_use]
    #[inline]
    pub const fn is_label_allowed(&self, label: LabelId) -> bool {
        let word = (label >> 6) as usize;
        let bit = 1u64 << (label & 63);
        (self.allowed_labels[word] & bit) != 0
    }

    #[must_use]
    #[inline]
    pub fn hub_threshold(&self) -> u32 {
        self.hub_threshold
    }

    #[must_use]
    #[inline]
    pub fn direction(&self) -> Direction {
        self.direction
    }

    #[must_use]
    #[inline]
    pub fn rules(&self) -> Option<&'a HopRules> {
        self.rules
    }

    /// Return the active [`DeltaOverlay`] attached to this view, if any has topology changes.
    #[must_use]
    #[inline]
    pub fn delta(&self) -> Option<&'a DeltaOverlay> {
        self.delta
    }

    /// Returns `true` when an active [`DeltaOverlay`] with topology changes is attached.
    #[must_use]
    #[inline]
    pub const fn has_delta(&self) -> bool {
        self.delta.is_some()
    }

    /// Returns `true` if base CSR half-arc `(u -> v)` with `(t, is_fwd)` is tombstoned by `delta`.
    #[must_use]
    #[inline]
    pub fn is_base_arc_deleted(&self, u: NodeId, v: NodeId, t: EdgeTypeId, is_fwd: bool) -> bool {
        self.delta.is_some_and(|d| d.is_base_arc_deleted(u, v, t, is_fwd))
    }

    /// Whether reversing a path yields the exact same legality and cost.
    #[must_use]
    #[inline]
    pub fn is_reversible(&self) -> bool {
        let dir_sym = match self.direction {
            Direction::Undirected => true,
            Direction::Schema | Direction::SchemaReverse => (self.allowed_types & self.g.directed_mask) == 0,
            Direction::Outgoing | Direction::Incoming => false,
        };
        dir_sym && self.g.is_symmetric_weights() && self.filter.is_symmetric()
    }

    /// Whether a node is blocked from acting as an intermediate relay (hub threshold).
    #[must_use]
    #[inline]
    pub fn relay_blocked(&self, u: NodeId) -> bool {
        self.is_hub(u)
    }

    /// Lower bound on the cost of any single allowed hop in this view.
    #[must_use]
    pub fn min_edge_weight(&self) -> f64 {
        let mut best = f64::INFINITY;
        let count = self.g.edge_type_count();
        for t in 0..count {
            let bit = 1u64 << t;
            if (self.allowed_types & bit) == 0 {
                continue;
            }
            let directed = (self.g.directed_mask & bit) != 0;
            match self.direction {
                Direction::Undirected => {
                    best = best.min(self.g.fwd_base[t]).min(self.g.rev_base[t]);
                }
                Direction::Outgoing => {
                    best = best.min(self.g.fwd_base[t]);
                }
                Direction::Incoming => {
                    best = best.min(self.g.rev_base[t]);
                }
                Direction::Schema => {
                    best = best.min(self.g.fwd_base[t]);
                    if !directed {
                        best = best.min(self.g.rev_base[t]);
                    }
                }
                Direction::SchemaReverse => {
                    best = best.min(self.g.rev_base[t]);
                    if !directed {
                        best = best.min(self.g.fwd_base[t]);
                    }
                }
            }
        }
        if self.g.has_explicit_weights() {
            best = best.min(self.g.min_explicit_weight);
        }
        if let Some(d) = self.delta {
            best = best.min(d.min_explicit_weight());
        }
        if best.is_finite() { best } else { 0.0 }
    }

    #[must_use]
    #[inline]
    pub fn arcs(&self, u: NodeId) -> std::ops::Range<usize> {
        self.g.arcs(u)
    }

    #[must_use]
    #[inline]
    pub(crate) fn row_arc_count(&self, u: NodeId) -> usize {
        self.g.row_arc_count(u)
    }

    #[must_use]
    #[inline]
    pub fn arc_target(&self, arc: usize) -> Option<NodeId> {
        self.g.arc_target(arc)
    }

    #[must_use]
    #[inline]
    pub fn arc_type(&self, arc: usize) -> Option<EdgeTypeId> {
        self.g.arc_type(arc)
    }

    #[must_use]
    #[inline]
    pub fn arc_forward(&self, arc: usize) -> Option<bool> {
        self.g.arc_forward(arc)
    }

    #[must_use]
    #[inline]
    pub fn degree(&self, u: NodeId) -> u32 {
        self.g.degree(u)
    }

    #[must_use]
    #[inline]
    pub fn is_hub(&self, u: NodeId) -> bool {
        self.g.degree(u) > self.hub_threshold
    }

    /// Check edge-type bitmask and direction bit from the 1-byte `etype[arc]` code alone.
    #[must_use]
    #[inline]
    pub fn code_allowed(&self, code: u8) -> bool {
        let t = code & TYPE_MASK;
        let bit = 1u64 << t;
        if (self.allowed_types & bit) == 0 {
            return false;
        }
        match self.direction {
            Direction::Undirected => true,
            Direction::Outgoing => (code & FORWARD) != 0,
            Direction::Incoming => (code & FORWARD) == 0,
            Direction::Schema => (self.g.directed_mask & bit) == 0 || (code & FORWARD) != 0,
            Direction::SchemaReverse => (self.g.directed_mask & bit) == 0 || (code & FORWARD) == 0,
        }
    }

    #[must_use]
    #[inline]
    pub fn arc_allowed(&self, arc: usize) -> bool {
        self.code_allowed(self.g.raw_etype()[arc])
    }

    /// Enforce per-hop label mask, mass-context-node rules, and custom [`HopFilter`] assuming
    /// `code_allowed` has already been verified by the caller (used inside tight search loops).
    #[must_use]
    #[inline]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
    )]
    pub(crate) fn hop_rules_and_filter_allowed(
        &self,
        u: NodeId,
        v: NodeId,
        arc: usize,
        t: EdgeTypeId,
        is_fwd: bool,
        u_is_source: bool,
        v_is_terminal: bool,
    ) -> bool {
        if let Some(d) = self.delta
            && d.is_base_arc_deleted(u, v, t, is_fwd)
        {
            return false;
        }
        if self.has_label_filter()
            && ((!v_is_terminal && !self.is_label_allowed(self.g.label(v)))
                || (!u_is_source && !self.is_label_allowed(self.g.label(u))))
        {
            return false;
        }
        if let Some(rules) = self.rules
            && (rules.limited_mask & (1u64 << t)) != 0
        {
            let lim = rules.limit[t as usize];
            let object = if is_fwd { v } else { u };
            let exempt = rules.exempt_endpoints && ((object == u && u_is_source) || (object == v && v_is_terminal));
            if !exempt && self.g.degree(object) > lim {
                return false;
            }
        }
        self.filter.allow_hop(self.g, u, v, arc, t, is_fwd)
    }

    /// Enforce per-hop mass-context-node rules and custom [`HopFilter`] on a decoded hop `(u -> v)`.
    #[must_use]
    #[inline]
    pub(crate) fn hop_allowed_decoded(
        &self,
        u: NodeId,
        v: NodeId,
        code: u8,
        arc: usize,
        u_is_source: bool,
        v_is_terminal: bool,
    ) -> bool {
        if !self.code_allowed(code) {
            return false;
        }
        let t = code & TYPE_MASK;
        let is_fwd = (code & FORWARD) != 0;
        self.hop_rules_and_filter_allowed(u, v, arc, t, is_fwd, u_is_source, v_is_terminal)
    }

    /// Enforce per-hop mass-context-node rules and custom [`HopFilter`] on a candidate hop `u -> v`.
    ///
    /// Returns `false` on compressed CSR or out-of-bounds `arc`.
    ///
    /// - `u_is_source`: `true` if `u` is the query source.
    /// - `v_is_terminal`: `true` if `v` may terminate the path.
    #[must_use]
    #[inline]
    pub fn hop_allowed(&self, u: NodeId, v: NodeId, arc: usize, u_is_source: bool, v_is_terminal: bool) -> bool {
        let Some(&code) = self.g.raw_etype().get(arc) else {
            return false;
        };
        self.hop_allowed_decoded(u, v, code, arc, u_is_source, v_is_terminal)
    }

    /// Check whether node `v` passes label and node-level [`HopFilter`] predicates for weakly
    /// connected components.
    #[must_use]
    #[inline]
    pub(crate) fn component_node_allowed(&self, v: NodeId) -> bool {
        (!self.has_label_filter() || self.is_label_allowed(self.g.label(v))) && self.filter.allow_node(self.g, v)
    }

    /// Check whether a decoded base CSR arc `u -> v` participates in weakly connected components.
    #[must_use]
    #[inline]
    pub(crate) fn component_arc_allowed_decoded(&self, u: NodeId, v: NodeId, code: u8, arc: usize) -> bool {
        let t = code & TYPE_MASK;
        if (self.allowed_types & (1u64 << t)) == 0 {
            return false;
        }
        let is_fwd = (code & FORWARD) != 0;
        if let Some(d) = self.delta
            && d.is_base_arc_deleted(u, v, t, is_fwd)
        {
            return false;
        }
        if !self.component_node_allowed(v) {
            return false;
        }
        self.filter.allow_hop(self.g, u, v, arc, t, is_fwd)
    }

    /// Check whether a [`DeltaOverlay`] half-arc participates in weakly connected components.
    #[must_use]
    #[inline]
    pub(crate) fn component_delta_arc_allowed(&self, u: NodeId, darc: &crate::delta::DeltaArc) -> bool {
        let t = darc.edge_type();
        if (self.allowed_types & (1u64 << t)) == 0 {
            return false;
        }
        if !self.component_node_allowed(darc.target) {
            return false;
        }
        self.filter.allow_delta_hop(self.g, u, darc.target, t, darc.is_forward(), darc.timestamp, darc.amount)
    }

    /// Check whether traversing `u -> v` (the reverse of decoded stored arc `(v -> u)` with
    /// `code_vu` and `arc_vu`) is allowed by this view (works on both flat and compressed CSR).
    #[must_use]
    #[inline]
    pub(crate) fn hop_allowed_reverse_decoded(
        &self,
        v: NodeId,
        u: NodeId,
        code_vu: u8,
        arc_vu: usize,
        u_is_source: bool,
        v_is_terminal: bool,
    ) -> bool {
        let code_uv = code_vu ^ FORWARD;
        if !self.code_allowed(code_uv) {
            return false;
        }
        if self.has_label_filter()
            && ((!v_is_terminal && !self.is_label_allowed(self.g.label(v)))
                || (!u_is_source && !self.is_label_allowed(self.g.label(u))))
        {
            return false;
        }
        let t = code_uv & TYPE_MASK;
        let is_fwd_uv = (code_uv & FORWARD) != 0;
        if let Some(d) = self.delta
            && d.is_base_arc_deleted(u, v, t, is_fwd_uv)
        {
            return false;
        }

        if let Some(rules) = self.rules
            && (rules.limited_mask & (1u64 << t)) != 0
        {
            let lim = rules.limit[t as usize];
            let object = if is_fwd_uv { v } else { u };
            let exempt = rules.exempt_endpoints && ((object == u && u_is_source) || (object == v && v_is_terminal));
            if !exempt && self.g.degree(object) > lim {
                return false;
            }
        }

        if F::IS_NOOP {
            true
        } else if self.filter.is_symmetric() {
            let is_fwd_vu = (code_vu & FORWARD) != 0;
            self.filter.allow_hop(self.g, v, u, arc_vu, t, is_fwd_vu)
        } else {
            let want = arc_code(t, is_fwd_uv);
            let rev_w = if self.g.arc_weights.is_empty() { None } else { Some(self.g.arc_weights[arc_vu]) };
            let rev_ts = if self.g.arc_timestamps.is_empty() { None } else { Some(self.g.arc_timestamps[arc_vu]) };
            let rev_amt = if self.g.arc_amounts.is_empty() { None } else { Some(self.g.arc_amounts[arc_vu]) };
            let matches_arc = |fwd_arc: usize| -> bool {
                if let Some(rw) = rev_w {
                    let fw = self.g.arc_weights[fwd_arc];
                    let same_w = (fw.is_nan() && rw.is_nan()) || fw.to_bits() == rw.to_bits();
                    if !same_w {
                        return false;
                    }
                }
                if let Some(rts) = rev_ts
                    && self.g.arc_timestamps[fwd_arc] != rts
                {
                    return false;
                }
                if let Some(ramt) = rev_amt {
                    let famt = self.g.arc_amounts[fwd_arc];
                    let same_amt = (famt.is_nan() && ramt.is_nan()) || famt.to_bits() == ramt.to_bits();
                    if !same_amt {
                        return false;
                    }
                }
                self.filter.allow_hop(self.g, u, v, fwd_arc, t, is_fwd_uv)
            };
            let mut found = false;
            self.g.for_each_arc_matching_target(u, want, v, |fwd_arc| {
                if matches_arc(fwd_arc) {
                    found = true;
                    return false;
                }
                true
            });
            found
        }
    }

    /// Check whether traversing `u -> v` (the reverse of stored `arc_vu` located at `v`) is
    /// allowed by this view's edge mask, direction, mass-node rules, and custom [`HopFilter`].
    #[must_use]
    #[inline]
    pub fn hop_allowed_reverse(
        &self,
        v: NodeId,
        u: NodeId,
        arc_vu: usize,
        u_is_source: bool,
        v_is_terminal: bool,
    ) -> bool {
        let Some(&code) = self.g.raw_etype().get(arc_vu) else {
            return false;
        };
        self.hop_allowed_reverse_decoded(v, u, code, arc_vu, u_is_source, v_is_terminal)
    }

    /// Effective weight of flat-CSR `arc` from `u`, or `None` on compressed CSR or out-of-bounds `arc`.
    #[must_use]
    #[inline]
    pub fn arc_weight(&self, u: NodeId, arc: usize) -> Option<f64> {
        self.g.arc_weight(u, arc)
    }

    /// Effective weight of a decoded arc `(u -> v)` with `code` and `arc` id.
    #[must_use]
    #[inline]
    pub(crate) fn arc_weight_decoded(&self, u: NodeId, v: NodeId, code: u8, arc: usize) -> f64 {
        self.g.arc_weight_decoded(u, v, code, arc)
    }

    /// Compute the weight of the **reverse** traversal (walking `v -> u` when decoded stored arc is
    /// `u -> v` with `code` and `arc`).
    #[must_use]
    #[inline]
    pub(crate) fn reverse_arc_weight_decoded(&self, u: NodeId, v: NodeId, code: u8, arc: usize) -> f64 {
        let t = (code & TYPE_MASK) as usize;
        let is_fwd_from_u = (code & FORWARD) != 0;
        // Original traversal u <- v uses the opposite direction flag of arc (u -> v).
        let orig_fwd = usize::from(!is_fwd_from_u);
        let pen = if self.g.has_penalties {
            let u_pen = self.g.penalty(u);
            if (self.g.endpoint_pen_any_mask & (1u64 << t)) != 0 {
                let u_biz = if u_pen > 0.0 { u_pen } else { self.g.penalty_of_degree(self.g.degree(u)) };
                f64::from(self.g.hop_penalty(u, v, t, is_fwd_from_u, u_pen, u_biz))
            } else {
                f64::from(u_pen.max(self.g.penalty(v)))
            }
        } else {
            0.0
        };
        if self.g.arc_weights.is_empty() {
            self.g.eff_base[orig_fwd][t] + pen
        } else {
            let w = self.g.arc_weights[arc];
            if w.is_nan() {
                self.g.eff_base[orig_fwd][t] + pen
            } else {
                f64::from(w) + pen + (f64::from(code & TYPE_MASK) + 1.0) * self.g.tie_break_eps
            }
        }
    }

    /// Compute the weight of the **reverse** traversal (walking `v -> u` when stored arc is `u -> v`),
    /// needed by reverse A* potential on directed/asymmetric graphs, or `None` on compressed CSR or
    /// out-of-bounds `arc`.
    #[must_use]
    #[inline]
    pub fn reverse_arc_weight(&self, u: NodeId, arc: usize) -> Option<f64> {
        let &v = self.g.raw_adj().get(arc)?;
        let &code = self.g.raw_etype().get(arc)?;
        Some(self.reverse_arc_weight_decoded(u, v, code, arc))
    }

    /// Check whether a [`DeltaArc`] leaving `u` is permitted by this view's edge mask, direction,
    /// node-label mask, mass-node rules, and custom [`HopFilter`].
    #[must_use]
    #[inline]
    pub fn delta_hop_allowed(&self, u: NodeId, arc: &DeltaArc, u_is_source: bool, v_is_terminal: bool) -> bool {
        let v = arc.target;
        if (v as usize) >= self.g.node_count() || !self.code_allowed(arc.code) {
            return false;
        }
        if self.has_label_filter()
            && ((!v_is_terminal && !self.is_label_allowed(self.g.label(v)))
                || (!u_is_source && !self.is_label_allowed(self.g.label(u))))
        {
            return false;
        }
        let t = arc.edge_type();
        let is_fwd = arc.is_forward();
        if let Some(rules) = self.rules
            && (rules.limited_mask & (1u64 << t)) != 0
        {
            let lim = rules.limit[t as usize];
            let object = if is_fwd { v } else { u };
            let exempt = rules.exempt_endpoints && ((object == u && u_is_source) || (object == v && v_is_terminal));
            if !exempt && self.g.degree(object) > lim {
                return false;
            }
        }
        self.filter.allow_delta_hop(self.g, u, v, t, is_fwd, arc.timestamp, arc.amount)
    }

    /// Check whether traversing `u -> v` (the reverse of a [`DeltaArc`] stored at `v` pointing to `u`)
    /// is permitted by this view.
    #[must_use]
    #[inline]
    pub fn delta_hop_allowed_reverse(
        &self,
        v: NodeId,
        arc_vu: &DeltaArc,
        u_is_source: bool,
        v_is_terminal: bool,
    ) -> bool {
        let u = arc_vu.target;
        if (u as usize) >= self.g.node_count() {
            return false;
        }
        let code_uv = arc_vu.code ^ FORWARD;
        if !self.code_allowed(code_uv) {
            return false;
        }
        if self.has_label_filter()
            && ((!v_is_terminal && !self.is_label_allowed(self.g.label(v)))
                || (!u_is_source && !self.is_label_allowed(self.g.label(u))))
        {
            return false;
        }
        let t = code_uv & TYPE_MASK;
        let is_fwd_uv = (code_uv & FORWARD) != 0;
        if let Some(rules) = self.rules
            && (rules.limited_mask & (1u64 << t)) != 0
        {
            let lim = rules.limit[t as usize];
            let object = if is_fwd_uv { v } else { u };
            let exempt = rules.exempt_endpoints && ((object == u && u_is_source) || (object == v && v_is_terminal));
            if !exempt && self.g.degree(object) > lim {
                return false;
            }
        }
        self.filter.allow_delta_hop(self.g, u, v, t, is_fwd_uv, arc_vu.timestamp, arc_vu.amount)
    }

    /// Effective traversal weight of a [`DeltaArc`] leaving `u`.
    #[must_use]
    #[inline]
    pub fn delta_arc_weight(&self, u: NodeId, arc: &DeltaArc) -> f64 {
        let v = arc.target;
        let t = arc.edge_type() as usize;
        let is_fwd_from_u = arc.is_forward();
        let fwd = usize::from(is_fwd_from_u);
        let pen = if self.g.has_penalties {
            let u_pen = self.g.penalty(u);
            if (self.g.endpoint_pen_any_mask & (1u64 << t)) != 0 {
                let u_biz = if u_pen > 0.0 { u_pen } else { self.g.penalty_of_degree(self.g.degree(u)) };
                f64::from(self.g.hop_penalty(u, v, t, is_fwd_from_u, u_pen, u_biz))
            } else {
                f64::from(u_pen.max(self.g.penalty(v)))
            }
        } else {
            0.0
        };
        match arc.weight {
            Some(w) => f64::from(w) + pen + (f64::from(arc.edge_type()) + 1.0) * self.g.tie_break_eps,
            None => self.g.eff_base[fwd][t] + pen,
        }
    }

    /// Effective weight of traversing `v -> u` (reverse of a [`DeltaArc`] stored at `u -> v`).
    #[must_use]
    #[inline]
    pub fn reverse_delta_arc_weight(&self, u: NodeId, arc: &DeltaArc) -> f64 {
        let v = arc.target;
        let t = arc.edge_type() as usize;
        let is_fwd_from_u = arc.is_forward();
        let orig_fwd = usize::from(!is_fwd_from_u);
        let pen = if self.g.has_penalties {
            let u_pen = self.g.penalty(u);
            if (self.g.endpoint_pen_any_mask & (1u64 << t)) != 0 {
                let u_biz = if u_pen > 0.0 { u_pen } else { self.g.penalty_of_degree(self.g.degree(u)) };
                f64::from(self.g.hop_penalty(u, v, t, is_fwd_from_u, u_pen, u_biz))
            } else {
                f64::from(u_pen.max(self.g.penalty(v)))
            }
        } else {
            0.0
        };
        match arc.weight {
            Some(w) => f64::from(w) + pen + (f64::from(arc.edge_type()) + 1.0) * self.g.tie_break_eps,
            None => self.g.eff_base[orig_fwd][t] + pen,
        }
    }
}

/// Helper to build a CSR [`Graph`] from an edge list `(u, v, edge_type, optional_weight)`.
#[must_use]
pub fn build_csr(
    schema: &Schema,
    node_count: usize,
    labels: Vec<LabelId>,
    edges: &[(NodeId, NodeId, EdgeTypeId, Option<f32>)],
    explicit_degrees: Option<Vec<u32>>,
) -> Graph {
    build_csr_with_hot_cols(schema, node_count, labels, edges, explicit_degrees, None, None, None, None)
}

/// Helper to build a CSR [`Graph`] with optional CSR-aligned edge timestamps/amounts and
/// node-aligned hot codes/scores, keeping sorted CSR rows strictly aligned across all arc arrays.
///
/// # Panics
///
/// Panics if `labels.len() != node_count`, if any optional per-edge or per-node hot column length
/// does not match `edges.len()` / `node_count`, or if any explicit edge weight is non-finite or `<= 0.0`.
#[must_use]
#[expect(
    clippy::too_many_lines,
    reason = "CSR construction keeps row counting, scatter, and lockstep column sorting together"
)]
#[expect(
    clippy::too_many_arguments,
    reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
)]
pub fn build_csr_with_hot_cols(
    schema: &Schema,
    node_count: usize,
    labels: Vec<LabelId>,
    edges: &[(NodeId, NodeId, EdgeTypeId, Option<f32>)],
    explicit_degrees: Option<Vec<u32>>,
    edge_timestamps: Option<&[i64]>,
    edge_amounts: Option<&[f64]>,
    node_codes: Option<Vec<u32>>,
    node_scores: Option<Vec<f32>>,
) -> Graph {
    assert_eq!(labels.len(), node_count);
    if let Some(ts) = edge_timestamps {
        assert_eq!(ts.len(), edges.len(), "edge_timestamps must match edges.len()");
    }
    if let Some(amts) = edge_amounts {
        assert_eq!(amts.len(), edges.len(), "edge_amounts must match edges.len()");
    }
    if let Some(ref codes) = node_codes {
        assert!(codes.is_empty() || codes.len() == node_count, "node_codes must be empty or match node_count");
    }
    if let Some(ref scores) = node_scores {
        assert!(scores.is_empty() || scores.len() == node_count, "node_scores must be empty or match node_count");
    }

    let mut counts = vec![0u64; node_count];
    let has_any_weight = edges.iter().any(|e| e.3.is_some());
    let has_any_ts = edge_timestamps.is_some_and(|ts| ts.iter().any(|&v| v != MISSING_TIMESTAMP));
    let has_any_amt = edge_amounts.is_some_and(|amts| amts.iter().any(|&v| v.is_finite()));

    for &(u, v, _, _) in edges {
        if u == v {
            continue;
        }
        counts[u as usize] += 1;
        counts[v as usize] += 1;
    }

    let mut off = Vec::with_capacity(node_count + 1);
    let mut sum = 0u64;
    for &c in &counts {
        off.push(sum);
        sum += c;
    }
    off.push(sum);

    #[expect(clippy::cast_possible_truncation, reason = "in-memory CSR arc count fits in usize")]
    let total_arcs = sum as usize;
    let mut adj = vec![0u32; total_arcs];
    let mut etype = vec![0u8; total_arcs];
    let mut arc_weights = if has_any_weight { vec![f32::NAN; total_arcs] } else { Vec::new() };
    let mut arc_timestamps = if has_any_ts { vec![MISSING_TIMESTAMP; total_arcs] } else { Vec::new() };
    let mut arc_amounts = if has_any_amt { vec![MISSING_AMOUNT; total_arcs] } else { Vec::new() };
    let mut cursor = off[..node_count].to_vec();

    for (edge_idx, &(u, v, t, w)) in edges.iter().enumerate() {
        if u == v {
            continue;
        }
        #[expect(clippy::cast_possible_truncation, reason = "in-memory CSR scatter offset fits in usize")]
        let pu = cursor[u as usize] as usize;
        cursor[u as usize] += 1;
        adj[pu] = v;
        etype[pu] = arc_code(t, true);

        #[expect(clippy::cast_possible_truncation, reason = "in-memory CSR scatter offset fits in usize")]
        let pv = cursor[v as usize] as usize;
        cursor[v as usize] += 1;
        adj[pv] = u;
        etype[pv] = arc_code(t, false);

        if has_any_weight {
            let val = match w {
                Some(v) => {
                    assert!(v.is_finite() && v > 0.0, "explicit edge weight must be finite and > 0.0, got {v}");
                    v
                }
                None => f32::NAN,
            };
            arc_weights[pu] = val;
            arc_weights[pv] = val;
        }
        if has_any_ts && let Some(ts) = edge_timestamps {
            let val = ts[edge_idx];
            arc_timestamps[pu] = val;
            arc_timestamps[pv] = val;
        }
        if has_any_amt && let Some(amts) = edge_amounts {
            let val = amts[edge_idx];
            let clean = if val.is_finite() { val } else { MISSING_AMOUNT };
            arc_amounts[pu] = clean;
            arc_amounts[pv] = clean;
        }
    }

    sort_csr_rows(&off, &mut adj, &mut etype, &mut arc_weights, &mut arc_timestamps, &mut arc_amounts);

    // Omit the redundant `degree` array when degrees match CSR arc counts (saves 4 B/node = 400 MiB at 100M).
    let degree = explicit_degrees.unwrap_or_default();
    let csr_off = CsrOff::from_u64_vec(off);
    let penalty = if schema.degree_penalty_alpha <= 0.0 || !schema.labels.iter().any(|l| l.penalized) {
        Vec::new()
    } else if degree.is_empty() {
        Graph::compute_penalties_from_off(schema, &csr_off, &labels)
    } else {
        Graph::compute_penalties(schema, &degree, &labels)
    };
    let codes_vec = node_codes.filter(|c| c.iter().any(|&v| v != UNSET_NODE_CODE)).unwrap_or_default();
    let scores_vec = node_scores.filter(|sc| sc.iter().any(|&v| v.is_finite())).map_or_default(|sc| {
        sc.into_iter().map(|v| if v.is_finite() { v } else { UNSET_NODE_SCORE }).collect::<Vec<f32>>()
    });

    Graph::from_csr_parts_with_hot_cols(
        schema,
        csr_off,
        adj.into(),
        etype.into(),
        arc_weights.into(),
        arc_timestamps.into(),
        arc_amounts.into(),
        degree.into(),
        labels.into(),
        penalty.into(),
        codes_vec.into(),
        scores_vec.into(),
        true,
    )
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
#[expect(clippy::cast_possible_truncation, reason = "in-memory CSR row offsets fit in usize")]
fn sort_csr_rows(
    off: &[ArcId],
    adj: &mut [NodeId],
    etype: &mut [u8],
    arc_weights: &mut [f32],
    arc_timestamps: &mut [i64],
    arc_amounts: &mut [f64],
) {
    let node_count = off.len().saturating_sub(1);
    let has_w = !arc_weights.is_empty();
    let has_ts = !arc_timestamps.is_empty();
    let has_amt = !arc_amounts.is_empty();

    if !has_w && !has_ts && !has_amt {
        let mut scratch: Vec<(u8, NodeId)> = Vec::new();
        for u in 0..node_count {
            let start = off[u] as usize;
            let end = off[u + 1] as usize;
            let len = end - start;
            if len <= 1 {
                continue;
            }
            if len == 2 {
                if (etype[start], adj[start]) > (etype[start + 1], adj[start + 1]) {
                    etype.swap(start, start + 1);
                    adj.swap(start, start + 1);
                }
                continue;
            }
            scratch.clear();
            scratch.reserve(len);
            for idx in start..end {
                scratch.push((etype[idx], adj[idx]));
            }
            scratch.sort_unstable();
            for (k, &(et, v)) in scratch.iter().enumerate() {
                etype[start + k] = et;
                adj[start + k] = v;
            }
        }
    } else if has_w && !has_ts && !has_amt {
        let mut scratch: Vec<(u8, NodeId, f32)> = Vec::new();
        for u in 0..node_count {
            let start = off[u] as usize;
            let end = off[u + 1] as usize;
            let len = end - start;
            if len <= 1 {
                continue;
            }
            if len == 2 {
                if (etype[start], adj[start]) > (etype[start + 1], adj[start + 1]) {
                    etype.swap(start, start + 1);
                    adj.swap(start, start + 1);
                    arc_weights.swap(start, start + 1);
                }
                continue;
            }
            scratch.clear();
            scratch.reserve(len);
            for idx in start..end {
                scratch.push((etype[idx], adj[idx], arc_weights[idx]));
            }
            scratch.sort_unstable_by_key(|a| (a.0, a.1));
            for (k, &(et, v, w)) in scratch.iter().enumerate() {
                etype[start + k] = et;
                adj[start + k] = v;
                arc_weights[start + k] = w;
            }
        }
    } else {
        let mut scratch: Vec<(u8, NodeId, f32, i64, f64)> = Vec::new();
        for u in 0..node_count {
            let start = off[u] as usize;
            let end = off[u + 1] as usize;
            let len = end - start;
            if len <= 1 {
                continue;
            }
            if len == 2 {
                if (etype[start], adj[start]) > (etype[start + 1], adj[start + 1]) {
                    etype.swap(start, start + 1);
                    adj.swap(start, start + 1);
                    if has_w {
                        arc_weights.swap(start, start + 1);
                    }
                    if has_ts {
                        arc_timestamps.swap(start, start + 1);
                    }
                    if has_amt {
                        arc_amounts.swap(start, start + 1);
                    }
                }
                continue;
            }
            scratch.clear();
            scratch.reserve(len);
            for idx in start..end {
                let w = if has_w { arc_weights[idx] } else { f32::NAN };
                let ts = if has_ts { arc_timestamps[idx] } else { MISSING_TIMESTAMP };
                let amt = if has_amt { arc_amounts[idx] } else { MISSING_AMOUNT };
                scratch.push((etype[idx], adj[idx], w, ts, amt));
            }
            scratch.sort_unstable_by_key(|a| (a.0, a.1));
            for (k, &(et, v, w, ts, amt)) in scratch.iter().enumerate() {
                etype[start + k] = et;
                adj[start + k] = v;
                if has_w {
                    arc_weights[start + k] = w;
                }
                if has_ts {
                    arc_timestamps[start + k] = ts;
                }
                if has_amt {
                    arc_amounts[start + k] = amt;
                }
            }
        }
    }
}

enum ArcColBuf {
    I64(String, Vec<i64>),
    U32(String, Vec<u32>),
    F32(String, Vec<f32>),
    F64(String, Vec<f64>),
}

/// Build a CSR [`Graph`] with both standard hot columns and arbitrary extensible `RGRAPH01`
/// named typed hot columns (node-aligned and/or edge/arc-aligned), keeping all arc-aligned
/// named columns strictly permuted in lockstep with sorted CSR rows.
///
/// # Panics
///
/// Panics if `labels.len() != node_count`, if any optional or named column length does not match
/// `edges.len()` / `node_count`, if any named column name is blank or duplicated, or if any
/// explicit edge weight is non-finite or `<= 0.0`.
#[must_use]
#[expect(
    clippy::too_many_lines,
    clippy::similar_names,
    reason = "CSR construction keeps row counting, scatter, and lockstep sorting of standard and named columns together"
)]
#[expect(
    clippy::too_many_arguments,
    reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
)]
pub fn build_csr_with_named_hot_cols(
    schema: &Schema,
    node_count: usize,
    labels: Vec<LabelId>,
    edges: &[(NodeId, NodeId, EdgeTypeId, Option<f32>)],
    explicit_degrees: Option<Vec<u32>>,
    edge_timestamps: Option<&[i64]>,
    edge_amounts: Option<&[f64]>,
    node_codes: Option<Vec<u32>>,
    node_scores: Option<Vec<f32>>,
    named_edge_cols: &[NamedEdgeHotInput],
    named_node_cols: Vec<NamedHotCol>,
) -> Graph {
    if named_edge_cols.is_empty() {
        let mut g = build_csr_with_hot_cols(
            schema,
            node_count,
            labels,
            edges,
            explicit_degrees,
            edge_timestamps,
            edge_amounts,
            node_codes,
            node_scores,
        );
        for col in named_node_cols {
            let res = g.add_named_hot_col(col);
            assert!(res.is_ok(), "valid named node hot column: {res:?}");
        }
        return g;
    }

    assert_eq!(labels.len(), node_count);
    for col in named_edge_cols {
        assert_eq!(col.len(), edges.len(), "named edge hot column '{}' length must match edges.len()", col.name());
    }
    if let Some(ts) = edge_timestamps {
        assert_eq!(ts.len(), edges.len(), "edge_timestamps must match edges.len()");
    }
    if let Some(amts) = edge_amounts {
        assert_eq!(amts.len(), edges.len(), "edge_amounts must match edges.len()");
    }

    let mut counts = vec![0u64; node_count];
    let has_any_weight = edges.iter().any(|e| e.3.is_some());
    let has_any_ts = edge_timestamps.is_some_and(|ts| ts.iter().any(|&v| v != MISSING_TIMESTAMP));
    let has_any_amt = edge_amounts.is_some_and(|amts| amts.iter().any(|&v| v.is_finite()));

    for &(u, v, _, _) in edges {
        if u == v {
            continue;
        }
        counts[u as usize] += 1;
        counts[v as usize] += 1;
    }

    let mut off = Vec::with_capacity(node_count + 1);
    let mut sum = 0u64;
    for &c in &counts {
        off.push(sum);
        sum += c;
    }
    off.push(sum);

    #[expect(clippy::cast_possible_truncation, reason = "in-memory CSR arc count fits in usize")]
    let total_arcs = sum as usize;
    let mut adj = vec![0u32; total_arcs];
    let mut etype = vec![0u8; total_arcs];
    let mut arc_weights = if has_any_weight { vec![f32::NAN; total_arcs] } else { Vec::new() };
    let mut arc_timestamps = if has_any_ts { vec![MISSING_TIMESTAMP; total_arcs] } else { Vec::new() };
    let mut arc_amounts = if has_any_amt { vec![MISSING_AMOUNT; total_arcs] } else { Vec::new() };

    let mut arc_named: Vec<ArcColBuf> = named_edge_cols
        .iter()
        .map(|c| match c {
            NamedEdgeHotInput::I64 { name, .. } => ArcColBuf::I64(name.clone(), vec![MISSING_TIMESTAMP; total_arcs]),
            NamedEdgeHotInput::U32 { name, .. } => ArcColBuf::U32(name.clone(), vec![UNSET_NODE_CODE; total_arcs]),
            NamedEdgeHotInput::F32 { name, .. } => ArcColBuf::F32(name.clone(), vec![UNSET_NODE_SCORE; total_arcs]),
            NamedEdgeHotInput::F64 { name, .. } => ArcColBuf::F64(name.clone(), vec![MISSING_AMOUNT; total_arcs]),
        })
        .collect();

    let mut cursor = off[..node_count].to_vec();
    for (edge_idx, &(u, v, t, w)) in edges.iter().enumerate() {
        if u == v {
            continue;
        }
        #[expect(clippy::cast_possible_truncation, reason = "in-memory CSR scatter offset fits in usize")]
        let pu = cursor[u as usize] as usize;
        cursor[u as usize] += 1;
        adj[pu] = v;
        etype[pu] = arc_code(t, true);

        #[expect(clippy::cast_possible_truncation, reason = "in-memory CSR scatter offset fits in usize")]
        let pv = cursor[v as usize] as usize;
        cursor[v as usize] += 1;
        adj[pv] = u;
        etype[pv] = arc_code(t, false);

        if has_any_weight {
            let val = match w {
                Some(v) => {
                    assert!(v.is_finite() && v > 0.0, "explicit edge weight must be finite and > 0.0, got {v}");
                    v
                }
                None => f32::NAN,
            };
            arc_weights[pu] = val;
            arc_weights[pv] = val;
        }
        if has_any_ts && let Some(ts) = edge_timestamps {
            let val = ts[edge_idx];
            arc_timestamps[pu] = val;
            arc_timestamps[pv] = val;
        }
        if has_any_amt && let Some(amts) = edge_amounts {
            let val = amts[edge_idx];
            let clean = if val.is_finite() { val } else { MISSING_AMOUNT };
            arc_amounts[pu] = clean;
            arc_amounts[pv] = clean;
        }
        for (src_col, dst_col) in named_edge_cols.iter().zip(&mut arc_named) {
            match (src_col, dst_col) {
                (NamedEdgeHotInput::I64 { values, .. }, ArcColBuf::I64(_, buf)) => {
                    buf[pu] = values[edge_idx];
                    buf[pv] = values[edge_idx];
                }
                (NamedEdgeHotInput::U32 { values, .. }, ArcColBuf::U32(_, buf)) => {
                    buf[pu] = values[edge_idx];
                    buf[pv] = values[edge_idx];
                }
                (NamedEdgeHotInput::F32 { values, .. }, ArcColBuf::F32(_, buf)) => {
                    let v = values[edge_idx];
                    let clean = if v.is_finite() { v } else { UNSET_NODE_SCORE };
                    buf[pu] = clean;
                    buf[pv] = clean;
                }
                (NamedEdgeHotInput::F64 { values, .. }, ArcColBuf::F64(_, buf)) => {
                    let v = values[edge_idx];
                    let clean = if v.is_finite() { v } else { MISSING_AMOUNT };
                    buf[pu] = clean;
                    buf[pv] = clean;
                }
                _ => unreachable!(),
            }
        }
    }

    // Sort each CSR row by `(etype, adj)` and apply the exact same permutation to all arc columns.
    let mut order: Vec<(u8, NodeId, usize)> = Vec::new();
    let mut tmp_adj: Vec<NodeId> = Vec::new();
    let mut tmp_et: Vec<u8> = Vec::new();
    let mut tmp_w: Vec<f32> = Vec::new();
    let mut tmp_ts: Vec<i64> = Vec::new();
    let mut tmp_amt: Vec<f64> = Vec::new();
    let mut tmp_i64: Vec<i64> = Vec::new();
    let mut tmp_u32: Vec<u32> = Vec::new();
    let mut tmp_f32: Vec<f32> = Vec::new();
    let mut tmp_f64: Vec<f64> = Vec::new();

    for u in 0..node_count {
        #[expect(clippy::cast_possible_truncation, reason = "in-memory CSR row offsets fit in usize")]
        let (start, end) = (off[u] as usize, off[u + 1] as usize);
        let len = end - start;
        if len <= 1 {
            continue;
        }
        order.clear();
        order.reserve(len);
        for idx in start..end {
            order.push((etype[idx], adj[idx], idx));
        }
        order.sort_unstable_by_key(|a| (a.0, a.1));

        tmp_adj.clear();
        tmp_et.clear();
        for &(et, v, _) in &order {
            tmp_et.push(et);
            tmp_adj.push(v);
        }
        etype[start..end].copy_from_slice(&tmp_et);
        adj[start..end].copy_from_slice(&tmp_adj);

        if has_any_weight {
            tmp_w.clear();
            for &(_, _, old) in &order {
                tmp_w.push(arc_weights[old]);
            }
            arc_weights[start..end].copy_from_slice(&tmp_w);
        }
        if has_any_ts {
            tmp_ts.clear();
            for &(_, _, old) in &order {
                tmp_ts.push(arc_timestamps[old]);
            }
            arc_timestamps[start..end].copy_from_slice(&tmp_ts);
        }
        if has_any_amt {
            tmp_amt.clear();
            for &(_, _, old) in &order {
                tmp_amt.push(arc_amounts[old]);
            }
            arc_amounts[start..end].copy_from_slice(&tmp_amt);
        }
        for col in &mut arc_named {
            match col {
                ArcColBuf::I64(_, buf) => {
                    tmp_i64.clear();
                    for &(_, _, old) in &order {
                        tmp_i64.push(buf[old]);
                    }
                    buf[start..end].copy_from_slice(&tmp_i64);
                }
                ArcColBuf::U32(_, buf) => {
                    tmp_u32.clear();
                    for &(_, _, old) in &order {
                        tmp_u32.push(buf[old]);
                    }
                    buf[start..end].copy_from_slice(&tmp_u32);
                }
                ArcColBuf::F32(_, buf) => {
                    tmp_f32.clear();
                    for &(_, _, old) in &order {
                        tmp_f32.push(buf[old]);
                    }
                    buf[start..end].copy_from_slice(&tmp_f32);
                }
                ArcColBuf::F64(_, buf) => {
                    tmp_f64.clear();
                    for &(_, _, old) in &order {
                        tmp_f64.push(buf[old]);
                    }
                    buf[start..end].copy_from_slice(&tmp_f64);
                }
            }
        }
    }

    let degree = explicit_degrees.unwrap_or_default();
    let csr_off = CsrOff::from_u64_vec(off);
    let penalty = if schema.degree_penalty_alpha <= 0.0 || !schema.labels.iter().any(|l| l.penalized) {
        Vec::new()
    } else if degree.is_empty() {
        Graph::compute_penalties_from_off(schema, &csr_off, &labels)
    } else {
        Graph::compute_penalties(schema, &degree, &labels)
    };
    let codes_vec = node_codes.filter(|c| c.iter().any(|&v| v != UNSET_NODE_CODE)).unwrap_or_default();
    let scores_vec = node_scores.filter(|sc| sc.iter().any(|&v| v.is_finite())).map_or_default(|sc| {
        sc.into_iter().map(|v| if v.is_finite() { v } else { UNSET_NODE_SCORE }).collect::<Vec<f32>>()
    });

    let mut g = Graph::from_csr_parts_with_hot_cols(
        schema,
        csr_off,
        adj.into(),
        etype.into(),
        arc_weights.into(),
        arc_timestamps.into(),
        arc_amounts.into(),
        degree.into(),
        labels.into(),
        penalty.into(),
        codes_vec.into(),
        scores_vec.into(),
        true,
    );
    for col in arc_named {
        let named = match col {
            ArcColBuf::I64(name, v) => NamedHotCol { name, scope: HotColScope::Arc, data: HotColData::I64(v.into()) },
            ArcColBuf::U32(name, v) => NamedHotCol { name, scope: HotColScope::Arc, data: HotColData::U32(v.into()) },
            ArcColBuf::F32(name, v) => NamedHotCol { name, scope: HotColScope::Arc, data: HotColData::F32(v.into()) },
            ArcColBuf::F64(name, v) => NamedHotCol { name, scope: HotColScope::Arc, data: HotColData::F64(v.into()) },
        };
        let res = g.add_named_hot_col(named);
        assert!(res.is_ok(), "valid named arc hot column: {res:?}");
    }
    for col in named_node_cols {
        let res = g.add_named_hot_col(col);
        assert!(res.is_ok(), "valid named node hot column: {res:?}");
    }
    g
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_csr_sorts_rows_and_preserves_weights() {
        let mut schema = Schema::new(0.0);
        let lbl = schema.add_label("N", false).unwrap();
        let e0 = schema.add_edge_type("E0", 1.0, false).unwrap();
        let e1 = schema.add_edge_type("E1", 2.0, false).unwrap();
        let e2 = schema.add_edge_type("E2", 3.0, false).unwrap();

        let edges = vec![
            (0, 4, e2, Some(2.4)),
            (0, 2, e0, Some(0.2)),
            (3, 0, e1, Some(1.3)),
            (0, 1, e0, None),
            (1, 0, e0, Some(0.9)),
            (0, 3, e2, Some(2.3)),
            (0, 2, e0, Some(0.25)),
        ];
        let g = build_csr(&schema, 5, vec![lbl; 5], &edges, None);
        assert!(g.is_sorted_csr());

        // Verify every node's CSR slice is sorted by `(etype_code, adj)`.
        for u in 0..5u32 {
            let range = g.arcs(u);
            for a in range.start..range.end.saturating_sub(1) {
                let lhs = (g.raw_etype()[a], g.raw_adj()[a]);
                let rhs = (g.raw_etype()[a + 1], g.raw_adj()[a + 1]);
                assert!(lhs <= rhs, "node {u} unsorted at {a}: {lhs:?} > {rhs:?}");
            }
        }

        // Verify `arcs_of_code` slices exact ranges and preserves explicit weights.
        let fwd_e0 = g.arcs_of_code(0, arc_code(e0, true));
        assert_eq!(fwd_e0.len(), 3);
        let targets: Vec<NodeId> = fwd_e0.clone().map(|a| g.arc_target(a).unwrap()).collect();
        assert_eq!(targets, vec![1, 2, 2]);
        assert_eq!(g.arc_explicit_weight(fwd_e0.start), None);
        let mut w_for_2 = vec![g.arc_explicit_weight(fwd_e0.start + 1), g.arc_explicit_weight(fwd_e0.start + 2)];
        w_for_2.sort_by(|a, b| a.unwrap().total_cmp(&b.unwrap()));
        assert_eq!(w_for_2, vec![Some(0.2), Some(0.25)]);

        let rev_e1 = g.arcs_of_code(0, arc_code(e1, false));
        assert_eq!(rev_e1.len(), 1);
        assert_eq!(g.arc_target(rev_e1.start), Some(3));
        assert_eq!(g.arc_explicit_weight(rev_e1.start), Some(1.3));

        // Empty code returns empty range.
        assert!(g.arcs_of_code(0, arc_code(e1, true)).is_empty());

        // Compare `find_arc_exact` on sorted vs unsorted mode across all queries.
        let mut unsorted = build_csr(&schema, 5, vec![lbl; 5], &edges, None);
        unsorted.set_sorted_csr_for_test(false);
        assert!(!unsorted.is_sorted_csr());
        for u in 0..5u32 {
            for v in 0..5u32 {
                for et in [e0, e1, e2] {
                    for fwd in [false, true] {
                        assert_eq!(
                            g.find_arc_exact(u, v, et, fwd),
                            unsorted.find_arc_exact(u, v, et, fwd),
                            "mismatch for ({u}, {v}, {et}, {fwd})"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn endpoint_penalty_lut_and_weights_match_exact_formula() {
        let mut schema = Schema::new(0.5);
        schema.tie_break_eps = 0.0;
        let unpen = schema.add_label("Person", false).unwrap();
        let pen_lbl = schema.add_label("Company", true).unwrap();
        let e_def = schema.add_edge_type("DEF", 1.0, false).unwrap();
        let e_tgt = schema.add_edge_type("TGT", 2.0, true).unwrap();
        let e_both = schema.add_edge_type("BOTH", 3.0, false).unwrap();
        schema.set_edge_type_endpoint_penalty(e_tgt, EndpointPenalty::Target).unwrap();
        schema.set_edge_type_endpoint_penalty(e_both, EndpointPenalty::Both).unwrap();

        // Explicit degrees exercise both LUT (< 4096) and fallback (>= 4096).
        let edges = vec![(0, 1, e_def, None), (0, 1, e_tgt, None), (0, 1, e_both, None), (1, 2, e_tgt, None)];
        let g = build_csr(&schema, 3, vec![unpen, unpen, pen_lbl], &edges, Some(vec![10, 5000, 100]));

        assert_eq!(g.endpoint_pen_target_mask(), 1u64 << e_tgt);
        assert_eq!(g.endpoint_pen_both_mask(), 1u64 << e_both);
        assert_eq!(g.endpoint_pen_any_mask(), (1u64 << e_tgt) | (1u64 << e_both));
        assert!(g.has_penalties());

        #[expect(clippy::cast_possible_truncation, reason = "test checks exact f32 penalty representation")]
        let (p10, p5000, p100) =
            ((0.5 * 11.0f64.ln()) as f32, (0.5 * 5001.0f64.ln()) as f32, (0.5 * 101.0f64.ln()) as f32);
        assert_eq!(g.penalty_of_degree(10).to_bits(), p10.to_bits());
        assert_eq!(g.penalty_of_degree(5000).to_bits(), p5000.to_bits());
        assert_eq!(g.penalty_of_degree(100).to_bits(), p100.to_bits());

        // DEF (unpen -> unpen): penalty = 0.0
        let a_def_fwd = g.find_arc_exact(0, 1, e_def, true).unwrap();
        let a_def_rev = g.find_arc_exact(1, 0, e_def, false).unwrap();
        assert!((g.arc_weight(0, a_def_fwd).unwrap() - 1.0).abs() < 1e-9);
        assert!((g.arc_weight(1, a_def_rev).unwrap() - 1.0).abs() < 1e-9);

        // TGT (0 -> 1, stored target is 1 with deg=5000): both directions incur p5000!
        let a_tgt_fwd = g.find_arc_exact(0, 1, e_tgt, true).unwrap();
        let a_tgt_rev = g.find_arc_exact(1, 0, e_tgt, false).unwrap();
        let view = g.view(schema.all_edge_types_mask(), 100_000, Direction::Undirected);
        assert!((g.arc_weight(0, a_tgt_fwd).unwrap() - (2.0 + f64::from(p5000))).abs() < 1e-6);
        assert!((g.arc_weight(1, a_tgt_rev).unwrap() - (2.0 + f64::from(p5000))).abs() < 1e-6);
        assert!((view.reverse_arc_weight(0, a_tgt_fwd).unwrap() - (2.0 + f64::from(p5000))).abs() < 1e-6);
        assert!((view.reverse_arc_weight(1, a_tgt_rev).unwrap() - (2.0 + f64::from(p5000))).abs() < 1e-6);

        // TGT (1 -> 2, stored target is 2 [pen_lbl, deg=100], source 1 is unpen [deg=5000]):
        // Only stored target (2) is penalized, NOT source (1)!
        let second_tgt_fwd = g.find_arc_exact(1, 2, e_tgt, true).unwrap();
        let second_tgt_rev = g.find_arc_exact(2, 1, e_tgt, false).unwrap();
        assert!((g.arc_weight(1, second_tgt_fwd).unwrap() - (2.0 + f64::from(p100))).abs() < 1e-6);
        assert!((g.arc_weight(2, second_tgt_rev).unwrap() - (2.0 + f64::from(p100))).abs() < 1e-6);

        // BOTH (0 -> 1): max(p10, p5000) = p5000.
        let a_both_fwd = g.find_arc_exact(0, 1, e_both, true).unwrap();
        let a_both_rev = g.find_arc_exact(1, 0, e_both, false).unwrap();
        assert!((g.arc_weight(0, a_both_fwd).unwrap() - (3.0 + f64::from(p5000))).abs() < 1e-6);
        assert!((g.arc_weight(1, a_both_rev).unwrap() - (3.0 + f64::from(p5000))).abs() < 1e-6);
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "multi-step routine kept inline for sequential readability and performance"
    )]
    fn from_u32_regions_zero_copy_and_validation() {
        let mut schema = Schema::new(0.5);
        let l = schema.add_label("N", false).unwrap();
        let e = schema.add_edge_type("E", 1.5, false).unwrap();
        let off = Region::from(vec![0u32, 1, 2]);
        let adj = Region::from(vec![1u32, 0]);
        let etype = Region::from(vec![arc_code(e, true), arc_code(e, false)]);
        let degree = Region::from(vec![1u32, 1]);
        let label = Region::from(vec![l, l]);
        let penalty = Region::from(vec![0.0f32, 0.0]);
        let g = Graph::from_u32_regions(&schema, off, adj, etype, degree, label, penalty, false).unwrap();
        assert_eq!(g.node_count(), 2);
        assert_eq!(g.arc_count(), 2);
        assert!(g.find_arc_exact(0, 1, e, true).is_some());

        // Reject off[0] != 0
        assert!(
            Graph::from_u32_regions(
                &schema,
                Region::from(vec![1u32, 2]),
                Region::from(vec![1u32, 0]),
                Region::from(vec![0u8, 0]),
                Region::default(),
                Region::from(vec![l]),
                Region::from(vec![0.0f32]),
                false,
            )
            .is_err()
        );
        // Reject mismatched off[n] != adj.len()
        assert!(
            Graph::from_u32_regions(
                &schema,
                Region::from(vec![0u32, 1]),
                Region::from(vec![0u32, 0]),
                Region::from(vec![0u8, 0]),
                Region::default(),
                Region::from(vec![l]),
                Region::from(vec![0.0f32]),
                false,
            )
            .is_err()
        );
        // Reject non-monotonic off
        assert!(
            Graph::from_u32_regions(
                &schema,
                Region::from(vec![0u32, 2, 1, 2]),
                Region::from(vec![0u32, 1]),
                Region::from(vec![arc_code(e, true), arc_code(e, false)]),
                Region::default(),
                Region::from(vec![l, l, l]),
                Region::from(vec![0.0f32; 3]),
                false,
            )
            .is_err()
        );
        // Reject out-of-bounds adj target
        assert!(
            Graph::from_u32_regions(
                &schema,
                Region::from(vec![0u32, 1, 1]),
                Region::from(vec![99u32]),
                Region::from(vec![arc_code(e, true)]),
                Region::default(),
                Region::from(vec![l, l]),
                Region::from(vec![0.0f32; 2]),
                false,
            )
            .is_err()
        );
        // Reject reserved bit 6 (0x40) or undefined edge type in etype
        assert!(
            Graph::from_u32_regions(
                &schema,
                Region::from(vec![0u32, 1, 1]),
                Region::from(vec![1u32]),
                Region::from(vec![0x40 | arc_code(e, true)]),
                Region::default(),
                Region::from(vec![l, l]),
                Region::from(vec![0.0f32; 2]),
                false,
            )
            .is_err()
        );
        assert!(
            Graph::from_u32_regions(
                &schema,
                Region::from(vec![0u32, 1, 1]),
                Region::from(vec![1u32]),
                Region::from(vec![arc_code(5, true)]),
                Region::default(),
                Region::from(vec![l, l]),
                Region::from(vec![0.0f32; 2]),
                false,
            )
            .is_err()
        );
        // Reject negative or NaN penalty
        assert!(
            Graph::from_u32_regions(
                &schema,
                Region::from(vec![0u32, 0]),
                Region::default(),
                Region::default(),
                Region::default(),
                Region::from(vec![l]),
                Region::from(vec![-0.1f32]),
                false,
            )
            .is_err()
        );
    }

    #[derive(Clone, Copy)]
    struct SymBlockPair(NodeId, NodeId);
    impl HopFilter for SymBlockPair {
        fn allow_hop(&self, _g: &Graph, u: NodeId, v: NodeId, _arc: usize, _t: EdgeTypeId, _fwd: bool) -> bool {
            !((u == self.0 && v == self.1) || (u == self.1 && v == self.0))
        }

        fn is_symmetric(&self) -> bool {
            true
        }
    }

    #[derive(Clone, Copy)]
    struct AsymBlockPair(NodeId, NodeId);
    impl HopFilter for AsymBlockPair {
        fn allow_hop(&self, _g: &Graph, u: NodeId, v: NodeId, _arc: usize, _t: EdgeTypeId, _fwd: bool) -> bool {
            !(u == self.0 && v == self.1)
        }
    }

    #[test]
    fn symmetric_hop_filter_keeps_view_reversible_and_matches_reverse_check() {
        let mut s = Schema::new(0.0);
        let l = s.add_label("N", false).unwrap();
        let e = s.add_edge_type("E", 1.0, false).unwrap();
        let g = build_csr(&s, 3, vec![l; 3], &[(0, 1, e, None), (1, 2, e, None)], None);

        let sym_view = g.view(s.all_edge_types_mask(), 100, Direction::Undirected).with_filter(SymBlockPair(0, 1));
        assert!(sym_view.is_reversible());
        let arc_10 = g.find_arc_exact(1, 0, e, false).unwrap();
        let arc_21 = g.find_arc_exact(2, 1, e, false).unwrap();
        assert!(!sym_view.hop_allowed_reverse(1, 0, arc_10, true, false));
        assert!(sym_view.hop_allowed_reverse(2, 1, arc_21, false, true));

        let asym_view = g.view(s.all_edge_types_mask(), 100, Direction::Undirected).with_filter(AsymBlockPair(0, 1));
        assert!(!asym_view.is_reversible());
        assert!(!asym_view.hop_allowed_reverse(1, 0, arc_10, true, false));
    }

    #[test]
    fn random_arc_accessors_return_none_on_compressed_and_oob() {
        let mut s = Schema::new(0.0);
        let l = s.add_label("N", false).unwrap();
        let e = s.add_edge_type("E", 1.0, false).unwrap();
        let flat = build_csr(&s, 2, vec![l; 2], &[(0, 1, e, None)], None);
        assert_eq!(flat.arc_target(0), Some(1));
        assert_eq!(flat.arc_type(0), Some(e));
        assert_eq!(flat.arc_forward(0), Some(true));
        assert!(flat.arc_weight(0, 0).is_some());
        assert_eq!(flat.arc_target(99), None);
        assert_eq!(flat.arc_type(99), None);
        assert_eq!(flat.arc_forward(99), None);
        assert_eq!(flat.arc_weight(0, 99), None);

        let flat_view = flat.view(s.all_edge_types_mask(), 100, Direction::Undirected);
        assert!(flat_view.reverse_arc_weight(0, 0).is_some());
        assert_eq!(flat_view.reverse_arc_weight(0, 99), None);
        assert!(!flat_view.hop_allowed(0, 1, 99, true, true));
        assert!(!flat_view.hop_allowed_reverse(1, 0, 99, true, true));
        assert_eq!(flat.arc_explicit_weight(99), None);
        assert_eq!(flat.arc_timestamp(99), None);
        assert_eq!(flat.arc_amount(99), None);
        assert_eq!(flat.node_hot_code(99), UNSET_NODE_CODE);
        assert_eq!(flat.node_hot_score(99), None);

        let comp = Graph::from_storage_parts(
            &s,
            CsrStorage::Compressed {
                byte_off: CsrOff::from_u64_vec(vec![0, 0, 0]),
                data: Region::default(),
                arc_off: None,
                arc_count: 0,
            },
            Region::default(),
            Region::default(),
            Region::default(),
            Region::default(),
            vec![l; 2].into(),
            Region::default(),
            Region::default(),
            Region::default(),
            true,
            None,
        );
        let comp_view = comp.view(s.all_edge_types_mask(), 100, Direction::Undirected);
        assert_eq!(comp.arc_target(0), None);
        assert_eq!(comp.arc_type(0), None);
        assert_eq!(comp.arc_forward(0), None);
        assert_eq!(comp.arc_weight(0, 0), None);
        assert_eq!(comp_view.reverse_arc_weight(0, 0), None);
        assert!(!comp_view.hop_allowed(0, 1, 0, true, true));
        assert!(!comp_view.hop_allowed_reverse(1, 0, 0, true, true));
    }
}
