//! Bounded CDC delta overlay composited transparently on top of an immutable CSR [`Graph`](crate::Graph).
//!
//! [`DeltaOverlay`] holds recent edge additions, base-edge tombstones, and node attribute patches
//! without mutating the underlying memory-mapped snapshot. Passing a delta to
//! [`View::with_delta`](crate::View::with_delta) makes path search, Yen's `k`-shortest,
//! enumeration, expansion, reachability, meeting points, cycles, PPR, temporal queries, and
//! weakly connected components see live CDC mutations with zero overhead when the overlay is empty.

use std::collections::BTreeMap;
use std::fmt;

use crate::attrs::AttrValue;
use crate::graph::{FORWARD, NodeId, TYPE_MASK, arc_code};
use crate::hash::{FastMap, FastSet};
use crate::hot_cols::MISSING_TIMESTAMP;
use crate::schema::{EdgeTypeId, MAX_EDGE_TYPES};

/// A single directed edge addition stored in a [`DeltaOverlay`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DeltaEdge {
    pub from: NodeId,
    pub to: NodeId,
    pub edge_type: EdgeTypeId,
    pub weight: Option<f32>,
    pub timestamp: Option<i64>,
    pub amount: Option<f64>,
}

impl DeltaEdge {
    /// Construct a minimal delta edge without explicit weight or hot attributes.
    #[must_use]
    pub const fn new(from: NodeId, to: NodeId, edge_type: EdgeTypeId) -> Self {
        Self { from, to, edge_type, weight: None, timestamp: None, amount: None }
    }

    /// Attach an explicit positive finite weight to this edge.
    #[must_use]
    pub const fn with_weight(mut self, weight: f32) -> Self {
        self.weight = Some(weight);
        self
    }

    /// Attach a hot edge timestamp.
    #[must_use]
    pub const fn with_timestamp(mut self, timestamp: i64) -> Self {
        self.timestamp = Some(timestamp);
        self
    }

    /// Attach a hot edge monetary/numeric amount.
    #[must_use]
    pub const fn with_amount(mut self, amount: f64) -> Self {
        self.amount = Some(amount);
        self
    }
}

/// One half-arc stored in [`DeltaOverlay`]'s per-node adjacency list (forward at `from`, reverse at `to`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DeltaArc {
    pub target: NodeId,
    pub code: u8,
    pub weight: Option<f32>,
    pub timestamp: Option<i64>,
    pub amount: Option<f64>,
}

impl DeltaArc {
    #[must_use]
    #[inline]
    pub const fn edge_type(self) -> EdgeTypeId {
        self.code & TYPE_MASK
    }

    #[must_use]
    #[inline]
    pub const fn is_forward(self) -> bool {
        (self.code & FORWARD) != 0
    }
}

/// Default byte cap on cumulative patched node attribute keys and values (64 MiB).
pub const DEFAULT_MAX_NODE_ATTR_BYTES: usize = 64 * 1024 * 1024;

#[inline]
fn attr_entry_bytes(key: &str, value: &AttrValue) -> usize {
    let val_bytes = match value {
        AttrValue::String(s) => std::mem::size_of::<AttrValue>() + s.len(),
        AttrValue::Int(_) | AttrValue::Float(_) | AttrValue::Bool(_) => std::mem::size_of::<AttrValue>(),
    };
    std::mem::size_of::<String>() + key.len() + val_bytes
}

/// Capacity caps bounding memory consumption of a [`DeltaOverlay`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeltaLimits {
    pub max_added_edges: usize,
    pub max_deleted_edges: usize,
    pub max_patched_nodes: usize,
    pub max_node_attr_bytes: usize,
}

impl Default for DeltaLimits {
    fn default() -> Self {
        Self {
            max_added_edges: 100_000,
            max_deleted_edges: 100_000,
            max_patched_nodes: 100_000,
            max_node_attr_bytes: DEFAULT_MAX_NODE_ATTR_BYTES,
        }
    }
}

/// Summary statistics of a [`DeltaOverlay`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeltaStats {
    pub revision: u64,
    pub added_edges: usize,
    pub deleted_edges: usize,
    pub patched_nodes: usize,
    pub max_added_edges: usize,
    pub max_deleted_edges: usize,
    pub max_patched_nodes: usize,
}

/// Error returned when a [`DeltaOverlay`] mutation violates validation rules or capacity caps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeltaError {
    /// Edge parameters failed validation (self-loop, invalid edge type, non-positive/NaN weight, NaN amount).
    InvalidEdge(String),
    /// Overlay reached one of its configured capacity limits.
    CapacityExceeded { kind: &'static str, limit: usize },
}

impl fmt::Display for DeltaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEdge(msg) => write!(f, "invalid delta edge: {msg}"),
            Self::CapacityExceeded { kind, limit } => {
                write!(f, "delta overlay capacity exceeded for {kind} (limit {limit})")
            }
        }
    }
}

impl std::error::Error for DeltaError {}

/// Bounded, immutable-snapshot-friendly CDC delta overlay.
///
/// Tracks:
/// - **Added edges** indexed by endpoint (`from` forward arc + `to` reverse arc) so traversal
///   at any node `u` is O(1) lookup + scan of `u`'s delta arcs.
/// - **Deleted edges** (`deleted_edges`) stored as canonical directed `(from, to, edge_type)`
///   tombstones that suppress matching base CSR arcs. Calling [`Self::delete_edge`] also removes
///   any previously added delta edges matching `(from, to, edge_type)`.
/// - **Node attribute patches** (`node_attr_patches`) overlaid on top of cold snapshot attributes
///   during hydration (`includeAttrs`).
#[derive(Debug, Clone)]
pub struct DeltaOverlay {
    adj: FastMap<NodeId, Vec<DeltaArc>>,
    added_edge_count: usize,
    deleted_edges: FastSet<(NodeId, NodeId, EdgeTypeId)>,
    node_attr_patches: FastMap<NodeId, BTreeMap<String, AttrValue>>,
    node_attr_bytes: usize,
    limits: DeltaLimits,
    revision: u64,
    min_explicit_weight: f64,
}

impl Default for DeltaOverlay {
    fn default() -> Self {
        Self::new()
    }
}

impl DeltaOverlay {
    /// Create an empty delta overlay with [`DeltaLimits::default`].
    #[must_use]
    pub fn new() -> Self {
        Self::with_limits(DeltaLimits::default())
    }

    /// Create an empty delta overlay with custom capacity caps.
    #[must_use]
    pub fn with_limits(limits: DeltaLimits) -> Self {
        Self {
            adj: FastMap::default(),
            added_edge_count: 0,
            deleted_edges: FastSet::default(),
            node_attr_patches: FastMap::default(),
            node_attr_bytes: 0,
            limits,
            revision: 0,
            min_explicit_weight: f64::INFINITY,
        }
    }

    /// Configured capacity limits.
    #[must_use]
    #[inline]
    pub const fn limits(&self) -> DeltaLimits {
        self.limits
    }

    /// Strictly monotonic revision counter incremented on every mutation.
    #[must_use]
    #[inline]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    /// Number of active added edges in this overlay.
    #[must_use]
    #[inline]
    pub const fn added_edge_count(&self) -> usize {
        self.added_edge_count
    }

    /// Number of tombstoned base edges in this overlay.
    #[must_use]
    #[inline]
    pub fn deleted_edge_count(&self) -> usize {
        self.deleted_edges.len()
    }

    /// Number of nodes with attribute patches in this overlay.
    #[must_use]
    #[inline]
    pub fn patched_node_count(&self) -> usize {
        self.node_attr_patches.len()
    }

    /// Cumulative approximate byte footprint of patched node attribute keys and values.
    #[must_use]
    #[inline]
    pub const fn node_attr_bytes(&self) -> usize {
        self.node_attr_bytes
    }

    /// Returns `true` when there are no added edges, tombstones, or node attribute patches.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.added_edge_count == 0 && self.deleted_edges.is_empty() && self.node_attr_patches.is_empty()
    }

    /// Returns `true` when there are edge additions or tombstones affecting graph traversal.
    #[must_use]
    #[inline]
    pub fn has_topology_changes(&self) -> bool {
        self.added_edge_count > 0 || !self.deleted_edges.is_empty()
    }

    /// Minimum positive explicit edge weight among added delta edges (`f64::INFINITY` if none).
    #[must_use]
    #[inline]
    pub const fn min_explicit_weight(&self) -> f64 {
        self.min_explicit_weight
    }

    /// Return current [`DeltaStats`].
    #[must_use]
    pub fn stats(&self) -> DeltaStats {
        DeltaStats {
            revision: self.revision,
            added_edges: self.added_edge_count,
            deleted_edges: self.deleted_edges.len(),
            patched_nodes: self.node_attr_patches.len(),
            max_added_edges: self.limits.max_added_edges,
            max_deleted_edges: self.limits.max_deleted_edges,
            max_patched_nodes: self.limits.max_patched_nodes,
        }
    }

    /// Add an edge to the delta overlay.
    ///
    /// Note: base-CSR tombstones in `deleted_edges` only suppress base CSR arcs, so deleting a
    /// base edge `(u, v, et)` and then adding a replacement `(u, v, et)` cleanly replaces it.
    ///
    /// # Errors
    ///
    /// Returns [`DeltaError::InvalidEdge`] if the edge is a self-loop or has invalid type/weight/amount,
    /// or [`DeltaError::CapacityExceeded`] if the added-edge limit would be exceeded.
    pub fn add_edge(&mut self, edge: DeltaEdge) -> Result<(), DeltaError> {
        if edge.from == edge.to {
            return Err(DeltaError::InvalidEdge("self-loops (from == to) are not supported".into()));
        }
        if (edge.edge_type as usize) >= MAX_EDGE_TYPES {
            return Err(DeltaError::InvalidEdge(format!(
                "edge type id {} exceeds maximum {}",
                edge.edge_type,
                MAX_EDGE_TYPES - 1
            )));
        }
        if let Some(w) = edge.weight
            && (!w.is_finite() || w <= 0.0)
        {
            return Err(DeltaError::InvalidEdge(format!("edge weight must be finite and > 0, got {w}")));
        }
        if let Some(a) = edge.amount
            && !a.is_finite()
        {
            return Err(DeltaError::InvalidEdge(format!("edge amount must be finite, got {a}")));
        }
        if self.added_edge_count >= self.limits.max_added_edges {
            return Err(DeltaError::CapacityExceeded { kind: "added_edges", limit: self.limits.max_added_edges });
        }
        let ts = edge.timestamp.filter(|&t| t != MISSING_TIMESTAMP);
        let fwd = DeltaArc {
            target: edge.to,
            code: arc_code(edge.edge_type, true),
            weight: edge.weight,
            timestamp: ts,
            amount: edge.amount,
        };
        let rev = DeltaArc {
            target: edge.from,
            code: arc_code(edge.edge_type, false),
            weight: edge.weight,
            timestamp: ts,
            amount: edge.amount,
        };
        self.adj.entry(edge.from).or_default().push(fwd);
        self.adj.entry(edge.to).or_default().push(rev);
        self.added_edge_count += 1;
        if let Some(w) = edge.weight {
            self.min_explicit_weight = self.min_explicit_weight.min(f64::from(w));
        }
        self.revision = self.revision.saturating_add(1);
        Ok(())
    }

    /// Tombstone `(from, to, edge_type)` in the base snapshot and remove any matching added delta edges.
    ///
    /// # Errors
    ///
    /// Returns [`DeltaError::InvalidEdge`] if `edge_type` is out of range or
    /// [`DeltaError::CapacityExceeded`] if the tombstone limit would be exceeded.
    pub fn delete_edge(&mut self, from: NodeId, to: NodeId, edge_type: EdgeTypeId) -> Result<(), DeltaError> {
        if (edge_type as usize) >= MAX_EDGE_TYPES {
            return Err(DeltaError::InvalidEdge(format!(
                "edge type id {edge_type} exceeds maximum {}",
                MAX_EDGE_TYPES - 1
            )));
        }
        let key = (from, to, edge_type);
        if !self.deleted_edges.contains(&key) && self.deleted_edges.len() >= self.limits.max_deleted_edges {
            return Err(DeltaError::CapacityExceeded { kind: "deleted_edges", limit: self.limits.max_deleted_edges });
        }

        // Remove any matching delta-added arcs at both endpoints.
        let fwd_code = arc_code(edge_type, true);
        let rev_code = arc_code(edge_type, false);
        let mut removed = 0usize;
        let mut removed_min_weight = false;
        let cur_min_weight = self.min_explicit_weight;
        if let Some(list) = self.adj.get_mut(&from) {
            let before = list.len();
            list.retain(|a| {
                let drop_it = a.target == to && a.code == fwd_code;
                if drop_it
                    && let Some(w) = a.weight
                    && f64::from(w) <= cur_min_weight
                {
                    removed_min_weight = true;
                }
                !drop_it
            });
            removed = before - list.len();
            if list.is_empty() {
                self.adj.remove(&from);
            }
        }
        if removed > 0 {
            if let Some(list) = self.adj.get_mut(&to) {
                list.retain(|a| !(a.target == from && a.code == rev_code));
                if list.is_empty() {
                    self.adj.remove(&to);
                }
            }
            self.added_edge_count = self.added_edge_count.saturating_sub(removed);
            if removed_min_weight {
                self.recompute_min_explicit_weight();
            }
        }

        let inserted = self.deleted_edges.insert(key);
        if inserted || removed > 0 {
            self.revision = self.revision.saturating_add(1);
        }
        Ok(())
    }

    /// Patch a single attribute on `node`.
    ///
    /// # Errors
    ///
    /// Returns [`DeltaError::CapacityExceeded`] if node-count or attribute-byte limits would be exceeded.
    pub fn patch_node_attr(&mut self, node: NodeId, key: String, value: AttrValue) -> Result<(), DeltaError> {
        if !self.node_attr_patches.contains_key(&node) && self.node_attr_patches.len() >= self.limits.max_patched_nodes
        {
            return Err(DeltaError::CapacityExceeded { kind: "patched_nodes", limit: self.limits.max_patched_nodes });
        }
        let old_bytes = self
            .node_attr_patches
            .get(&node)
            .and_then(|m| m.get(&key))
            .map_or(0, |old_v| attr_entry_bytes(&key, old_v));
        let new_bytes = attr_entry_bytes(&key, &value);
        let projected = self.node_attr_bytes.saturating_sub(old_bytes).saturating_add(new_bytes);
        if projected > self.limits.max_node_attr_bytes {
            return Err(DeltaError::CapacityExceeded {
                kind: "node_attr_bytes",
                limit: self.limits.max_node_attr_bytes,
            });
        }
        self.node_attr_patches.entry(node).or_default().insert(key, value);
        self.node_attr_bytes = projected;
        self.revision = self.revision.saturating_add(1);
        Ok(())
    }

    /// Merge a map of attribute patches onto `node`.
    ///
    /// # Errors
    ///
    /// Returns [`DeltaError::CapacityExceeded`] if node-count or attribute-byte limits would be exceeded.
    pub fn patch_node_attrs(
        &mut self,
        node: NodeId,
        attrs: impl IntoIterator<Item = (String, AttrValue)>,
    ) -> Result<(), DeltaError> {
        let items: Vec<(String, AttrValue)> = attrs.into_iter().collect();
        if items.is_empty() {
            return Ok(());
        }
        if !self.node_attr_patches.contains_key(&node) && self.node_attr_patches.len() >= self.limits.max_patched_nodes
        {
            return Err(DeltaError::CapacityExceeded { kind: "patched_nodes", limit: self.limits.max_patched_nodes });
        }
        let existing = self.node_attr_patches.get(&node);
        let mut staged: FastMap<&str, usize> = FastMap::default();
        let mut projected = self.node_attr_bytes;
        for (k, v) in &items {
            let new_b = attr_entry_bytes(k, v);
            let old_b = if let Some(&prev_b) = staged.get(k.as_str()) {
                prev_b
            } else if let Some(old_v) = existing.and_then(|m| m.get(k.as_str())) {
                attr_entry_bytes(k, old_v)
            } else {
                0
            };
            projected = projected.saturating_sub(old_b).saturating_add(new_b);
            staged.insert(k.as_str(), new_b);
        }
        if projected > self.limits.max_node_attr_bytes {
            return Err(DeltaError::CapacityExceeded {
                kind: "node_attr_bytes",
                limit: self.limits.max_node_attr_bytes,
            });
        }
        let entry = self.node_attr_patches.entry(node).or_default();
        for (k, v) in items {
            entry.insert(k, v);
        }
        self.node_attr_bytes = projected;
        self.revision = self.revision.saturating_add(1);
        Ok(())
    }

    /// Clear all added edges, tombstones, and node attribute patches while advancing `revision`.
    pub fn clear(&mut self) {
        if !self.is_empty() {
            self.adj.clear();
            self.added_edge_count = 0;
            self.deleted_edges.clear();
            self.node_attr_patches.clear();
            self.node_attr_bytes = 0;
            self.min_explicit_weight = f64::INFINITY;
            self.revision = self.revision.saturating_add(1);
        }
    }

    /// Return all delta half-arcs incident to `u` (`&[]` when none).
    #[must_use]
    #[inline]
    pub fn delta_arcs(&self, u: NodeId) -> &[DeltaArc] {
        self.adj.get(&u).map_or(&[], Vec::as_slice)
    }

    /// Returns `true` if base edge `(from, to, edge_type)` is tombstoned.
    #[must_use]
    #[inline]
    pub fn is_tombstoned(&self, from: NodeId, to: NodeId, edge_type: EdgeTypeId) -> bool {
        !self.deleted_edges.is_empty() && self.deleted_edges.contains(&(from, to, edge_type))
    }

    /// Returns `true` if the base CSR half-arc `(u -> v)` with `(edge_type, is_forward)` is tombstoned.
    #[must_use]
    #[inline]
    pub fn is_base_arc_deleted(&self, u: NodeId, v: NodeId, edge_type: EdgeTypeId, is_forward: bool) -> bool {
        if self.deleted_edges.is_empty() {
            return false;
        }
        let key = if is_forward { (u, v, edge_type) } else { (v, u, edge_type) };
        self.deleted_edges.contains(&key)
    }

    /// Look up attribute patches for `node`, if any.
    #[must_use]
    #[inline]
    pub fn node_attr_patch(&self, node: NodeId) -> Option<&BTreeMap<String, AttrValue>> {
        self.node_attr_patches.get(&node)
    }

    /// Iterate over every active added edge `(from, to, edge_type, weight, ts, amount)`.
    pub fn iter_added_edges(&self) -> impl Iterator<Item = DeltaEdge> + '_ {
        self.adj.iter().flat_map(|(&u, arcs)| {
            arcs.iter().filter(|a| a.is_forward()).map(move |a| DeltaEdge {
                from: u,
                to: a.target,
                edge_type: a.edge_type(),
                weight: a.weight,
                timestamp: a.timestamp,
                amount: a.amount,
            })
        })
    }

    fn recompute_min_explicit_weight(&mut self) {
        let mut best = f64::INFINITY;
        for arcs in self.adj.values() {
            for a in arcs {
                if a.is_forward()
                    && let Some(w) = a.weight
                {
                    best = best.min(f64::from(w));
                }
            }
        }
        self.min_explicit_weight = best;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn add_delete_patch_limits_and_revision() {
        let mut delta = DeltaOverlay::with_limits(DeltaLimits {
            max_added_edges: 2,
            max_deleted_edges: 1,
            max_patched_nodes: 1,
            max_node_attr_bytes: DEFAULT_MAX_NODE_ATTR_BYTES,
        });
        assert!(delta.is_empty());
        assert_eq!(delta.revision(), 0);

        // Self-loop and bad weight rejected.
        assert!(delta.add_edge(DeltaEdge::new(1, 1, 0)).is_err());
        assert!(delta.add_edge(DeltaEdge::new(1, 2, 0).with_weight(-1.0)).is_err());
        assert!(delta.add_edge(DeltaEdge::new(1, 2, 0).with_amount(f64::NAN)).is_err());

        delta.add_edge(DeltaEdge::new(0, 1, 0).with_weight(2.0).with_timestamp(100).with_amount(50.0)).unwrap();
        delta.add_edge(DeltaEdge::new(1, 2, 1).with_weight(0.5)).unwrap();
        assert_eq!(delta.added_edge_count(), 2);
        assert_eq!(delta.revision(), 2);
        assert!((delta.min_explicit_weight() - 0.5).abs() < 1e-12);
        assert!(delta.add_edge(DeltaEdge::new(2, 3, 0)).is_err());

        // Delete removes matching added edge AND tombstones base edge + recomputes min weight.
        delta.delete_edge(1, 2, 1).unwrap();
        assert_eq!(delta.added_edge_count(), 1);
        assert_eq!(delta.deleted_edge_count(), 1);
        assert!(delta.is_tombstoned(1, 2, 1));
        assert!(delta.is_base_arc_deleted(1, 2, 1, true));
        assert!(delta.is_base_arc_deleted(2, 1, 1, false));
        assert!(!delta.is_base_arc_deleted(2, 1, 1, true));
        assert!((delta.min_explicit_weight() - 2.0).abs() < 1e-12);
        // Deleting a distinct edge exceeds max_deleted_edges = 1.
        assert!(delta.delete_edge(0, 1, 0).is_err());

        // Patch node attrs enforces max_patched_nodes = 1, while empty patches are a no-op.
        delta.patch_node_attr(0, "status".into(), AttrValue::String("flagged".into())).unwrap();
        delta.patch_node_attr(0, "tier".into(), AttrValue::Int(3)).unwrap();
        let rev_before_noop = delta.revision();
        delta.patch_node_attrs(1, std::iter::empty()).unwrap();
        assert_eq!(delta.revision(), rev_before_noop);
        assert!(delta.patch_node_attr(1, "tier".into(), AttrValue::Int(1)).is_err());
        assert_eq!(delta.node_attr_patch(0).unwrap().len(), 2);

        let rev_before_clear = delta.revision();
        delta.clear();
        assert!(delta.is_empty());
        assert_eq!(delta.revision(), rev_before_clear + 1);
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "multi-step routine kept inline for sequential readability and performance"
    )]
    fn delta_overlay_matches_materialized_graph_across_all_algorithms() {
        use crate::analytics::{cycles, meet, ppr, reach};
        use crate::components;
        use crate::enumerate::{Bounds, enumerate};
        use crate::expand::neighbourhood;
        use crate::graph::{CancelToken, NoopPathFilter, build_csr_with_hot_cols};
        use crate::hot_cols::{EdgePredicate, MISSING_AMOUNT, MISSING_TIMESTAMP};
        use crate::schema::{Direction, Schema};
        use crate::search::{Mask, Potential, Searcher};
        use crate::temporal::{TemporalBounds, k_shortest_paths, shortest_path};
        use crate::yen;

        let mut schema = Schema::new(0.0);
        schema.tie_break_eps = 1e-6;
        let lbl = schema.add_label("Node", false).unwrap();
        let wire = schema.add_edge_type("WIRE", 1.0, true).unwrap();
        let owns = schema.add_edge_type("OWNS", 1.5, false).unwrap();

        // Base graph: 0->1->2->3 (chain), 3->0 (cycle), 4->5 (disconnected island), 1->5 tombstoned later? No, 1->2 tombstoned.
        let base_edges = vec![
            (0, 1, wire, Some(1.0f32)),
            (1, 2, wire, Some(1.0)),
            (2, 3, wire, Some(1.0)),
            (3, 0, wire, Some(2.0)),
            (4, 5, owns, Some(1.0)),
        ];
        let base_ts = vec![100, 110, 120, 130, 105];
        let base_amt = vec![100.0, 200.0, 300.0, 400.0, 500.0];
        let base_g = build_csr_with_hot_cols(
            &schema,
            6,
            vec![lbl; 6],
            &base_edges,
            None,
            Some(&base_ts),
            Some(&base_amt),
            None,
            None,
        );

        // Apply delta:
        // - Tombstone (1, 2, wire)
        // - Add bridge (1, 4, wire, w=0.5, ts=115, amt=600)
        // - Add bridge (5, 3, wire, w=0.5, ts=125, amt=700)
        // - Add cycle shortcut (2, 0, wire, w=1.0, ts=140, amt=800)
        let mut delta = DeltaOverlay::new();
        delta.delete_edge(1, 2, wire).unwrap();
        delta.add_edge(DeltaEdge::new(1, 4, wire).with_weight(0.5).with_timestamp(115).with_amount(600.0)).unwrap();
        delta.add_edge(DeltaEdge::new(5, 3, wire).with_weight(0.5).with_timestamp(125).with_amount(700.0)).unwrap();
        delta.add_edge(DeltaEdge::new(2, 0, wire).with_weight(1.0).with_timestamp(140).with_amount(800.0)).unwrap();

        // Materialize exact equivalent graph directly in CSR.
        let mat_edges = vec![
            (0, 1, wire, Some(1.0f32)),
            (2, 3, wire, Some(1.0)),
            (3, 0, wire, Some(2.0)),
            (4, 5, owns, Some(1.0)),
            (1, 4, wire, Some(0.5)),
            (5, 3, wire, Some(0.5)),
            (2, 0, wire, Some(1.0)),
        ];
        let mat_ts = vec![100, 120, 130, 105, 115, 125, 140];
        let mat_amt = vec![100.0, 300.0, 400.0, 500.0, 600.0, 700.0, 800.0];
        let mat_g = build_csr_with_hot_cols(
            &schema,
            6,
            vec![lbl; 6],
            &mat_edges,
            None,
            Some(&mat_ts),
            Some(&mat_amt),
            None,
            None,
        );
        let _ = (MISSING_TIMESTAMP, MISSING_AMOUNT);

        let all = schema.all_edge_types_mask();
        for dir in [Direction::Outgoing, Direction::Undirected, Direction::Schema] {
            let dv = base_g.view(all, 100, dir).with_delta(&delta);
            let mv = mat_g.view(all, 100, dir);

            // 1. Searcher + Potential (pair 0 -> 3)
            let pot_d = Potential::build(dv, &[3], 20.0, 100, 1000);
            let pot_m = Potential::build(mv, &[3], 20.0, 100, 1000);
            let mut sc_d = Searcher::new(6);
            let mut sc_m = Searcher::new(6);
            sc_d.run_to_with_cancel(dv, 0, 3, 20.0, 6, Mask::default(), pot_d.as_ref(), CancelToken::none());
            sc_m.run_to_with_cancel(mv, 0, 3, 20.0, 6, Mask::default(), pot_m.as_ref(), CancelToken::none());
            assert_eq!(sc_d.path(dv, 3), sc_m.path(mv, 3), "pair mismatch for {dir:?}");
            // Verify path actually routes through delta bridge 0->1->4->5->3 (not tombstoned 1->2)!
            let p = sc_d.path(dv, 3).expect("must find path via delta bridge");
            assert!(!p.nodes.windows(2).any(|w| w == [1, 2]), "tombstoned edge traversed: {p:?}");

            // 2. Yen k-shortest
            let (yd, _) = yen::run(&mut sc_d, dv, &NoopPathFilter, 0, 3, 5, 20.0, 6, 50);
            let (ym, _) = yen::run(&mut sc_m, mv, &NoopPathFilter, 0, 3, 5, 20.0, 6, 50);
            assert_eq!(yd.len(), ym.len(), "yen count mismatch for {dir:?}");
            for (a, b) in yd.iter().zip(&ym) {
                assert_eq!(a.path.nodes, b.path.nodes);
                assert!((a.path.cost - b.path.cost).abs() < 1e-9);
            }

            // 3. Enumerate (shortest_only = true and false)
            for shortest_only in [true, false] {
                let b = Bounds { min_hops: 1, max_hops: 6, limit: 20, shortest_only, budget: 0 };
                let ed = enumerate(dv, &NoopPathFilter, 0, 3, b);
                let em = enumerate(mv, &NoopPathFilter, 0, 3, b);
                assert_eq!(ed.paths, em.paths, "enumerate(shortest={shortest_only}) mismatch for {dir:?}");
            }

            // 4. Expand
            let exp_d = neighbourhood(dv, 0, 3, 20);
            let exp_m = neighbourhood(mv, 0, 3, 20);
            let mut delta_nodes = exp_d.nodes.clone();
            let mut mat_nodes = exp_m.nodes.clone();
            delta_nodes.sort_unstable();
            mat_nodes.sort_unstable();
            assert_eq!(delta_nodes, mat_nodes, "expand nodes mismatch for {dir:?}");
            assert_eq!(exp_d.edges, exp_m.edges, "expand edges mismatch for {dir:?}");

            // 5. Reach & Meet
            let rd = reach(&mut sc_d, dv, 0, 5, 20.0, 20, CancelToken::none());
            let rm = reach(&mut sc_m, mv, 0, 5, 20.0, 20, CancelToken::none());
            assert_eq!(rd.entries.len(), rm.entries.len(), "reach mismatch for {dir:?}");

            let md = meet(&mut sc_d, dv, &[0, 2], 4, 20.0, 2, 20, CancelToken::none());
            let mm = meet(&mut sc_m, mv, &[0, 2], 4, 20.0, 2, 20, CancelToken::none());
            assert_eq!(md.bridges.len(), mm.bridges.len(), "meet mismatch for {dir:?}");

            // 6. Cycles (for Undirected, a cycle and its reversal are equivalent; canonicalize direction)
            let cd = cycles(dv, 0, 2, 6, 20.0, 20, 0, CancelToken::none());
            let cm = cycles(mv, 0, 2, 6, 20.0, 20, 0, CancelToken::none());
            assert_eq!(cd.cycles.len(), cm.cycles.len(), "cycles count mismatch for {dir:?}");
            let canon_cycle = |p: &crate::search::Path| -> (Vec<NodeId>, i64) {
                let mut rev = p.nodes.clone();
                rev.reverse();
                let nodes = if dir == Direction::Undirected && rev < p.nodes { rev } else { p.nodes.clone() };
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "test path costs are small finite values quantized for sorting"
                )]
                let qcost = (p.cost * 1e6).round() as i64;
                (nodes, qcost)
            };
            let mut delta_cycles: Vec<_> = cd.cycles.iter().map(&canon_cycle).collect();
            let mut mat_cycles: Vec<_> = cm.cycles.iter().map(&canon_cycle).collect();
            delta_cycles.sort_unstable();
            mat_cycles.sort_unstable();
            assert_eq!(delta_cycles, mat_cycles, "cycles mismatch for {dir:?}");

            // 7. PPR (push queue order varies slightly with CSR vs delta neighbor order; scores converge within O(eps))
            let pd = ppr(dv, &[0], 0.15, 1e-6, 100_000, 10, CancelToken::none());
            let pm = ppr(mv, &[0], 0.15, 1e-6, 100_000, 10, CancelToken::none());
            assert_eq!(pd.scores.len(), pm.scores.len(), "ppr len mismatch for {dir:?}");
            for ((nd_id, sd), (nm_id, sm)) in pd.scores.iter().zip(&pm.scores) {
                assert_eq!(nd_id, nm_id, "ppr node mismatch for {dir:?}");
                assert!((sd - sm).abs() < 1e-4, "ppr score mismatch for {dir:?}: {sd} vs {sm}");
            }

            // 8. Temporal shortest & k-shortest (monotonic!)
            let tb = TemporalBounds::monotonic();
            let (td, _) = shortest_path(dv, 0, 3, 20.0, 6, tb, None, CancelToken::none());
            let (tm, _) = shortest_path(mv, 0, 3, 20.0, 6, tb, None, CancelToken::none());
            assert_eq!(td, tm, "temporal shortest mismatch for {dir:?}");

            let (temp_k_delta, _) =
                k_shortest_paths(dv, &NoopPathFilter, 0, 3, 5, 20.0, 6, 50, tb, None, CancelToken::none());
            let (temp_k_mat, _) =
                k_shortest_paths(mv, &NoopPathFilter, 0, 3, 5, 20.0, 6, 50, tb, None, CancelToken::none());
            assert_eq!(temp_k_delta.len(), temp_k_mat.len(), "temporal yen mismatch for {dir:?}");

            // 9. EdgePredicate pushdown over delta edges (`min_amount = 550.0` blocks `4->5` amt=500)
            let pred = EdgePredicate { min_amount: Some(550.0), ..Default::default() };
            let pred_delta_view = dv.with_filter(pred);
            let pred_mat_view = mv.with_filter(pred);
            sc_d.run_to(pred_delta_view, 0, 3, 20.0, 6, Mask::default());
            sc_m.run_to(pred_mat_view, 0, 3, 20.0, 6, Mask::default());
            assert_eq!(
                sc_d.path(pred_delta_view, 3),
                sc_m.path(pred_mat_view, 3),
                "predicate over delta mismatch for {dir:?}"
            );
        }

        // 10. Components (delta connects island {4,5} to {0,1,2,3}!)
        let comp_base = components::compute(base_g.view(all, 100, Direction::Undirected));
        assert!(!comp_base.connected(0, 4));
        let comp_delta = components::compute(base_g.view(all, 100, Direction::Undirected).with_delta(&delta));
        let comp_mat = components::compute(mat_g.view(all, 100, Direction::Undirected));
        assert!(comp_delta.connected(0, 4));
        assert_eq!(comp_delta.count(), comp_mat.count());
        for u in 0..6u32 {
            assert_eq!(comp_delta.root_of(u), comp_mat.root_of(u));
            assert_eq!(comp_delta.size_of(u), comp_mat.size_of(u));
        }
    }

    #[test]
    fn delta_limits_enforces_node_attr_byte_cap_atomically() {
        let cap = 256usize;
        let mut delta = DeltaOverlay::with_limits(DeltaLimits { max_node_attr_bytes: cap, ..DeltaLimits::default() });
        delta.patch_node_attr(0, "bio".into(), AttrValue::String("a".repeat(100))).unwrap();
        let after_first = delta.node_attr_bytes();
        assert!(after_first > 100 && after_first <= cap);

        // Overwriting the same key with a smaller value reduces tracked bytes cleanly.
        delta.patch_node_attr(0, "bio".into(), AttrValue::String("short".into())).unwrap();
        assert!(delta.node_attr_bytes() < after_first);

        // Oversized single patch rejected without mutating overlay.
        let rev_before = delta.revision();
        let err = delta.patch_node_attr(0, "huge".into(), AttrValue::String("x".repeat(300))).unwrap_err();
        assert_eq!(err, DeltaError::CapacityExceeded { kind: "node_attr_bytes", limit: cap });
        assert_eq!(delta.revision(), rev_before);
        assert!(!delta.node_attr_patch(0).unwrap().contains_key("huge"));

        // Oversized batch patch rejected atomically (first key not applied either).
        let err_batch = delta
            .patch_node_attrs(
                1,
                vec![("k1".into(), AttrValue::String("ok".into())), ("k2".into(), AttrValue::String("y".repeat(300)))],
            )
            .unwrap_err();
        assert_eq!(err_batch, DeltaError::CapacityExceeded { kind: "node_attr_bytes", limit: cap });
        assert!(delta.node_attr_patch(1).is_none());

        delta.clear();
        assert_eq!(delta.node_attr_bytes(), 0);
    }
}
