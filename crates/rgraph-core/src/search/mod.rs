//! Hop-constrained weighted shortest-path search with sparse/dense arenas, reverse A*
//! potentials, verified path reconstruction, and cooperative cancellation.
//!
//! # Algorithm
//!
//! Synchronous-round Bellman-Ford over a [`View`](crate::graph::View): after round `r` (`1..=max_hops`), every
//! node's label equals the cheapest legal walk from `source` using at most `r` edges within
//! `cost_cap`. Synchronous rounds (reading only the frontier published by round `r - 1`)
//! enforce the exact hop bound without Gauss-Seidel drift.
//!
//! # Performance architecture
//!
//! - **Sparse-to-dense arena**: small queries (`<= 32,768` settled nodes) stay inside an
//!   L1/L2-resident open-addressing table (`SparseSlot`, 16 bytes/slot) and never touch the
//!   dense `9 * N` byte arrays, avoiding dTLB and DRAM misses on 100M+ node graphs. Larger
//!   queries spill automatically into dense `dist`/`level` arrays.
//! - **Overwritten-label history (`superseded`)**: when a later round improves a node that was
//!   already settled earlier, the old `(node, round, dist)` is recorded so verified backward
//!   reconstruction never loses a valid chain.
//! - **Reverse A* [`Potential`]**: a bounded reverse Dijkstra from the target(s) provides an
//!   admissible lower bound `h(v) <= dist*(v -> target)`, pruning branches that cannot beat
//!   `cost_cap` or the current target bound. Supports directed and asymmetric weights.
//! - **Cooperative cancellation**: [`CancelToken`](crate::graph::CancelToken) is checked periodically in hot loops so
//!   timed-out HTTP requests or cancelled batch jobs exit immediately and return their arena.

mod arena;
mod bfs;
mod potential;
mod reconstruct;
#[cfg(test)]
mod tests;

use std::collections::HashSet;
use std::hash::BuildHasher;

use crate::graph::NodeId;
use crate::schema::EdgeTypeId;

pub use arena::Searcher;
pub use potential::Potential;

#[inline]
fn sparse_hash(node: NodeId) -> usize {
    ((u64::from(node).wrapping_mul(0x517c_c1b7_2722_0a95)) >> 32) as usize
}

/// Floating-point tolerance when verifying reconstructed predecessors.
const COST_EPS: f64 = 1e-9;

/// Scale-aware floating-point tolerance so large edge weights (`>= 2^23`, e.g. `1e8`)
/// never lose optimal paths or predecessor verification to ULP rounding.
#[inline]
fn cost_eps(scale: f64) -> f64 {
    COST_EPS.max(scale.abs() * 1e-12)
}

/// Default cap on recorded overwritten labels (64M entries).
pub const DEFAULT_SUPERSEDED_CAP: usize = 1 << 26;

/// Maximum scratch buffer capacity retained between searches (1M entries).
pub const DEFAULT_RETAINED_CAP: usize = 1 << 20;

/// Maximum individually tracked touched nodes before falling back to a full dense clear.
pub const DEFAULT_EVICTED_CAP: usize = 1 << 22;

const EMPTY_SLOT: NodeId = NodeId::MAX;
const SPARSE_INIT_CAP: usize = 256;
const SPARSE_MAX_CAP: usize = 1 << 16;

fn shrink_retained<T>(buffer: &mut Vec<T>, cap: usize) {
    if buffer.capacity() > cap {
        buffer.shrink_to(cap);
    }
}

/// Which nodes may terminate a path (used for endpoint-exempt mass-node rules and last-round pruning).
#[derive(Debug)]
pub enum Terminals<'a, S: BuildHasher = std::collections::hash_map::RandomState> {
    /// Any node may terminate a path (single-source multi-target queries).
    Any,
    /// Only one specific node terminates the path.
    One(NodeId),
    /// Any node in the given set terminates the path (e.g. right side of a cross-product).
    Set(&'a HashSet<NodeId, S>),
}

impl<S: BuildHasher> Clone for Terminals<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S: BuildHasher> Copy for Terminals<'_, S> {}

impl Terminals<'_> {
    /// Convenience constructor for [`Terminals::Any`] with the default hasher type.
    #[must_use]
    pub const fn any() -> Self {
        Self::Any
    }
}

impl<S: BuildHasher> Terminals<'_, S> {
    #[must_use]
    #[inline]
    pub fn may_end(&self, v: NodeId) -> bool {
        match self {
            Self::Any => true,
            Self::One(t) => *t == v,
            Self::Set(set) => set.contains(&v),
        }
    }
}

/// Exclusions for one constrained search (used by Yen's algorithm).
#[derive(Debug, Default, Clone, Copy)]
pub struct Mask<'a> {
    /// Nodes the search may neither enter nor traverse.
    pub banned_nodes: &'a [NodeId],
    /// First hops `(neighbor, edge_type, forward)` leaving `source` that are forbidden.
    pub banned_first_hops: &'a [(NodeId, EdgeTypeId, bool)],
    /// Set to `true` when `source` is an intermediate spur node (e.g. Yen's algorithm at `i > 0`)
    /// so `source` is NOT granted endpoint exemption under `mass_limits`.
    pub source_is_spur: bool,
}

impl Mask<'_> {
    #[must_use]
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.banned_nodes.is_empty() && self.banned_first_hops.is_empty() && !self.source_is_spur
    }

    #[must_use]
    #[inline]
    pub fn bans_node(&self, v: NodeId) -> bool {
        !self.banned_nodes.is_empty() && self.banned_nodes.contains(&v)
    }

    #[must_use]
    #[inline]
    pub fn bans_first_hop(&self, v: NodeId, t: EdgeTypeId, forward: bool) -> bool {
        !self.banned_first_hops.is_empty() && self.banned_first_hops.contains(&(v, t, forward))
    }
}

/// One hop along a reconstructed path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hop {
    pub from: NodeId,
    pub to: NodeId,
    pub edge_type: EdgeTypeId,
    /// `true` if this hop followed the edge's stored direction (`from -> to`), `false` if reversed.
    pub forward: bool,
}

/// A reconstructed path (`nodes.len() == hops.len() + 1`).
#[derive(Debug, Clone, PartialEq)]
pub struct Path {
    pub nodes: Vec<NodeId>,
    pub hops: Vec<Hop>,
    pub cost: f64,
}

impl Path {
    /// Number of edges (hops) in this path.
    #[must_use]
    pub fn len(&self) -> usize {
        self.hops.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.hops.is_empty()
    }

    /// Reverse this path (valid when the graph view is undirected and symmetric).
    #[must_use]
    pub fn reversed(&self) -> Self {
        Self {
            nodes: self.nodes.iter().rev().copied().collect(),
            hops: self
                .hops
                .iter()
                .rev()
                .map(|h| Hop { from: h.to, to: h.from, edge_type: h.edge_type, forward: !h.forward })
                .collect(),
            cost: self.cost,
        }
    }
}

/// Work counters for one search.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct SearchStats {
    /// Distinct nodes settled during the search (including `source`).
    pub settled: u64,
    /// Successful/evaluated arc relaxations.
    pub relaxed: u64,
    /// Number of Bellman-Ford rounds executed.
    pub rounds: u8,
    /// `true` if the search stopped early due to [`CancelToken`](crate::graph::CancelToken).
    pub cancelled: bool,
    /// `true` if the search stopped early because it exceeded the sparse table ceiling while
    /// dense spilling was disabled ([`Searcher::set_allow_dense_spill`]).
    pub spilled_blocked: bool,
    /// `true` if the search stopped early due to an internal expansion or slab budget cap
    /// (e.g., temporal A\* / Pareto label cap).
    pub budget_exhausted: bool,
}
