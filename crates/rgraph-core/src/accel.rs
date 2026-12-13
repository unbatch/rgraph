//! Opt-in RAM-boosted profile-specific CSR accelerator (`ProfileAccelerator`, Tier 2).
//!
//! Pre-materializes one query [`Profile`] (edge-type bitmask, traversal [`Direction`],
//! `hub_threshold`, effective edge weights including logarithmic degree penalties and
//! [`EndpointPenalty`](crate::schema::EndpointPenalty), and `mass_limits` / `exempt_endpoints`
//! rules) into a compact, weight-sorted sequential CSR projection:
//!
//! - Adaptive `u32`/`u64` offsets (`4 B/node` for `< 4B` arcs).
//! - Packed 8-byte `ProjArc { target: NodeId, weight: f32 }` rows sorted by ascending `weight`
//!   (rounded down via `next_down()` for strictly admissible lower-bound pruning and instant
//!   early `break` on every row scan).
//! - L3-resident `hub_bits` bitset (`N / 8` bytes, e.g. `12.5 MiB` for 100M nodes).
//! - Dedicated endpoint-exempt arc storage so `mass_limits` + `exempt_endpoints` retains 100%
//!   exact parity with [`Searcher`](crate::search::Searcher) and [`PairQuery`](crate::query::PairQuery)
//!   across both undirected symmetric and directed/asymmetric profiles.

use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::graph::{
    CancelToken, CsrOff, FORWARD, Graph, HopFilter, HopRules, NodeId, NoopHopFilter, TYPE_MASK, arc_code,
};
use crate::hash::{FastMap, FastSet};
use crate::schema::{Direction, EdgeTypeId, Profile};
use crate::search::{Hop, Path, SearchStats};

/// Sentinel for an unoccupied open-addressing table slot.
const EMPTY_NODE: NodeId = NodeId::MAX;

/// Initial power-of-two capacity for sparse per-side tables (fits in L1 cache).
const SIDE_INIT_CAP: usize = 256;

/// Initial power-of-two capacity for reverse A* potential table.
const POT_INIT_CAP: usize = 256;

/// Cap on retained slot table capacity when [`AccelScratch::release`] is called.
const RETAINED_SLOT_CAP: usize = 1 << 18;

/// Cap on retained auxiliary vectors when [`AccelScratch::release`] is called.
const RETAINED_VEC_CAP: usize = 1 << 17;

/// Frontier-arc work threshold above which bidirectional search switches to A* when at least
/// 2 rounds remain.
const HYBRID_ASTAR_THRESHOLD: usize = 16_000;

/// Scale-aware floating-point tolerance matching `search.rs`.
#[inline]
fn cost_eps(scale: f64) -> f64 {
    1e-9_f64.max(scale.abs() * 1e-12)
}

/// Round a non-negative `f64` weight **down** to `f32` so `f64::from(result) <= v`.
#[inline]
fn f64_to_f32_floor(v: f64) -> f32 {
    if v <= 0.0 {
        return 0.0;
    }
    #[expect(
        clippy::cast_possible_truncation,
        reason = "projected accelerator intentionally stores floor-rounded f32 weights"
    )]
    let f = v as f32;
    if f64::from(f) > v { f.next_down() } else { f }
}

/// Fast multiplicative mix matching `search.rs::sparse_hash`.
#[inline]
fn sparse_hash(node: NodeId) -> usize {
    ((u64::from(node).wrapping_mul(0x517c_c1b7_2722_0a95)) >> 32) as usize
}

/// Packed 8-byte projected CSR arc (sorted by ascending `weight` within each node's row).
#[derive(Debug, Clone, Copy)]
#[repr(C)]
struct ProjArc {
    target: NodeId,
    weight: f32,
}

impl ProjArc {
    const ZERO: Self = Self { target: 0, weight: 0.0 };
}

/// Sort a projected arc slice by ascending weight (with fast paths for tiny rows).
#[inline]
fn sort_proj_row(row: &mut [ProjArc]) {
    match row.len() {
        0 | 1 => {}
        2 => {
            if row[0].weight > row[1].weight {
                row.swap(0, 1);
            }
        }
        _ => row.sort_unstable_by(|a, b| a.weight.total_cmp(&b.weight)),
    }
}

/// Min-heap wrapper for `f32` distances in reverse Dijkstra.
#[derive(Debug, Clone, Copy, PartialEq)]
struct MinDistF32(f32);

impl Eq for MinDistF32 {}

impl PartialOrd for MinDistF32 {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for MinDistF32 {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other.0.total_cmp(&self.0)
    }
}

/// Open-addressing slot for one side of synchronous Bellman-Ford.
#[derive(Debug, Clone, Copy)]
struct SideSlot {
    dist: f64,
    node: NodeId,
    parent: NodeId,
    level: u8,
}

impl SideSlot {
    const EMPTY: Self = Self { dist: f64::INFINITY, node: EMPTY_NODE, parent: EMPTY_NODE, level: 0 };
}

/// Reusable sparse open-addressing distance/parent table for one search frontier.
#[derive(Debug)]
struct SideTable {
    slots: Vec<SideSlot>,
    rehash_buf: Vec<SideSlot>,
    active_cap: usize,
    len: usize,
    frontier: Vec<NodeId>,
    next_updates: Vec<(NodeId, f64, NodeId)>,
    /// Overwritten `(node, old_level, old_parent)` records so hop-bounded path reconstruction
    /// never exceeds `round` hops even when a node is improved in a later round.
    superseded: Vec<(NodeId, u8, NodeId)>,
    round: u8,
}

impl SideTable {
    fn new() -> Self {
        Self {
            slots: Vec::new(),
            rehash_buf: Vec::new(),
            active_cap: 0,
            len: 0,
            frontier: Vec::new(),
            next_updates: Vec::new(),
            superseded: Vec::new(),
            round: 0,
        }
    }

    fn reset(&mut self) {
        if self.active_cap > 0 {
            self.slots[..self.active_cap].fill(SideSlot::EMPTY);
            self.active_cap = 0;
            self.len = 0;
        }
        self.frontier.clear();
        self.next_updates.clear();
        self.superseded.clear();
        self.rehash_buf.clear();
        self.round = 0;
    }

    fn release(&mut self) {
        self.reset();
        if self.slots.capacity() > RETAINED_SLOT_CAP {
            self.slots.clear();
            self.slots.shrink_to(RETAINED_SLOT_CAP);
        }
        shrink_vec(&mut self.rehash_buf, RETAINED_VEC_CAP);
        shrink_vec(&mut self.frontier, RETAINED_VEC_CAP);
        shrink_vec(&mut self.next_updates, RETAINED_VEC_CAP);
        shrink_vec(&mut self.superseded, RETAINED_VEC_CAP);
    }

    fn init(&mut self, start: NodeId) {
        self.reset();
        if self.slots.len() < SIDE_INIT_CAP {
            self.slots.resize(SIDE_INIT_CAP, SideSlot::EMPTY);
        }
        self.active_cap = SIDE_INIT_CAP;
        let idx = sparse_hash(start) & (self.active_cap - 1);
        self.slots[idx] = SideSlot { dist: 0.0, node: start, parent: EMPTY_NODE, level: 0 };
        self.len = 1;
        self.frontier.push(start);
        self.round = 0;
    }

    #[inline]
    fn get_slot(&self, node: NodeId) -> Option<SideSlot> {
        if self.active_cap == 0 {
            return None;
        }
        let mask = self.active_cap - 1;
        let mut idx = sparse_hash(node) & mask;
        loop {
            let s = self.slots[idx];
            if s.node == node {
                return Some(s);
            }
            if s.node == EMPTY_NODE {
                return None;
            }
            idx = (idx + 1) & mask;
        }
    }

    #[inline]
    fn get_dist(&self, node: NodeId) -> f64 {
        self.get_slot(node).map_or(f64::INFINITY, |s| s.dist)
    }

    #[inline]
    fn would_improve(&self, node: NodeId, nc: f64) -> bool {
        self.get_slot(node).is_none_or(|s| nc < s.dist)
    }

    #[cold]
    fn grow(&mut self) {
        let old_cap = self.active_cap;
        let new_cap = old_cap * 2;
        let new_mask = new_cap - 1;
        self.rehash_buf.clear();
        for s in &mut self.slots[..old_cap] {
            if s.node != EMPTY_NODE {
                self.rehash_buf.push(*s);
                *s = SideSlot::EMPTY;
            }
        }
        if self.slots.len() < new_cap {
            self.slots.resize(new_cap, SideSlot::EMPTY);
        }
        for i in 0..self.rehash_buf.len() {
            let entry = self.rehash_buf[i];
            let mut idx = sparse_hash(entry.node) & new_mask;
            while self.slots[idx].node != EMPTY_NODE {
                idx = (idx + 1) & new_mask;
            }
            self.slots[idx] = entry;
        }
        self.rehash_buf.clear();
        self.active_cap = new_cap;
    }

    /// Commit all buffered `next_updates` for `next_round`, rebuilding `frontier` without duplicates.
    /// Returns the number of distinct newly inserted/improved nodes.
    fn commit_updates(&mut self, next_round: u8) -> usize {
        self.frontier.clear();
        let mut improved = 0usize;
        let n_updates = self.next_updates.len();
        for i in 0..n_updates {
            let (v, nc, parent) = self.next_updates[i];
            let mask = self.active_cap - 1;
            let mut idx = sparse_hash(v) & mask;
            loop {
                let s = self.slots[idx];
                if s.node == v {
                    if nc < s.dist {
                        if s.level < next_round {
                            self.superseded.push((v, s.level, s.parent));
                            self.frontier.push(v);
                            improved += 1;
                        }
                        self.slots[idx].dist = nc;
                        self.slots[idx].parent = parent;
                        self.slots[idx].level = next_round;
                    }
                    break;
                }
                if s.node == EMPTY_NODE {
                    self.slots[idx] = SideSlot { dist: nc, node: v, parent, level: next_round };
                    self.len += 1;
                    self.frontier.push(v);
                    improved += 1;
                    if self.len * 2 >= self.active_cap {
                        self.grow();
                    }
                    break;
                }
                idx = (idx + 1) & mask;
            }
        }
        self.next_updates.clear();
        self.round = next_round;
        improved
    }

    /// Reconstruct the node chain `[node, ..., start]` respecting `max_level` hops.
    fn reconstruct_chain(&self, start: NodeId, node: NodeId, mut max_level: u8, out: &mut Vec<NodeId>) -> bool {
        out.clear();
        out.push(node);
        let mut cur = node;
        while cur != start {
            let Some(slot) = self.get_slot(cur) else {
                return false;
            };
            let (lvl, par) = if slot.level <= max_level {
                (slot.level, slot.parent)
            } else {
                let Some(&(_, slvl, spar)) =
                    self.superseded.iter().rev().find(|&&(n, l, _)| n == cur && l <= max_level)
                else {
                    return false;
                };
                (slvl, spar)
            };
            if lvl == 0 || par == EMPTY_NODE {
                return false;
            }
            cur = par;
            max_level = lvl - 1;
            out.push(cur);
        }
        true
    }
}

/// Compact 8-byte open-addressing slot for reverse A* potential over [`ProfileAccelerator`].
#[derive(Debug, Clone, Copy)]
struct PotEntry {
    node: NodeId,
    dist: f32,
}

impl PotEntry {
    const EMPTY: Self = Self { node: EMPTY_NODE, dist: f32::INFINITY };
}

/// Reusable reverse A* potential table built directly over [`ProfileAccelerator`].
#[derive(Debug)]
struct PotTable {
    slots: Vec<PotEntry>,
    rehash_buf: Vec<PotEntry>,
    active_cap: usize,
    len: usize,
    radius: f64,
}

impl PotTable {
    fn new() -> Self {
        Self { slots: Vec::new(), rehash_buf: Vec::new(), active_cap: 0, len: 0, radius: 0.0 }
    }

    fn reset(&mut self) {
        if self.active_cap > 0 {
            self.slots[..self.active_cap].fill(PotEntry::EMPTY);
            self.active_cap = 0;
            self.len = 0;
        }
        self.rehash_buf.clear();
        self.radius = 0.0;
    }

    fn release(&mut self) {
        self.reset();
        if self.slots.capacity() > RETAINED_SLOT_CAP {
            self.slots.clear();
            self.slots.shrink_to(RETAINED_SLOT_CAP);
        }
        shrink_vec(&mut self.rehash_buf, RETAINED_VEC_CAP);
    }

    #[inline]
    fn get(&self, node: NodeId) -> Option<f32> {
        if self.active_cap == 0 {
            return None;
        }
        let mask = self.active_cap - 1;
        let mut idx = sparse_hash(node) & mask;
        loop {
            let e = self.slots[idx];
            if e.node == node {
                return Some(e.dist);
            }
            if e.node == EMPTY_NODE {
                return None;
            }
            idx = (idx + 1) & mask;
        }
    }

    #[inline]
    fn lower_bound(&self, node: NodeId) -> f64 {
        if self.active_cap == 0 {
            return 0.0;
        }
        let mask = self.active_cap - 1;
        let mut idx = sparse_hash(node) & mask;
        loop {
            let e = self.slots[idx];
            if e.node == node {
                return f64::from(e.dist).min(self.radius);
            }
            if e.node == EMPTY_NODE {
                return self.radius;
            }
            idx = (idx + 1) & mask;
        }
    }

    #[cold]
    fn grow(&mut self) {
        let old_cap = self.active_cap;
        let new_cap = old_cap * 2;
        let new_mask = new_cap - 1;
        self.rehash_buf.clear();
        for s in &mut self.slots[..old_cap] {
            if s.node != EMPTY_NODE {
                self.rehash_buf.push(*s);
                *s = PotEntry::EMPTY;
            }
        }
        if self.slots.len() < new_cap {
            self.slots.resize(new_cap, PotEntry::EMPTY);
        }
        for i in 0..self.rehash_buf.len() {
            let entry = self.rehash_buf[i];
            let mut idx = sparse_hash(entry.node) & new_mask;
            while self.slots[idx].node != EMPTY_NODE {
                idx = (idx + 1) & new_mask;
            }
            self.slots[idx] = entry;
        }
        self.rehash_buf.clear();
        self.active_cap = new_cap;
    }

    #[inline]
    fn relax(&mut self, heap: &mut BinaryHeap<(MinDistF32, NodeId)>, w: NodeId, nc_f32: f32) {
        let mask = self.active_cap - 1;
        let mut idx = sparse_hash(w) & mask;
        loop {
            let e = self.slots[idx];
            if e.node == w {
                if nc_f32 < e.dist {
                    self.slots[idx].dist = nc_f32;
                    heap.push((MinDistF32(nc_f32), w));
                }
                return;
            }
            if e.node == EMPTY_NODE {
                self.slots[idx] = PotEntry { node: w, dist: nc_f32 };
                self.len += 1;
                heap.push((MinDistF32(nc_f32), w));
                if self.len * 2 >= self.active_cap {
                    self.grow();
                }
                return;
            }
            idx = (idx + 1) & mask;
        }
    }

    /// Build a bounded reverse Dijkstra potential on an undirected symmetric [`ProfileAccelerator`].
    ///
    /// Returns `(valid, cancelled)`: when `valid == true`, `self.lower_bound(v)` is strictly
    /// admissible for every non-hub node `v`.
    #[expect(
        clippy::too_many_lines,
        reason = "multi-step routine kept inline for sequential readability and performance"
    )]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
    )]
    fn build(
        &mut self,
        heap: &mut BinaryHeap<(MinDistF32, NodeId)>,
        accel: &ProfileAccelerator,
        targets: &[NodeId],
        max_radius: f64,
        max_settled: usize,
        max_arcs: usize,
        cancel: CancelToken<'_>,
    ) -> (bool, bool) {
        self.reset();
        heap.clear();
        if targets.is_empty() || !max_radius.is_finite() || max_radius <= 0.0 || max_settled == 0 || max_arcs == 0 {
            return (false, false);
        }
        let init_cap = targets.len().saturating_mul(4).max(POT_INIT_CAP).next_power_of_two();
        if self.slots.len() < init_cap {
            self.slots.resize(init_cap, PotEntry::EMPTY);
        }
        self.active_cap = init_cap;

        let mut target_arcs = 0usize;
        for &t in targets {
            if (t as usize) >= accel.node_count {
                continue;
            }
            if self.get(t).is_none() {
                target_arcs = target_arcs.saturating_add(accel.row(t).len() + accel.exempt_row(t).len());
                if target_arcs > max_arcs {
                    self.reset();
                    heap.clear();
                    return (false, false);
                }
                let mask = self.active_cap - 1;
                let mut idx = sparse_hash(t) & mask;
                while self.slots[idx].node != EMPTY_NODE {
                    idx = (idx + 1) & mask;
                }
                self.slots[idx] = PotEntry { node: t, dist: 0.0 };
                self.len += 1;
                if self.len * 2 >= self.active_cap {
                    self.grow();
                }
                heap.push((MinDistF32(0.0), t));
            }
        }
        if self.len == 0 || self.len > max_settled {
            self.reset();
            heap.clear();
            return (false, false);
        }

        let has_cancel = cancel.is_enabled();
        let mut settled = 0usize;
        let mut scanned = 0usize;
        let mut skipped_cap = false;
        let mut stopped_early = false;
        let mut radius = max_radius;
        let mut ops = 0u64;

        while let Some((MinDistF32(d_f32), u)) = heap.pop() {
            if has_cancel {
                ops += 1;
                if ops.trailing_zeros() >= 8 && cancel.is_cancelled() {
                    self.reset();
                    heap.clear();
                    return (false, true);
                }
            }
            let d = f64::from(d_f32);
            if d > max_radius {
                skipped_cap = true;
                break;
            }
            if self.get(u).is_none_or(|best| d_f32 > best) {
                continue;
            }
            let at_target = d_f32 == 0.0;
            if !at_target && accel.is_hub(u) {
                continue;
            }
            let row = accel.row(u);
            let erow = if at_target { accel.exempt_row(u) } else { &[] };
            let work = row.len() + erow.len();
            if settled >= max_settled || scanned + work > max_arcs {
                radius = d;
                stopped_early = true;
                break;
            }
            settled += 1;
            scanned += work;

            for a in row {
                let nc = d + f64::from(a.weight);
                if nc > max_radius {
                    skipped_cap = true;
                    break;
                }
                let w = a.target;
                if accel.is_hub(w) {
                    continue;
                }
                self.relax(heap, w, f64_to_f32_floor(nc));
            }
            for a in erow {
                let nc = d + f64::from(a.weight);
                if nc > max_radius {
                    skipped_cap = true;
                    break;
                }
                let w = a.target;
                if accel.is_hub(w) {
                    continue;
                }
                self.relax(heap, w, f64_to_f32_floor(nc));
            }
        }

        heap.clear();
        if !stopped_early && !skipped_cap {
            radius = f64::INFINITY;
        }
        if radius <= 0.0 {
            self.reset();
            return (false, false);
        }
        self.radius = radius;
        (true, false)
    }
}

fn shrink_vec<T>(buf: &mut Vec<T>, cap: usize) {
    if buf.capacity() > cap {
        buf.clear();
        buf.shrink_to(cap);
    }
}

/// Reusable zero-allocation scratch arena for [`ProfileAccelerator`] queries.
///
/// Allocate one per worker thread or pool slot and reuse across queries; call
/// [`Self::release`] when returning to a pool to trim overgrown buffers.
#[derive(Debug)]
pub struct AccelScratch {
    fwd: SideTable,
    rev: SideTable,
    pot: PotTable,
    heap: BinaryHeap<(MinDistF32, NodeId)>,
    cand_fwd: Vec<NodeId>,
    cand_rev: Vec<NodeId>,
    cand_nodes: Vec<NodeId>,
}

impl Default for AccelScratch {
    fn default() -> Self {
        Self::new()
    }
}

impl AccelScratch {
    /// Create a fresh reusable scratch arena without upfront heap allocation.
    #[must_use]
    pub fn new() -> Self {
        Self {
            fwd: SideTable::new(),
            rev: SideTable::new(),
            pot: PotTable::new(),
            heap: BinaryHeap::new(),
            cand_fwd: Vec::new(),
            cand_rev: Vec::new(),
            cand_nodes: Vec::new(),
        }
    }

    /// Clear transient state and shrink overgrown scratch buffers back to a bounded cap.
    pub fn release(&mut self) {
        self.fwd.release();
        self.rev.release();
        self.pot.release();
        self.heap.clear();
        if self.heap.capacity() > RETAINED_VEC_CAP {
            self.heap = BinaryHeap::new();
        }
        self.cand_fwd.clear();
        self.cand_rev.clear();
        self.cand_nodes.clear();
        shrink_vec(&mut self.cand_fwd, 1024);
        shrink_vec(&mut self.cand_rev, 1024);
        shrink_vec(&mut self.cand_nodes, 1024);
    }
}

/// Pre-materialized, weight-sorted sequential CSR projection of one [`Profile`].
///
/// Serves opt-in RAM-boosted `pair` and `cross` queries with exact parity against
/// [`Searcher`](crate::search::Searcher) while eliminating per-hop edge-type filtering,
/// `penalty[v]`/`degree[v]` cache misses, and unsorted adjacency scans.
#[derive(Debug)]
pub struct ProfileAccelerator {
    profile_name: String,
    allowed_types: u64,
    direction: Direction,
    hub_threshold: u32,
    exempt_endpoints: bool,
    bidirectional_eligible: bool,
    node_count: usize,
    rules: HopRules,
    off: CsrOff,
    arcs: Vec<ProjArc>,
    hub_bits: Vec<u64>,
    has_exempt_arcs: bool,
    exempt_off: CsrOff,
    exempt_arcs: Vec<ProjArc>,
    /// Incoming endpoint-exempt arcs `u -> v` (keyed by target `v`, storing `ProjArc { target: u, weight }`)
    /// populated only for directed/asymmetric profiles with `mass_limits` + `exempt_endpoints == true`.
    exempt_in: FastMap<NodeId, Vec<ProjArc>>,
    min_weight: f32,
}

impl ProfileAccelerator {
    /// Build a profile accelerator sequentially on a single thread.
    #[must_use]
    pub fn build(g: &Graph, profile: &Profile) -> Self {
        Self::build_with_threads(g, profile, 1)
    }

    /// Build a profile accelerator, automatically parallelizing across CPU cores when
    /// `g.node_count() >= 100_000`.
    #[must_use]
    pub fn build_parallel(g: &Graph, profile: &Profile) -> Self {
        #[cfg(not(target_family = "wasm"))]
        let threads = if g.node_count() >= 100_000 {
            std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get).min(16)
        } else {
            1
        };
        #[cfg(target_family = "wasm")]
        let threads = 1;
        Self::build_with_threads(g, profile, threads)
    }

    /// Estimate the resident RAM footprint (in bytes) of a [`ProfileAccelerator`] for `profile`
    /// without allocating CSR buffers.
    #[must_use]
    pub fn estimate_bytes(g: &Graph, profile: &Profile) -> usize {
        #[cfg(not(target_family = "wasm"))]
        let threads = if g.node_count() >= 100_000 {
            std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get).min(16)
        } else {
            1
        };
        #[cfg(target_family = "wasm")]
        let threads = 1;
        Self::estimate_bytes_with_filter(g, profile, NoopHopFilter, threads)
    }

    /// Estimate the resident RAM footprint (in bytes) of a [`ProfileAccelerator`] built with
    /// `filter`, using a zero-allocation counting pass over `g`.
    #[must_use]
    pub fn estimate_bytes_with_filter<F: HopFilter>(g: &Graph, profile: &Profile, filter: F, threads: usize) -> usize {
        let n = g.node_count();
        if n == 0 {
            return 0;
        }
        let rules = HopRules::from_profile(profile);
        let gv = g.view_for(profile).with_rules(&rules);
        let dir_sym = match profile.direction {
            Direction::Undirected => true,
            Direction::Schema | Direction::SchemaReverse => (profile.allowed_types & g.directed_mask()) == 0,
            Direction::Outgoing | Direction::Incoming => false,
        };
        let bidirectional_eligible = dir_sym && g.is_symmetric_weights() && filter.is_symmetric();
        let has_exempt_rules = rules.exempt_endpoints && !rules.is_empty();
        let need_exempt_in = has_exempt_rules && !bidirectional_eligible;
        let limited_mask = rules.limited_mask;
        let exempt_endpoints = rules.exempt_endpoints;

        let count_range = |node_start: usize, node_end: usize| -> (u64, u64, u64) {
            let mut normal = 0u64;
            let mut exempt_out = 0u64;
            let mut exempt_in = 0u64;
            for u_idx in node_start..node_end {
                #[expect(clippy::cast_possible_truncation, reason = "graph node count fits in NodeId (u32)")]
                let u = u_idx as NodeId;
                let u_deg = g.degree(u);
                g.for_each_arc(u, |v, code, arc| {
                    if v == u || !gv.code_allowed(code) {
                        return true;
                    }
                    let t = code & TYPE_MASK;
                    let is_fwd = (code & FORWARD) != 0;
                    if !F::IS_NOOP && !filter.allow_hop(g, u, v, arc, t, is_fwd) {
                        return true;
                    }
                    if limited_mask != 0 && (limited_mask & (1u64 << t)) != 0 {
                        let lim = rules.limit[t as usize];
                        let obj_deg = if is_fwd { g.degree(v) } else { u_deg };
                        if obj_deg > lim {
                            if exempt_endpoints {
                                if !is_fwd {
                                    exempt_out += 1;
                                } else if need_exempt_in {
                                    exempt_in += 1;
                                }
                            }
                            return true;
                        }
                    }
                    normal += 1;
                    true
                });
            }
            (normal, exempt_out, exempt_in)
        };

        #[cfg(not(target_family = "wasm"))]
        let num_words = n.div_ceil(64);
        #[cfg(not(target_family = "wasm"))]
        let eff_threads = threads.max(1).min(num_words.max(1));
        #[cfg(target_family = "wasm")]
        let eff_threads = {
            let _ = threads;
            1usize
        };

        let (total_arcs, total_exempt, total_exempt_in) = if eff_threads == 1 {
            count_range(0, n)
        } else {
            #[cfg(not(target_family = "wasm"))]
            {
                let words_per_thread = num_words.div_ceil(eff_threads);
                let chunk_nodes = words_per_thread * 64;
                std::thread::scope(|scope| {
                    let handles: Vec<_> = (0..n)
                        .step_by(chunk_nodes)
                        .map(|start| scope.spawn(move || count_range(start, (start + chunk_nodes).min(n))))
                        .collect();
                    let (mut tn, mut te, mut ti) = (0u64, 0u64, 0u64);
                    for handle in handles {
                        let (n_arcs, n_exempt, n_exempt_in) = match handle.join() {
                            Ok(v) => v,
                            Err(payload) => std::panic::resume_unwind(payload),
                        };
                        tn += n_arcs;
                        te += n_exempt;
                        ti += n_exempt_in;
                    }
                    (tn, te, ti)
                })
            }
            #[cfg(target_family = "wasm")]
            unreachable!()
        };

        #[expect(
            clippy::cast_possible_truncation,
            reason = "projected arc counts are bounded by resident memory address space"
        )]
        Self::projected_resident_bytes(n, total_arcs as usize, total_exempt as usize, total_exempt_in as usize)
    }

    #[inline]
    fn projected_resident_bytes(
        node_count: usize,
        total_arcs: usize,
        total_exempt: usize,
        total_exempt_in: usize,
    ) -> usize {
        if node_count == 0 {
            return 0;
        }
        let off_elem = if u32::try_from(total_arcs).is_ok() { 4 } else { 8 };
        let off_bytes = (node_count + 1).saturating_mul(off_elem);
        let exempt_off_bytes = if total_exempt > 0 {
            let e_elem = if u32::try_from(total_exempt).is_ok() { 4 } else { 8 };
            (node_count + 1).saturating_mul(e_elem)
        } else {
            0
        };
        let hub_bytes = node_count.div_ceil(64).saturating_mul(std::mem::size_of::<u64>());
        let arcs_bytes = total_arcs.saturating_mul(std::mem::size_of::<ProjArc>());
        let exempt_arcs_bytes = total_exempt.saturating_mul(std::mem::size_of::<ProjArc>());
        let exempt_in_bytes = total_exempt_in.saturating_mul(std::mem::size_of::<ProjArc>());
        off_bytes
            .saturating_add(exempt_off_bytes)
            .saturating_add(hub_bytes)
            .saturating_add(arcs_bytes)
            .saturating_add(exempt_arcs_bytes)
            .saturating_add(exempt_in_bytes)
    }

    /// Build a profile accelerator using up to `threads` worker threads.
    #[must_use]
    pub fn build_with_threads(g: &Graph, profile: &Profile, threads: usize) -> Self {
        Self::build_with_filter(g, profile, NoopHopFilter, threads)
    }

    /// Build a profile accelerator pre-filtered by a static [`HopFilter`], using up to `threads`
    /// worker threads.
    ///
    /// Pass the same `filter` to [`Self::pair_with_filter_and_cancel`] and
    /// [`Self::cross_with_filter_and_cancel`] so exact path reconstruction enforces the identical
    /// arc predicate.
    ///
    /// # Panics
    ///
    /// Panics if the projected arc count overflows `usize` on 32-bit platforms.
    #[must_use]
    pub fn build_with_filter<F: HopFilter>(g: &Graph, profile: &Profile, filter: F, threads: usize) -> Self {
        match Self::build_internal(g, profile, filter, None, threads) {
            Some(accel) => accel,
            None => unreachable!("unbounded ProfileAccelerator build cannot exceed budget"),
        }
    }

    /// Attempt to build a profile accelerator only if its projected resident RAM footprint fits
    /// within `max_bytes`.
    ///
    /// Returns `None` immediately after the counting pass — **before** allocating the CSR arc
    /// arrays — if the projected memory exceeds `max_bytes`.
    #[must_use]
    pub fn try_build_with_budget<F: HopFilter>(
        g: &Graph,
        profile: &Profile,
        filter: F,
        max_bytes: usize,
        threads: usize,
    ) -> Option<Self> {
        Self::build_internal(g, profile, filter, Some(max_bytes), threads)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "multi-step routine kept inline for sequential readability and performance"
    )]
    #[expect(
        clippy::many_single_char_names,
        reason = "graph projection uses standard mathematical notation (g, n, u, v, t, w)"
    )]
    fn build_internal<F: HopFilter>(
        g: &Graph,
        profile: &Profile,
        filter: F,
        max_bytes: Option<usize>,
        threads: usize,
    ) -> Option<Self> {
        let n = g.node_count();
        let rules = HopRules::from_profile(profile);
        let gv = g.view_for(profile).with_rules(&rules);
        let dir_sym = match profile.direction {
            Direction::Undirected => true,
            Direction::Schema | Direction::SchemaReverse => (profile.allowed_types & g.directed_mask()) == 0,
            Direction::Outgoing | Direction::Incoming => false,
        };
        let bidirectional_eligible = dir_sym && g.is_symmetric_weights() && filter.is_symmetric();
        let has_exempt_rules = rules.exempt_endpoints && !rules.is_empty();
        let need_exempt_in = has_exempt_rules && !bidirectional_eligible;

        if n == 0 {
            return Some(Self {
                profile_name: profile.name.clone(),
                allowed_types: profile.allowed_types,
                direction: profile.direction,
                hub_threshold: profile.hub_threshold,
                exempt_endpoints: profile.exempt_endpoints,
                bidirectional_eligible,
                node_count: 0,
                rules,
                off: CsrOff::from_u64_vec(vec![0]),
                arcs: Vec::new(),
                hub_bits: Vec::new(),
                has_exempt_arcs: false,
                exempt_off: CsrOff::from_u64_vec(Vec::new()),
                exempt_arcs: Vec::new(),
                exempt_in: FastMap::default(),
                min_weight: 0.0,
            });
        }

        // Fast-fail in O(1) before allocating `hub_bits`/`counts` when even the zero-arc minimum exceeds `max_bytes`.
        if let Some(limit) = max_bytes
            && Self::projected_resident_bytes(n, 0, 0, 0) > limit
        {
            return None;
        }

        let num_words = n.div_ceil(64);
        #[cfg(not(target_family = "wasm"))]
        let eff_threads = threads.max(1).min(num_words.max(1));
        #[cfg(target_family = "wasm")]
        let eff_threads = {
            let _ = threads;
            1usize
        };
        #[cfg(not(target_family = "wasm"))]
        let words_per_thread = num_words.div_ceil(eff_threads);

        let mut hub_bits = vec![0u64; num_words];
        let mut counts = vec![0u32; n];
        let mut exempt_counts = if has_exempt_rules { vec![0u32; n] } else { Vec::new() };
        let hub_threshold = profile.hub_threshold;
        let limited_mask = rules.limited_mask;
        let exempt_endpoints = rules.exempt_endpoints;

        // Pass 1: count normal & exempt arcs per node and build L3-resident `hub_bits`.
        let count_chunk = |node_start: usize,
                           node_end: usize,
                           hub_slice: &mut [u64],
                           cnt_slice: &mut [u32],
                           ecnt_slice: &mut [u32]|
         -> u64 {
            let mut local_exempt_in = 0u64;
            for u_idx in node_start..node_end {
                #[expect(clippy::cast_possible_truncation, reason = "graph node count fits in NodeId (u32)")]
                let u = u_idx as NodeId;
                let local = u_idx - node_start;
                let u_deg = g.degree(u);
                if u_deg > hub_threshold {
                    hub_slice[local >> 6] |= 1u64 << (local & 63);
                }
                let mut cnt = 0u32;
                let mut ecnt = 0u32;
                g.for_each_arc(u, |v, code, arc| {
                    if v == u || !gv.code_allowed(code) {
                        return true;
                    }
                    let t = code & TYPE_MASK;
                    let is_fwd = (code & FORWARD) != 0;
                    if !F::IS_NOOP && !filter.allow_hop(g, u, v, arc, t, is_fwd) {
                        return true;
                    }
                    if limited_mask != 0 && (limited_mask & (1u64 << t)) != 0 {
                        let lim = rules.limit[t as usize];
                        let obj_deg = if is_fwd { g.degree(v) } else { u_deg };
                        if obj_deg > lim {
                            if exempt_endpoints {
                                if !is_fwd {
                                    ecnt += 1;
                                } else if need_exempt_in {
                                    local_exempt_in += 1;
                                }
                            }
                            return true;
                        }
                    }
                    cnt += 1;
                    true
                });
                cnt_slice[local] = cnt;
                if has_exempt_rules {
                    ecnt_slice[local] = ecnt;
                }
            }
            local_exempt_in
        };

        let total_exempt_in: u64 = if eff_threads == 1 {
            count_chunk(0, n, &mut hub_bits, &mut counts, &mut exempt_counts)
        } else {
            #[cfg(not(target_family = "wasm"))]
            {
                std::thread::scope(|scope| {
                    let mut hub_rest = hub_bits.as_mut_slice();
                    let mut cnt_rest = counts.as_mut_slice();
                    let mut ecnt_rest = exempt_counts.as_mut_slice();
                    let mut handles = Vec::with_capacity(eff_threads);
                    let mut node_start = 0usize;
                    while node_start < n {
                        let take_words = words_per_thread.min(hub_rest.len());
                        let node_end = (node_start + take_words * 64).min(n);
                        let take_nodes = node_end - node_start;
                        let (h_chunk, h_tail) = hub_rest.split_at_mut(take_words);
                        let (c_chunk, c_tail) = cnt_rest.split_at_mut(take_nodes);
                        let (e_chunk, e_tail) = if has_exempt_rules {
                            ecnt_rest.split_at_mut(take_nodes)
                        } else {
                            (&mut [][..], &mut [][..])
                        };
                        hub_rest = h_tail;
                        cnt_rest = c_tail;
                        ecnt_rest = e_tail;
                        let s = node_start;
                        let e = node_end;
                        handles.push(scope.spawn(move || count_chunk(s, e, h_chunk, c_chunk, e_chunk)));
                        node_start = node_end;
                    }
                    handles
                        .into_iter()
                        .map(|h| match h.join() {
                            Ok(v) => v,
                            Err(payload) => std::panic::resume_unwind(payload),
                        })
                        .sum()
                })
            }
            #[cfg(target_family = "wasm")]
            unreachable!()
        };

        // Sum totals and enforce budget BEFORE allocating `off_u64` / `exempt_off_u64`
        // (avoids a 16+ B/node offset spike before budget rejection).
        let total_arcs_u64: u64 = counts.iter().map(|&c| u64::from(c)).sum();
        let total_exempt_u64: u64 =
            if has_exempt_rules { exempt_counts.iter().map(|&c| u64::from(c)).sum() } else { 0 };
        let (Ok(total_arcs), Ok(total_exempt), Ok(total_exempt_in_usize)) =
            (usize::try_from(total_arcs_u64), usize::try_from(total_exempt_u64), usize::try_from(total_exempt_in))
        else {
            return None;
        };

        if let Some(limit) = max_bytes {
            let projected = Self::projected_resident_bytes(n, total_arcs, total_exempt, total_exempt_in_usize);
            if projected > limit {
                return None;
            }
        }

        // Prefix sum offsets (allocated only after budget check passes).
        let mut off_u64 = Vec::with_capacity(n + 1);
        let mut acc = 0u64;
        off_u64.push(0);
        for &c in &counts {
            acc += u64::from(c);
            off_u64.push(acc);
        }
        drop(counts);

        let exempt_off_u64 = if total_exempt > 0 {
            let mut eoff = Vec::with_capacity(n + 1);
            let mut cur = 0u64;
            eoff.push(0);
            for &c in &exempt_counts {
                cur += u64::from(c);
                eoff.push(cur);
            }
            eoff
        } else {
            Vec::new()
        };
        drop(exempt_counts);

        let mut arcs = vec![ProjArc::ZERO; total_arcs];
        let mut exempt_arcs = vec![ProjArc::ZERO; total_exempt];
        let has_exempt_out = total_exempt > 0;

        // Pass 2: materialize effective weights, write into disjoint CSR slices, and sort rows.
        let fill_chunk = |node_start: usize,
                          node_end: usize,
                          off_ref: &[u64],
                          eoff_ref: &[u64],
                          arcs_chunk: &mut [ProjArc],
                          exempt_chunk: &mut [ProjArc]|
         -> (f32, FastMap<NodeId, Vec<ProjArc>>) {
            let base_off = off_ref[node_start];
            let exempt_base = if has_exempt_out { eoff_ref[node_start] } else { 0 };
            let mut local_min = f32::INFINITY;
            let mut local_exempt_in: FastMap<NodeId, Vec<ProjArc>> = FastMap::default();

            for u_idx in node_start..node_end {
                #[expect(clippy::cast_possible_truncation, reason = "graph node count fits in NodeId (u32)")]
                let u = u_idx as NodeId;
                let u_deg = g.degree(u);
                #[expect(clippy::cast_possible_truncation, reason = "chunk-local CSR arc offsets fit in usize")]
                let row_start = (off_ref[u_idx] - base_off) as usize;
                let mut pos = row_start;
                #[expect(clippy::cast_possible_truncation, reason = "chunk-local exempt CSR arc offsets fit in usize")]
                let erow_start = if has_exempt_out { (eoff_ref[u_idx] - exempt_base) as usize } else { 0 };
                let mut epos = erow_start;

                g.for_each_arc(u, |v, code, arc| {
                    if v == u || !gv.code_allowed(code) {
                        return true;
                    }
                    let t = code & TYPE_MASK;
                    let is_fwd = (code & FORWARD) != 0;
                    if !F::IS_NOOP && !filter.allow_hop(g, u, v, arc, t, is_fwd) {
                        return true;
                    }
                    if limited_mask != 0 && (limited_mask & (1u64 << t)) != 0 {
                        let lim = rules.limit[t as usize];
                        let obj_deg = if is_fwd { g.degree(v) } else { u_deg };
                        if obj_deg > lim {
                            if exempt_endpoints {
                                let w = f64_to_f32_floor(gv.arc_weight_decoded(u, v, code, arc));
                                if !is_fwd {
                                    local_min = local_min.min(w);
                                    exempt_chunk[epos] = ProjArc { target: v, weight: w };
                                    epos += 1;
                                } else if need_exempt_in {
                                    local_min = local_min.min(w);
                                    local_exempt_in.entry(v).or_default().push(ProjArc { target: u, weight: w });
                                }
                            }
                            return true;
                        }
                    }
                    let w = f64_to_f32_floor(gv.arc_weight_decoded(u, v, code, arc));
                    local_min = local_min.min(w);
                    arcs_chunk[pos] = ProjArc { target: v, weight: w };
                    pos += 1;
                    true
                });

                sort_proj_row(&mut arcs_chunk[row_start..pos]);
                if has_exempt_out {
                    sort_proj_row(&mut exempt_chunk[erow_start..epos]);
                }
            }
            (local_min, local_exempt_in)
        };

        let mut min_weight = f32::INFINITY;
        let mut exempt_in: FastMap<NodeId, Vec<ProjArc>> = FastMap::default();

        if eff_threads == 1 {
            let (lm, lin) = fill_chunk(0, n, &off_u64, &exempt_off_u64, &mut arcs, &mut exempt_arcs);
            min_weight = lm;
            exempt_in = lin;
        } else {
            #[cfg(not(target_family = "wasm"))]
            std::thread::scope(|scope| {
                let off_ref = off_u64.as_slice();
                let eoff_ref = exempt_off_u64.as_slice();
                let mut arcs_rest = arcs.as_mut_slice();
                let mut exempt_rest = exempt_arcs.as_mut_slice();
                let mut handles = Vec::with_capacity(eff_threads);
                let mut node_start = 0usize;
                while node_start < n {
                    let node_end = (node_start + words_per_thread * 64).min(n);
                    #[expect(
                        clippy::cast_possible_truncation,
                        reason = "resident projected slice length fits in usize"
                    )]
                    let take_arcs = (off_ref[node_end] - off_ref[node_start]) as usize;
                    #[expect(clippy::cast_possible_truncation, reason = "resident exempt slice length fits in usize")]
                    let take_exempt =
                        if has_exempt_out { (eoff_ref[node_end] - eoff_ref[node_start]) as usize } else { 0 };
                    let (a_chunk, a_tail) = arcs_rest.split_at_mut(take_arcs);
                    let (e_chunk, e_tail) = exempt_rest.split_at_mut(take_exempt);
                    arcs_rest = a_tail;
                    exempt_rest = e_tail;
                    let s = node_start;
                    let e = node_end;
                    handles.push(scope.spawn(move || fill_chunk(s, e, off_ref, eoff_ref, a_chunk, e_chunk)));
                    node_start = node_end;
                }
                for h in handles {
                    let (lm, lin) = match h.join() {
                        Ok(v) => v,
                        Err(payload) => std::panic::resume_unwind(payload),
                    };
                    min_weight = min_weight.min(lm);
                    for (k, mut vs) in lin {
                        exempt_in.entry(k).or_default().append(&mut vs);
                    }
                }
            });
        }

        for row in exempt_in.values_mut() {
            sort_proj_row(row);
            row.shrink_to_fit();
        }

        if !min_weight.is_finite() {
            min_weight = 0.0;
        }
        let has_exempt_arcs = !exempt_arcs.is_empty() || !exempt_in.is_empty();
        let off = CsrOff::from_u64_vec(off_u64);
        let exempt_off = CsrOff::from_u64_vec(exempt_off_u64);

        Some(Self {
            profile_name: profile.name.clone(),
            allowed_types: profile.allowed_types,
            direction: profile.direction,
            hub_threshold: profile.hub_threshold,
            exempt_endpoints: profile.exempt_endpoints,
            bidirectional_eligible,
            node_count: n,
            rules,
            off,
            arcs,
            hub_bits,
            has_exempt_arcs,
            exempt_off,
            exempt_arcs,
            exempt_in,
            min_weight,
        })
    }

    /// Name of the [`Profile`] this accelerator was built from.
    #[must_use]
    pub fn profile_name(&self) -> &str {
        &self.profile_name
    }

    /// Number of nodes covered by this accelerator.
    #[must_use]
    pub const fn node_count(&self) -> usize {
        self.node_count
    }

    /// Number of projected normal arcs stored in this accelerator.
    #[must_use]
    pub fn arc_count(&self) -> usize {
        self.arcs.len()
    }

    /// Whether bidirectional meet-in-the-middle search is eligible for this profile.
    #[must_use]
    pub const fn is_bidirectional_eligible(&self) -> bool {
        self.bidirectional_eligible
    }

    /// Allowed edge-type bitmask baked into this accelerator.
    #[must_use]
    pub const fn allowed_types(&self) -> u64 {
        self.allowed_types
    }

    /// Traversal direction baked into this accelerator.
    #[must_use]
    pub const fn direction(&self) -> Direction {
        self.direction
    }

    /// Hub degree threshold baked into this accelerator.
    #[must_use]
    pub const fn hub_threshold(&self) -> u32 {
        self.hub_threshold
    }

    /// Whether query source/target endpoints are exempt from `mass_limits`.
    #[must_use]
    pub const fn exempt_endpoints(&self) -> bool {
        self.exempt_endpoints
    }

    /// Whether any endpoint-exempt arcs were materialized for this profile.
    #[must_use]
    pub const fn has_exempt_arcs(&self) -> bool {
        self.has_exempt_arcs
    }

    /// Returns `true` if this accelerator matches `graph` and `profile` structurally and can serve
    /// exact queries for them.
    #[must_use]
    pub fn matches_profile(&self, graph: &Graph, profile: &Profile) -> bool {
        self.node_count == graph.node_count()
            && self.allowed_types == profile.allowed_types
            && self.direction == profile.direction
            && self.hub_threshold == profile.hub_threshold
            && self.exempt_endpoints == profile.exempt_endpoints
            && self.rules == HopRules::from_profile(profile)
    }

    /// Exact resident heap bytes of the projected CSR offsets, arcs, hub bitset, and exempt tables.
    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        let exempt_in_bytes: usize =
            self.exempt_in.values().map(|v| v.capacity() * std::mem::size_of::<ProjArc>()).sum();
        self.off.byte_len()
            + self.arcs.capacity() * std::mem::size_of::<ProjArc>()
            + self.hub_bits.capacity() * std::mem::size_of::<u64>()
            + self.exempt_off.byte_len()
            + self.exempt_arcs.capacity() * std::mem::size_of::<ProjArc>()
            + exempt_in_bytes
    }

    #[inline]
    fn is_hub(&self, u: NodeId) -> bool {
        let idx = u as usize;
        (self.hub_bits[idx >> 6] & (1u64 << (idx & 63))) != 0
    }

    #[inline]
    fn row(&self, u: NodeId) -> &[ProjArc] {
        let r = self.off.arcs(u);
        &self.arcs[r.start..r.end]
    }

    #[inline]
    fn exempt_row(&self, u: NodeId) -> &[ProjArc] {
        if self.exempt_arcs.is_empty() {
            return &[];
        }
        let r = self.exempt_off.arcs(u);
        &self.exempt_arcs[r.start..r.end]
    }

    /// Find the cheapest hop-constrained path from `source` to `target` without cancellation.
    pub fn pair(
        &self,
        base_graph: &Graph,
        scratch: &mut AccelScratch,
        source: NodeId,
        target: NodeId,
        cost_cap: f64,
        max_hops: u8,
    ) -> (Option<Path>, SearchStats) {
        self.pair_with_cancel(base_graph, scratch, source, target, cost_cap, max_hops, CancelToken::none())
    }

    /// Find the cheapest hop-constrained path from `source` to `target` with cooperative cancellation.
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
    )]
    pub fn pair_with_cancel(
        &self,
        base_graph: &Graph,
        scratch: &mut AccelScratch,
        source: NodeId,
        target: NodeId,
        cost_cap: f64,
        max_hops: u8,
        cancel: CancelToken<'_>,
    ) -> (Option<Path>, SearchStats) {
        self.pair_with_filter_and_cancel(base_graph, NoopHopFilter, scratch, source, target, cost_cap, max_hops, cancel)
    }

    /// Find the cheapest hop-constrained path from `source` to `target` using the same static
    /// [`HopFilter`] that was supplied to [`Self::build_with_filter`].
    #[expect(
        clippy::too_many_arguments,
        reason = "internal call passes explicit algorithmic parameters without wrapper allocation"
    )]
    pub fn pair_with_filter_and_cancel<F: HopFilter>(
        &self,
        base_graph: &Graph,
        filter: F,
        scratch: &mut AccelScratch,
        source: NodeId,
        target: NodeId,
        cost_cap: f64,
        max_hops: u8,
        cancel: CancelToken<'_>,
    ) -> (Option<Path>, SearchStats) {
        if base_graph.node_count() != self.node_count
            || (source as usize) >= self.node_count
            || (target as usize) >= self.node_count
            || cost_cap.is_nan()
            || cost_cap <= 0.0
        {
            return (None, SearchStats::default());
        }
        if cancel.is_cancelled() {
            return (None, SearchStats { cancelled: true, ..SearchStats::default() });
        }
        if source == target {
            return (Some(Path { nodes: vec![source], hops: Vec::new(), cost: 0.0 }), SearchStats::default());
        }
        if max_hops == 0 {
            return (None, SearchStats::default());
        }
        if max_hops == 1 {
            return self.pair_one_hop(base_graph, filter, source, target, cost_cap);
        }
        if self.bidirectional_eligible {
            self.pair_bidir(base_graph, filter, scratch, source, target, cost_cap, max_hops, cancel)
        } else {
            self.pair_forward(base_graph, filter, scratch, source, target, cost_cap, max_hops, cancel)
        }
    }

    /// Direct 1-hop fast path (`max_hops == 1`).
    fn pair_one_hop<F: HopFilter>(
        &self,
        base_graph: &Graph,
        filter: F,
        source: NodeId,
        target: NodeId,
        cost_cap: f64,
    ) -> (Option<Path>, SearchStats) {
        let cap_limit = cost_cap + cost_eps(cost_cap);
        let mut stats = SearchStats { settled: 1, rounds: 1, ..SearchStats::default() };
        let mut found = false;

        for a in self.row(source) {
            if f64::from(a.weight) > cap_limit {
                break;
            }
            stats.relaxed += 1;
            if a.target == target {
                found = true;
                break;
            }
        }
        if !found && self.has_exempt_arcs {
            for a in self.exempt_row(source) {
                if f64::from(a.weight) > cap_limit {
                    break;
                }
                stats.relaxed += 1;
                if a.target == target {
                    found = true;
                    break;
                }
            }
        }
        if !found && self.has_exempt_arcs {
            if self.bidirectional_eligible {
                for a in self.exempt_row(target) {
                    if f64::from(a.weight) > cap_limit {
                        break;
                    }
                    stats.relaxed += 1;
                    if a.target == source {
                        found = true;
                        break;
                    }
                }
            } else if let Some(in_arcs) = self.exempt_in.get(&target) {
                for a in in_arcs {
                    if f64::from(a.weight) > cap_limit {
                        break;
                    }
                    stats.relaxed += 1;
                    if a.target == source {
                        found = true;
                        break;
                    }
                }
            }
        }

        if !found {
            return (None, stats);
        }
        let path = self.reconstruct_exact_path(base_graph, filter, &[source, target]).filter(|p| p.cost <= cap_limit);
        (path, stats)
    }

    /// Hybrid bidirectional meet-in-the-middle search for undirected symmetric profiles,
    /// escalating to reverse-potential A* when frontier work exceeds [`HYBRID_ASTAR_THRESHOLD`]
    /// with at least 2 rounds remaining.
    #[expect(
        clippy::too_many_lines,
        clippy::too_many_arguments,
        reason = "hot-path algorithm keeps state and parameters flat to avoid indirection"
    )]
    fn pair_bidir<F: HopFilter>(
        &self,
        base_graph: &Graph,
        filter: F,
        scratch: &mut AccelScratch,
        source: NodeId,
        target: NodeId,
        cost_cap: f64,
        max_hops: u8,
        cancel: CancelToken<'_>,
    ) -> (Option<Path>, SearchStats) {
        let cap_limit = cost_cap + cost_eps(cost_cap);
        let min_w = f64::from(self.min_weight);
        let has_cancel = cancel.is_enabled();
        let src_has_exempt = self.has_exempt_arcs && !self.exempt_row(source).is_empty();
        let dst_has_exempt = self.has_exempt_arcs && !self.exempt_row(target).is_empty();

        scratch.fwd.init(source);
        scratch.rev.init(target);

        let mut stats = SearchStats { settled: 2, ..SearchStats::default() };
        let mut best_path: Option<Path> = None;
        let mut best_exact = cap_limit;
        let mut ops = 0u64;

        while scratch.fwd.round + scratch.rev.round < max_hops {
            if has_cancel && cancel.is_cancelled() {
                stats.cancelled = true;
                return (None, stats);
            }

            let remaining = max_hops - scratch.fwd.round - scratch.rev.round;
            let fwd_empty = scratch.fwd.frontier.is_empty();
            let rev_empty = scratch.rev.frontier.is_empty();

            if fwd_empty && (scratch.rev.round > 0 || !dst_has_exempt) {
                break;
            }
            if rev_empty && (scratch.fwd.round > 0 || !src_has_exempt) {
                break;
            }

            // Estimate frontier arc work (capped slightly above threshold so we never spin).
            let fwd_work = if fwd_empty {
                usize::MAX
            } else {
                let mut w = if scratch.fwd.round == 0 { self.exempt_row(source).len() } else { 0 };
                for &u in &scratch.fwd.frontier {
                    w = w.saturating_add(self.row(u).len());
                    if w > HYBRID_ASTAR_THRESHOLD + 1 {
                        break;
                    }
                }
                w
            };
            let rev_work = if rev_empty {
                usize::MAX
            } else {
                let mut w = if scratch.rev.round == 0 { self.exempt_row(target).len() } else { 0 };
                for &u in &scratch.rev.frontier {
                    w = w.saturating_add(self.row(u).len());
                    if w > HYBRID_ASTAR_THRESHOLD + 1 {
                        break;
                    }
                }
                w
            };

            if !fwd_empty && !rev_empty && remaining >= 2 && fwd_work.min(rev_work) > HYBRID_ASTAR_THRESHOLD {
                return self.pair_astar(
                    base_graph, filter, scratch, source, target, cost_cap, max_hops, best_path, best_exact, stats,
                    cancel,
                );
            }

            let expand_fwd = if fwd_empty {
                false
            } else if rev_empty {
                true
            } else if remaining == 1 && scratch.rev.round == 0 && dst_has_exempt {
                false
            } else if remaining == 1 && scratch.fwd.round == 0 && src_has_exempt {
                true
            } else {
                fwd_work <= rev_work
            };

            let is_final = remaining == 1;
            let (cur, other, cur_start, other_start) = if expand_fwd {
                (&mut scratch.fwd, &scratch.rev, source, target)
            } else {
                (&mut scratch.rev, &scratch.fwd, target, source)
            };

            let is_first = cur.round == 0;
            let cur_round = cur.round;
            let other_round = other.round;

            for i in 0..cur.frontier.len() {
                if has_cancel {
                    ops += 1;
                    if ops.trailing_zeros() >= 8 && cancel.is_cancelled() {
                        stats.cancelled = true;
                        return (None, stats);
                    }
                }
                let u = cur.frontier[i];
                let du = cur.get_dist(u);
                if best_path.is_some() {
                    if du + min_w >= best_exact {
                        continue;
                    }
                } else if du + min_w > cap_limit {
                    continue;
                }

                let rows: [&[ProjArc]; 2] =
                    if is_first { [self.row(u), self.exempt_row(u)] } else { [self.row(u), &[]] };

                for slice in rows {
                    for a in slice {
                        let nc = du + f64::from(a.weight);
                        if best_path.is_some() {
                            if nc >= best_exact {
                                break;
                            }
                        } else if nc > cap_limit {
                            break;
                        }
                        let v = a.target;
                        if v != other_start && self.is_hub(v) {
                            continue;
                        }
                        stats.relaxed += 1;

                        if let Some(oslot) = other.get_slot(v) {
                            let total_lb = nc + oslot.dist;
                            let cand_ok =
                                if best_path.is_some() { total_lb < best_exact } else { total_lb <= cap_limit };
                            if cand_ok {
                                let built = if expand_fwd {
                                    cur.reconstruct_chain(cur_start, u, cur_round, &mut scratch.cand_fwd)
                                        && other.reconstruct_chain(other_start, v, other_round, &mut scratch.cand_rev)
                                } else {
                                    other.reconstruct_chain(other_start, v, other_round, &mut scratch.cand_fwd)
                                        && cur.reconstruct_chain(cur_start, u, cur_round, &mut scratch.cand_rev)
                                };
                                if built {
                                    scratch.cand_nodes.clear();
                                    scratch.cand_nodes.extend(scratch.cand_fwd.iter().rev().copied());
                                    scratch.cand_nodes.extend(scratch.cand_rev.iter().copied());
                                    if scratch.cand_nodes.len() - 1 <= max_hops as usize
                                        && is_simple_nodes(&scratch.cand_nodes)
                                        && let Some(p) =
                                            self.reconstruct_exact_path(base_graph, filter, &scratch.cand_nodes)
                                        && p.cost <= cap_limit
                                        && (best_path.is_none() || p.cost < best_exact)
                                    {
                                        best_exact = p.cost;
                                        best_path = Some(p);
                                    }
                                }
                            }
                        }

                        if !is_final && v != other_start {
                            let can_extend =
                                if best_path.is_some() { nc + min_w < best_exact } else { nc + min_w <= cap_limit };
                            if can_extend && cur.would_improve(v, nc) {
                                cur.next_updates.push((v, nc, u));
                            }
                        }
                    }
                }
            }

            if is_final {
                cur.round += 1;
            } else {
                let added = cur.commit_updates(cur_round + 1);
                stats.settled += added as u64;
            }
            stats.rounds = stats.rounds.saturating_add(1);
        }

        (best_path, stats)
    }

    /// Reverse-potential A* fallback on undirected symmetric [`ProfileAccelerator`], reusing
    /// `scratch.pot`, `scratch.heap`, and any incumbent `best_path` already found by `pair_bidir`.
    #[expect(
        clippy::too_many_lines,
        clippy::too_many_arguments,
        reason = "hot-path algorithm keeps state and parameters flat to avoid indirection"
    )]
    fn pair_astar<F: HopFilter>(
        &self,
        base_graph: &Graph,
        filter: F,
        scratch: &mut AccelScratch,
        source: NodeId,
        target: NodeId,
        cost_cap: f64,
        max_hops: u8,
        mut best_path: Option<Path>,
        mut best_exact: f64,
        mut stats: SearchStats,
        cancel: CancelToken<'_>,
    ) -> (Option<Path>, SearchStats) {
        let cap_limit = cost_cap + cost_eps(cost_cap);
        let min_w = f64::from(self.min_weight);
        let has_cancel = cancel.is_enabled();

        let src_deg = self.row(source).len() + self.exempt_row(source).len();
        let dst_deg = self.row(target).len() + self.exempt_row(target).len();
        let flipped = dst_deg < src_deg;
        let (q_src, q_dst) = if flipped { (target, source) } else { (source, target) };

        let pot_radius = best_exact.min(cost_cap) * 0.5;
        let (has_pot, cancelled) =
            scratch.pot.build(&mut scratch.heap, self, &[q_dst], pot_radius, 65_536, 500_000, cancel);
        if cancelled {
            stats.cancelled = true;
            return (None, stats);
        }

        scratch.fwd.init(q_src);
        let mut ops = 0u64;

        for r in 1..=max_hops {
            if scratch.fwd.frontier.is_empty() {
                break;
            }
            if has_cancel && cancel.is_cancelled() {
                stats.cancelled = true;
                return (None, stats);
            }
            let is_first = r == 1;
            let is_final = r == max_hops;

            for i in 0..scratch.fwd.frontier.len() {
                if has_cancel {
                    ops += 1;
                    if ops.trailing_zeros() >= 8 && cancel.is_cancelled() {
                        stats.cancelled = true;
                        return (None, stats);
                    }
                }
                let u = scratch.fwd.frontier[i];
                let du = scratch.fwd.get_dist(u);
                if best_path.is_some() {
                    if du + min_w >= best_exact {
                        continue;
                    }
                } else if du + min_w > cap_limit {
                    continue;
                }

                let rows: [&[ProjArc]; 2] =
                    if is_first { [self.row(u), self.exempt_row(u)] } else { [self.row(u), &[]] };

                for slice in rows {
                    for a in slice {
                        let nc = du + f64::from(a.weight);
                        if best_path.is_some() {
                            if nc >= best_exact {
                                break;
                            }
                        } else if nc > cap_limit {
                            break;
                        }
                        let v = a.target;
                        if v != q_dst && self.is_hub(v) {
                            continue;
                        }
                        stats.relaxed += 1;

                        if v == q_dst {
                            if scratch.fwd.reconstruct_chain(q_src, u, r - 1, &mut scratch.cand_fwd) {
                                scratch.cand_nodes.clear();
                                scratch.cand_nodes.extend(scratch.cand_fwd.iter().rev().copied());
                                scratch.cand_nodes.push(q_dst);
                                if is_simple_nodes(&scratch.cand_nodes) {
                                    if flipped {
                                        scratch.cand_nodes.reverse();
                                    }
                                    if let Some(p) =
                                        self.reconstruct_exact_path(base_graph, filter, &scratch.cand_nodes)
                                        && p.cost <= cap_limit
                                        && (best_path.is_none() || p.cost < best_exact)
                                    {
                                        best_exact = p.cost;
                                        best_path = Some(p);
                                    }
                                }
                            }
                            continue;
                        }

                        if !is_final {
                            let h = if has_pot { scratch.pot.lower_bound(v) } else { min_w };
                            let est = nc + h.max(min_w);
                            let keep = if best_path.is_some() { est < best_exact } else { est <= cap_limit };
                            if keep && scratch.fwd.would_improve(v, nc) {
                                scratch.fwd.next_updates.push((v, nc, u));
                            }
                        }
                    }
                }
            }

            if !is_final {
                let added = scratch.fwd.commit_updates(r);
                stats.settled += added as u64;
            }
            stats.rounds = stats.rounds.saturating_add(1);
        }

        // Check endpoint-exempt arcs terminating at `q_dst` (all `fwd.slots` have level <= max_hops - 1).
        if self.has_exempt_arcs {
            for a in self.exempt_row(q_dst) {
                let w = f64::from(a.weight);
                if best_path.is_some() {
                    if w >= best_exact {
                        break;
                    }
                } else if w > cap_limit {
                    break;
                }
                let u = a.target;
                if let Some(slot) = scratch.fwd.get_slot(u) {
                    let nc = slot.dist + w;
                    let ok = if best_path.is_some() { nc < best_exact } else { nc <= cap_limit };
                    if ok && scratch.fwd.reconstruct_chain(q_src, u, slot.level, &mut scratch.cand_fwd) {
                        scratch.cand_nodes.clear();
                        scratch.cand_nodes.extend(scratch.cand_fwd.iter().rev().copied());
                        scratch.cand_nodes.push(q_dst);
                        if scratch.cand_nodes.len() - 1 <= max_hops as usize && is_simple_nodes(&scratch.cand_nodes) {
                            if flipped {
                                scratch.cand_nodes.reverse();
                            }
                            if let Some(p) = self.reconstruct_exact_path(base_graph, filter, &scratch.cand_nodes)
                                && p.cost <= cap_limit
                                && (best_path.is_none() || p.cost < best_exact)
                            {
                                best_exact = p.cost;
                                best_path = Some(p);
                            }
                        }
                    }
                }
            }
        }

        (best_path, stats)
    }

    /// Forward synchronous Bellman-Ford over the weight-sorted projection for directed or
    /// asymmetric profiles (`!self.bidirectional_eligible`).
    #[expect(
        clippy::too_many_lines,
        clippy::too_many_arguments,
        reason = "hot-path algorithm keeps state and parameters flat to avoid indirection"
    )]
    fn pair_forward<F: HopFilter>(
        &self,
        base_graph: &Graph,
        filter: F,
        scratch: &mut AccelScratch,
        source: NodeId,
        target: NodeId,
        cost_cap: f64,
        max_hops: u8,
        cancel: CancelToken<'_>,
    ) -> (Option<Path>, SearchStats) {
        let cap_limit = cost_cap + cost_eps(cost_cap);
        let min_w = f64::from(self.min_weight);
        let has_cancel = cancel.is_enabled();

        scratch.fwd.init(source);
        let mut stats = SearchStats { settled: 1, ..SearchStats::default() };
        let mut best_path: Option<Path> = None;
        let mut best_exact = cap_limit;
        let mut ops = 0u64;

        for r in 1..=max_hops {
            if scratch.fwd.frontier.is_empty() {
                break;
            }
            if has_cancel && cancel.is_cancelled() {
                stats.cancelled = true;
                return (None, stats);
            }
            let is_first = r == 1;
            let is_final = r == max_hops;

            for i in 0..scratch.fwd.frontier.len() {
                if has_cancel {
                    ops += 1;
                    if ops.trailing_zeros() >= 8 && cancel.is_cancelled() {
                        stats.cancelled = true;
                        return (None, stats);
                    }
                }
                let u = scratch.fwd.frontier[i];
                let du = scratch.fwd.get_dist(u);
                if best_path.is_some() {
                    if du + min_w >= best_exact {
                        continue;
                    }
                } else if du + min_w > cap_limit {
                    continue;
                }

                let rows: [&[ProjArc]; 2] =
                    if is_first { [self.row(u), self.exempt_row(u)] } else { [self.row(u), &[]] };

                for slice in rows {
                    for a in slice {
                        let nc = du + f64::from(a.weight);
                        if best_path.is_some() {
                            if nc >= best_exact {
                                break;
                            }
                        } else if nc > cap_limit {
                            break;
                        }
                        let v = a.target;
                        if v != target && self.is_hub(v) {
                            continue;
                        }
                        stats.relaxed += 1;

                        if v == target {
                            if scratch.fwd.reconstruct_chain(source, u, r - 1, &mut scratch.cand_fwd) {
                                scratch.cand_nodes.clear();
                                scratch.cand_nodes.extend(scratch.cand_fwd.iter().rev().copied());
                                scratch.cand_nodes.push(target);
                                if is_simple_nodes(&scratch.cand_nodes)
                                    && let Some(p) =
                                        self.reconstruct_exact_path(base_graph, filter, &scratch.cand_nodes)
                                    && p.cost <= cap_limit
                                    && (best_path.is_none() || p.cost < best_exact)
                                {
                                    best_exact = p.cost;
                                    best_path = Some(p);
                                }
                            }
                            continue;
                        }

                        if !is_final {
                            let keep =
                                if best_path.is_some() { nc + min_w < best_exact } else { nc + min_w <= cap_limit };
                            if keep && scratch.fwd.would_improve(v, nc) {
                                scratch.fwd.next_updates.push((v, nc, u));
                            }
                        }
                    }
                }
            }

            if !is_final {
                let added = scratch.fwd.commit_updates(r);
                stats.settled += added as u64;
            }
            stats.rounds = stats.rounds.saturating_add(1);
        }

        // Check incoming endpoint-exempt arcs into `target` (`fwd.slots` holds all nodes at level <= max_hops - 1).
        if let Some(in_arcs) = self.exempt_in.get(&target) {
            for a in in_arcs {
                let w = f64::from(a.weight);
                if best_path.is_some() {
                    if w >= best_exact {
                        break;
                    }
                } else if w > cap_limit {
                    break;
                }
                let u = a.target;
                if let Some(slot) = scratch.fwd.get_slot(u) {
                    let nc = slot.dist + w;
                    let ok = if best_path.is_some() { nc < best_exact } else { nc <= cap_limit };
                    if ok && scratch.fwd.reconstruct_chain(source, u, slot.level, &mut scratch.cand_fwd) {
                        scratch.cand_nodes.clear();
                        scratch.cand_nodes.extend(scratch.cand_fwd.iter().rev().copied());
                        scratch.cand_nodes.push(target);
                        if scratch.cand_nodes.len() - 1 <= max_hops as usize
                            && is_simple_nodes(&scratch.cand_nodes)
                            && let Some(p) = self.reconstruct_exact_path(base_graph, filter, &scratch.cand_nodes)
                            && p.cost <= cap_limit
                            && (best_path.is_none() || p.cost < best_exact)
                        {
                            best_exact = p.cost;
                            best_path = Some(p);
                        }
                    }
                }
            }
        }

        (best_path, stats)
    }

    /// Parallel all-pairs cross-product shortest paths between `left` and `right` (without cancellation).
    #[must_use]
    pub fn cross(
        &self,
        base_graph: &Graph,
        left: &[NodeId],
        right: &[NodeId],
        cost_cap: f64,
        max_hops: u8,
        threads: usize,
    ) -> Vec<(NodeId, NodeId, Path)> {
        self.cross_with_cancel(base_graph, left, right, cost_cap, max_hops, threads, CancelToken::none()).0
    }

    /// Parallel all-pairs cross-product shortest paths between `left` and `right` with cooperative
    /// cancellation.
    ///
    /// Returns `(hits, cancelled)` where `hits` contains every reachable `(u, v, path)` with
    /// `u in left`, `v in right`, `u != v`, `path.len() <= max_hops`, and `path.cost <= cost_cap`,
    /// deterministically ordered by `(u, v)`.
    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
    )]
    pub fn cross_with_cancel(
        &self,
        base_graph: &Graph,
        left: &[NodeId],
        right: &[NodeId],
        cost_cap: f64,
        max_hops: u8,
        threads: usize,
        cancel: CancelToken<'_>,
    ) -> (Vec<(NodeId, NodeId, Path)>, bool) {
        self.cross_with_filter_and_cancel(base_graph, NoopHopFilter, left, right, cost_cap, max_hops, threads, cancel)
    }

    /// Parallel all-pairs cross-product shortest paths using the same static [`HopFilter`] that
    /// was supplied to [`Self::build_with_filter`].
    ///
    /// Automatically flips traversal to run from the smaller side whenever the profile is
    /// bidirectional-eligible and `|right| < |left|`, reversing returned paths back to
    /// `left -> right`.
    #[must_use]
    #[expect(
        clippy::too_many_lines,
        clippy::too_many_arguments,
        reason = "hot-path algorithm keeps state and parameters flat to avoid indirection"
    )]
    pub fn cross_with_filter_and_cancel<F: HopFilter>(
        &self,
        base_graph: &Graph,
        filter: F,
        left: &[NodeId],
        right: &[NodeId],
        cost_cap: f64,
        max_hops: u8,
        threads: usize,
        cancel: CancelToken<'_>,
    ) -> (Vec<(NodeId, NodeId, Path)>, bool) {
        if cancel.is_cancelled() {
            return (Vec::new(), true);
        }
        if left.is_empty() || right.is_empty() || max_hops == 0 || cost_cap.is_nan() || cost_cap <= 0.0 {
            return (Vec::new(), false);
        }

        // Deduplicate and bounds-check `left` and `right`.
        let mut valid_left = Vec::with_capacity(left.len());
        let mut left_set: FastSet<NodeId> = FastSet::default();
        for &u in left {
            if (u as usize) < self.node_count && left_set.insert(u) {
                valid_left.push(u);
            }
        }
        let mut valid_right = Vec::with_capacity(right.len());
        let mut right_set: FastSet<NodeId> = FastSet::default();
        for &v in right {
            if (v as usize) < self.node_count && right_set.insert(v) {
                valid_right.push(v);
            }
        }
        if valid_left.is_empty() || valid_right.is_empty() {
            return (Vec::new(), false);
        }

        let flipped = self.bidirectional_eligible && valid_right.len() < valid_left.len();
        let (sources, targets, target_set) = if flipped {
            (valid_right.as_slice(), valid_left.as_slice(), &left_set)
        } else {
            (valid_left.as_slice(), valid_right.as_slice(), &right_set)
        };

        let cap_limit = cost_cap + cost_eps(cost_cap);

        // Build ONE shared reverse A* potential from `targets` for undirected symmetric profiles.
        let shared_pot = if self.bidirectional_eligible && max_hops > 1 && cost_cap.is_finite() {
            let mut pot = PotTable::new();
            let mut heap = BinaryHeap::new();
            let (ok, cancelled) = pot.build(&mut heap, self, targets, cost_cap * 0.5, 262_144, 2_000_000, cancel);
            if cancelled {
                return (Vec::new(), true);
            }
            ok.then_some(pot)
        } else {
            None
        };

        // Precompute incoming exempt index for `targets` when `has_exempt_arcs` is true.
        // Maps `predecessor_x -> Vec<(target, weight)>` so per-source checks are O(|settled|).
        let mut exempt_by_src: FastMap<NodeId, Vec<(NodeId, f32)>> = FastMap::default();
        if self.has_exempt_arcs {
            for &t in targets {
                let slice: &[ProjArc] = if self.bidirectional_eligible {
                    self.exempt_row(t)
                } else {
                    self.exempt_in.get(&t).map_or(&[][..], Vec::as_slice)
                };
                for a in slice {
                    if f64::from(a.weight) > cap_limit {
                        break;
                    }
                    exempt_by_src.entry(a.target).or_default().push((t, a.weight));
                }
            }
        }

        #[cfg(not(target_family = "wasm"))]
        let eff_threads = threads.max(1).min(sources.len());
        #[cfg(target_family = "wasm")]
        let eff_threads = {
            let _ = threads;
            1usize
        };

        let any_cancelled = AtomicBool::new(false);
        let run_chunk = |chunk: &[NodeId]| -> Vec<(NodeId, NodeId, Path)> {
            let mut scratch = AccelScratch::new();
            let mut local_hits = Vec::new();
            for &u in chunk {
                if any_cancelled.load(Ordering::Relaxed) || cancel.is_cancelled() {
                    any_cancelled.store(true, Ordering::Relaxed);
                    return Vec::new();
                }
                let cancelled = self.cross_from_source(
                    base_graph,
                    filter,
                    &mut scratch,
                    u,
                    target_set,
                    shared_pot.as_ref(),
                    &exempt_by_src,
                    cost_cap,
                    max_hops,
                    flipped,
                    cancel,
                    &mut local_hits,
                );
                if cancelled {
                    any_cancelled.store(true, Ordering::Relaxed);
                    return Vec::new();
                }
            }
            local_hits
        };

        let mut all_hits = if eff_threads == 1 {
            run_chunk(sources)
        } else {
            #[cfg(not(target_family = "wasm"))]
            {
                let chunk_len = sources.len().div_ceil(eff_threads);
                std::thread::scope(|scope| {
                    let handles: Vec<_> =
                        sources.chunks(chunk_len).map(|chunk| scope.spawn(move || run_chunk(chunk))).collect();
                    let mut merged = Vec::new();
                    for h in handles {
                        let chunk_hits = match h.join() {
                            Ok(v) => v,
                            Err(payload) => std::panic::resume_unwind(payload),
                        };
                        merged.extend(chunk_hits);
                    }
                    merged
                })
            }
            #[cfg(target_family = "wasm")]
            unreachable!()
        };

        if any_cancelled.load(Ordering::Relaxed) {
            return (Vec::new(), true);
        }
        all_hits.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        (all_hits, false)
    }

    /// Execute one source row of [`Self::cross_with_filter_and_cancel`]. Returns `true` if cancelled.
    #[expect(
        clippy::too_many_lines,
        clippy::too_many_arguments,
        reason = "hot-path algorithm keeps state and parameters flat to avoid indirection"
    )]
    fn cross_from_source<F: HopFilter>(
        &self,
        base_graph: &Graph,
        filter: F,
        scratch: &mut AccelScratch,
        source: NodeId,
        target_set: &FastSet<NodeId>,
        pot: Option<&PotTable>,
        exempt_by_src: &FastMap<NodeId, Vec<(NodeId, f32)>>,
        cost_cap: f64,
        max_hops: u8,
        flipped: bool,
        cancel: CancelToken<'_>,
        out: &mut Vec<(NodeId, NodeId, Path)>,
    ) -> bool {
        let cap_limit = cost_cap + cost_eps(cost_cap);
        let min_w = f64::from(self.min_weight);
        let has_cancel = cancel.is_enabled();

        scratch.fwd.init(source);
        let mut best_paths: FastMap<NodeId, Path> = FastMap::default();
        let mut ops = 0u64;

        for r in 1..=max_hops {
            if scratch.fwd.frontier.is_empty() {
                break;
            }
            if has_cancel && cancel.is_cancelled() {
                return true;
            }
            let is_first = r == 1;
            let is_final = r == max_hops;

            for i in 0..scratch.fwd.frontier.len() {
                if has_cancel {
                    ops += 1;
                    if ops.trailing_zeros() >= 8 && cancel.is_cancelled() {
                        return true;
                    }
                }
                let u = scratch.fwd.frontier[i];
                let du = scratch.fwd.get_dist(u);
                if du + min_w > cap_limit {
                    continue;
                }

                let rows: [&[ProjArc]; 2] =
                    if is_first { [self.row(u), self.exempt_row(u)] } else { [self.row(u), &[]] };

                for slice in rows {
                    for a in slice {
                        let nc = du + f64::from(a.weight);
                        if nc > cap_limit {
                            break;
                        }
                        let v = a.target;
                        let is_target = v != source && target_set.contains(&v);
                        if is_target {
                            let cur_best = best_paths.get(&v).map_or(f64::INFINITY, |p| p.cost);
                            let check = if cur_best.is_finite() { nc < cur_best } else { nc <= cap_limit };
                            if check && scratch.fwd.reconstruct_chain(source, u, r - 1, &mut scratch.cand_fwd) {
                                scratch.cand_nodes.clear();
                                scratch.cand_nodes.extend(scratch.cand_fwd.iter().rev().copied());
                                scratch.cand_nodes.push(v);
                                if is_simple_nodes(&scratch.cand_nodes) {
                                    if flipped {
                                        scratch.cand_nodes.reverse();
                                    }
                                    if let Some(p) =
                                        self.reconstruct_exact_path(base_graph, filter, &scratch.cand_nodes)
                                        && p.cost <= cap_limit
                                        && p.cost < cur_best
                                    {
                                        best_paths.insert(v, p);
                                    }
                                }
                            }
                        }

                        if !is_final && !self.is_hub(v) {
                            let h = pot.map_or(min_w, |p| p.lower_bound(v));
                            if nc + h <= cap_limit && scratch.fwd.would_improve(v, nc) {
                                scratch.fwd.next_updates.push((v, nc, u));
                            }
                        }
                    }
                }
            }

            if !is_final {
                let _ = scratch.fwd.commit_updates(r);
            }
        }

        // Check endpoint-exempt final hops into any mass-exempt `t in right_set`.
        // Every entry in `scratch.fwd.slots` has `level <= max_hops - 1`.
        if !exempt_by_src.is_empty() {
            for slot_idx in 0..scratch.fwd.active_cap {
                let slot = scratch.fwd.slots[slot_idx];
                if slot.node == EMPTY_NODE {
                    continue;
                }
                let Some(targets) = exempt_by_src.get(&slot.node) else {
                    continue;
                };
                for &(t, w_f32) in targets {
                    if t == source {
                        continue;
                    }
                    let nc = slot.dist + f64::from(w_f32);
                    if nc > cap_limit {
                        continue;
                    }
                    let cur_best = best_paths.get(&t).map_or(f64::INFINITY, |p| p.cost);
                    if cur_best.is_finite() && nc >= cur_best {
                        continue;
                    }
                    if scratch.fwd.reconstruct_chain(source, slot.node, slot.level, &mut scratch.cand_fwd) {
                        scratch.cand_nodes.clear();
                        scratch.cand_nodes.extend(scratch.cand_fwd.iter().rev().copied());
                        scratch.cand_nodes.push(t);
                        if scratch.cand_nodes.len() - 1 <= max_hops as usize && is_simple_nodes(&scratch.cand_nodes) {
                            if flipped {
                                scratch.cand_nodes.reverse();
                            }
                            if let Some(p) = self.reconstruct_exact_path(base_graph, filter, &scratch.cand_nodes)
                                && p.cost <= cap_limit
                                && p.cost < cur_best
                            {
                                best_paths.insert(t, p);
                            }
                        }
                    }
                }
            }
        }

        for (v, path) in best_paths {
            if flipped {
                out.push((v, source, path));
            } else {
                out.push((source, v, path));
            }
        }
        false
    }

    /// Reconstruct exact [`Hop`] list and exact `f64` cost for `nodes` against `base_graph`.
    fn reconstruct_exact_path<F: HopFilter>(&self, base_graph: &Graph, filter: F, nodes: &[NodeId]) -> Option<Path> {
        if nodes.len() < 2 || base_graph.node_count() != self.node_count {
            return None;
        }
        let gv = base_graph
            .view(self.allowed_types, self.hub_threshold, self.direction)
            .with_rules(&self.rules)
            .with_filter(filter);
        let last = nodes.len() - 1;
        let mut hops = Vec::with_capacity(last);
        let mut total_cost = 0.0f64;
        let dir_mask = base_graph.directed_mask();
        let (rev_allowed, fwd_allowed) = match self.direction {
            Direction::Undirected => (self.allowed_types, self.allowed_types),
            Direction::Outgoing => (0, self.allowed_types),
            Direction::Incoming => (self.allowed_types, 0),
            Direction::Schema => (self.allowed_types & !dir_mask, self.allowed_types),
            Direction::SchemaReverse => (self.allowed_types, self.allowed_types & !dir_mask),
        };

        for i in 0..last {
            let u = nodes[i];
            let v = nodes[i + 1];
            let u_is_source = i == 0;
            let v_is_terminal = i + 1 == last;
            let mut best: Option<(f64, EdgeTypeId, bool)> = None;

            let row_len = base_graph.row_arc_count(u);
            if base_graph.is_sorted_csr() && row_len >= 64 {
                for (is_fwd, mut mask) in [(false, rev_allowed), (true, fwd_allowed)] {
                    while mask != 0 {
                        let t = EdgeTypeId::try_from(mask.trailing_zeros()).unwrap_or(0);
                        mask &= mask - 1;
                        let code = arc_code(t, is_fwd);
                        base_graph.for_each_arc_matching_target(u, code, v, |arc| {
                            if gv.hop_allowed_decoded(u, v, code, arc, u_is_source, v_is_terminal) {
                                let w = gv.arc_weight_decoded(u, v, code, arc);
                                if best.is_none_or(|(bw, _, _)| w < bw) {
                                    best = Some((w, t, is_fwd));
                                }
                            }
                            true
                        });
                    }
                }
            } else {
                base_graph.for_each_arc(u, |dst, code, arc| {
                    if dst != v {
                        return true;
                    }
                    if !gv.hop_allowed_decoded(u, v, code, arc, u_is_source, v_is_terminal) {
                        return true;
                    }
                    let w = gv.arc_weight_decoded(u, v, code, arc);
                    let t = code & TYPE_MASK;
                    let fwd = (code & FORWARD) != 0;
                    if best.is_none_or(|(bw, _, _)| w < bw) {
                        best = Some((w, t, fwd));
                    }
                    true
                });
            }

            let (w, edge_type, forward) = best?;
            total_cost += w;
            hops.push(Hop { from: u, to: v, edge_type, forward });
        }

        Some(Path { nodes: nodes.to_vec(), hops, cost: total_cost })
    }
}

/// Check that a short candidate path (`<= max_hops + 1` nodes) has no repeated vertices.
#[inline]
fn is_simple_nodes(nodes: &[NodeId]) -> bool {
    for i in 0..nodes.len() {
        let a = nodes[i];
        for &b in &nodes[i + 1..] {
            if a == b {
                return false;
            }
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashSet};
    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::graph::build_csr;
    use crate::query::PairQuery;
    use crate::schema::{EndpointPenalty, Schema};
    use crate::search::{Searcher, Terminals};

    #[test]
    fn send_sync_compile_check() {
        fn assert_send_sync<T: Send + Sync>() {}
        fn assert_send<T: Send>() {}
        assert_send_sync::<ProfileAccelerator>();
        assert_send::<AccelScratch>();
    }

    #[test]
    fn empty_graph_and_bounds_never_panic() {
        let mut s = Schema::new(0.0);
        let _ = s.add_label("N", false).unwrap();
        let _ = s.add_edge_type("E", 1.0, false).unwrap();
        let g = build_csr(&s, 0, Vec::new(), &[], None);
        let p = s.default_profile();
        let acc = ProfileAccelerator::build_parallel(&g, &p);
        let mut scratch = AccelScratch::new();
        assert_eq!(acc.node_count(), 0);
        assert_eq!(acc.arc_count(), 0);
        assert_eq!(acc.profile_name(), "default");
        assert!(acc.pair(&g, &mut scratch, 0, 1, 10.0, 4).0.is_none());
        assert_eq!(acc.cross(&g, &[0], &[1], 10.0, 4, 2), Vec::new());
        scratch.release();
    }

    #[test]
    fn pair_and_cross_parity_undirected_endpoint_penalty_and_hubs() {
        let mut s = Schema::new(0.5);
        let person = s.add_label("Person", false).unwrap();
        let org = s.add_label("Org", true).unwrap();
        let knows = s.add_edge_type("KNOWS", 1.0, false).unwrap();
        let owns = s.add_edge_type("OWNS", 1.2, true).unwrap();
        let pay = s.add_edge_type("PAY", 0.8, true).unwrap();
        s.set_edge_type_endpoint_penalty(owns, EndpointPenalty::Target).unwrap();
        s.set_edge_type_endpoint_penalty(pay, EndpointPenalty::Both).unwrap();

        // Node 3 is a hub (degree 8 > hub_threshold 5).
        let mut edges = vec![
            (0, 1, knows, None),
            (1, 2, owns, None),
            (2, 4, pay, None),
            (0, 3, knows, None),
            (3, 4, knows, None),
            (1, 4, owns, Some(3.5)),
        ];
        for leaf in 5..11u32 {
            edges.push((3, leaf, knows, None));
        }
        let n = 11;
        let labels = vec![person, person, org, person, org, person, person, person, person, person, person];
        let g = build_csr(&s, n, labels, &edges, None);

        let profile = Profile {
            name: "undir_hub".into(),
            allowed_types: s.all_edge_types_mask(),
            direction: Direction::Undirected,
            hub_threshold: 5,
            max_hops: 5,
            default_cost_cap: 18.0,
            exempt_endpoints: true,
            mass_limits: BTreeMap::new(),
        };
        let rules = HopRules::from_profile(&profile);
        let view = g.view_for(&profile).with_rules(&rules);
        let acc = ProfileAccelerator::build_with_threads(&g, &profile, 4);
        assert!(acc.is_bidirectional_eligible());
        assert!(acc.resident_bytes() > 0);

        let mut scratch = AccelScratch::new();
        let mut sc = Searcher::new(n);

        // Hub 3 must NOT relay 0 -> 3 -> 4, but 3 as source (3 -> 4) or target (0 -> 3) IS allowed!
        let n_u32 = u32::try_from(n).unwrap();
        for a in 0..n_u32 {
            for b in 0..n_u32 {
                for max_hops in [1u8, 2, 3, 5] {
                    let (exp, _) = PairQuery::new(a, b).max_hops(max_hops).cost_cap(15.0).run(&mut sc, view);
                    let (got, _) = acc.pair(&g, &mut scratch, a, b, 15.0, max_hops);
                    match (exp, got) {
                        (None, None) => {}
                        (Some(ep), Some(gp)) => {
                            assert!(
                                (ep.cost - gp.cost).abs() < 1e-6,
                                "a={a} b={b} hops={max_hops}: exp={} got={} ({:?} vs {:?})",
                                ep.cost,
                                gp.cost,
                                ep.nodes,
                                gp.nodes
                            );
                            assert!(gp.len() <= max_hops as usize);
                        }
                        (e, g_p) => panic!("a={a} b={b} hops={max_hops}: exp={e:?} got={g_p:?}"),
                    }
                }
            }
        }

        // Cross parity across all left x right pairs (single & multi-threaded).
        let left: Vec<NodeId> = vec![0, 1, 3, 5];
        let right: Vec<NodeId> = vec![2, 3, 4, 6];
        let right_set: HashSet<NodeId> = right.iter().copied().collect();
        let hits_1 = acc.cross(&g, &left, &right, 12.0, 4, 1);
        let hits_4 = acc.cross(&g, &left, &right, 12.0, 4, 4);
        assert_eq!(hits_1, hits_4);

        let mut expected = Vec::new();
        for &u in &left {
            sc.run_towards_with_cancel(view, u, 12.0, 4, Terminals::Set(&right_set), None, CancelToken::none());
            for &v in &right {
                if u != v
                    && let Some(p) = sc.path(view, v)
                {
                    expected.push((u, v, p.cost));
                }
            }
        }
        expected.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        assert_eq!(hits_4.len(), expected.len());
        for ((u, v, p), (eu, ev, ec)) in hits_4.iter().zip(&expected) {
            assert_eq!((*u, *v), (*eu, *ev));
            assert!((p.cost - ec).abs() < 1e-6, "cross {u}->{v}: {} != {ec}", p.cost);
        }
    }

    #[test]
    fn mass_limits_and_exempt_endpoints_exact_parity() {
        let mut s = Schema::new(0.2);
        let person = s.add_label("Person", false).unwrap();
        let phone = s.add_label("Phone", false).unwrap();
        let has_phone = s.add_edge_type("HAS_PHONE", 1.0, true).unwrap();
        let knows = s.add_edge_type("KNOWS", 1.5, false).unwrap();

        // Phone 10 has degree 5 (exceeds mass_limit 2):
        // Persons 0, 1, 2, 3, 4 -> Phone 10 via HAS_PHONE.
        // Plus Person 5 --KNOWS--> Person 0, Person 6 --KNOWS--> Person 1.
        let mut edges = vec![(5, 0, knows, None), (6, 1, knows, None)];
        for p in 0..5u32 {
            edges.push((p, 10, has_phone, None));
        }
        let n = 11;
        let mut labels = vec![person; n];
        labels[10] = phone;
        let g = build_csr(&s, n, labels, &edges, None);

        let mut mass_limits = BTreeMap::new();
        mass_limits.insert(has_phone, 2);

        for dir in [Direction::Undirected, Direction::Outgoing, Direction::Incoming, Direction::Schema] {
            for exempt in [false, true] {
                let profile = Profile {
                    name: format!("mass_{dir:?}_{exempt}"),
                    allowed_types: s.all_edge_types_mask(),
                    direction: dir,
                    hub_threshold: 100,
                    max_hops: 4,
                    default_cost_cap: 15.0,
                    exempt_endpoints: exempt,
                    mass_limits: mass_limits.clone(),
                };
                let rules = HopRules::from_profile(&profile);
                let view = g.view_for(&profile).with_rules(&rules);
                let acc = ProfileAccelerator::build(&g, &profile);
                let mut scratch = AccelScratch::new();
                let mut sc = Searcher::new(n);

                // Specifically test:
                // - 0 -> 10 (1-hop to mass target)
                // - 10 -> 0 (1-hop from mass source)
                // - 5 -> 10 (2-hop to mass target via KNOWS + HAS_PHONE)
                // - 10 -> 5 (2-hop from mass source via HAS_PHONE + KNOWS)
                // - 0 -> 1 (blocked intermediate mass node 10!)
                // - 5 -> 6 (blocked intermediate mass node 10!)
                for &(a, b) in &[(0, 10), (10, 0), (5, 10), (10, 5), (0, 1), (5, 6), (5, 0)] {
                    for max_hops in [1u8, 2, 3, 4] {
                        let (exp, _) = PairQuery::new(a, b).max_hops(max_hops).cost_cap(12.0).run(&mut sc, view);
                        let (got, _) = acc.pair(&g, &mut scratch, a, b, 12.0, max_hops);
                        match (exp, got) {
                            (None, None) => {}
                            (Some(ep), Some(gp)) => {
                                assert!(
                                    (ep.cost - gp.cost).abs() < 1e-6,
                                    "dir={dir:?} exempt={exempt} {a}->{b} hops={max_hops}: exp={} got={}",
                                    ep.cost,
                                    gp.cost
                                );
                            }
                            (e, gp) => {
                                panic!("dir={dir:?} exempt={exempt} {a}->{b} hops={max_hops}: exp={e:?} got={gp:?}");
                            }
                        }
                    }
                }

                // Cross with mass node 10 in BOTH `left` and `right`!
                let left = vec![0, 5, 10];
                let right = vec![1, 6, 10, 0];
                let right_set: HashSet<NodeId> = right.iter().copied().collect();
                let hits = acc.cross(&g, &left, &right, 12.0, 3, 2);
                let mut exp_cross = Vec::new();
                for &u in &left {
                    sc.run_towards_with_cancel(view, u, 12.0, 3, Terminals::Set(&right_set), None, CancelToken::none());
                    for &v in &right {
                        if u != v
                            && let Some(p) = sc.path(view, v)
                        {
                            exp_cross.push((u, v, p.cost));
                        }
                    }
                }
                exp_cross.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
                assert_eq!(
                    hits.len(),
                    exp_cross.len(),
                    "cross dir={dir:?} exempt={exempt}: got {} != exp {}",
                    hits.len(),
                    exp_cross.len()
                );
                for ((u, v, p), (eu, ev, ec)) in hits.iter().zip(&exp_cross) {
                    assert_eq!((*u, *v), (*eu, *ev));
                    assert!((p.cost - ec).abs() < 1e-6, "cross dir={dir:?} exempt={exempt} {u}->{v}");
                }
            }
        }
    }

    #[test]
    #[expect(clippy::many_single_char_names, reason = "concise graph test bindings (s, e, g, p, c)")]
    fn cancellation_stops_pair_and_cross_immediately() {
        let mut s = Schema::new(0.0);
        let n_lbl = s.add_label("N", false).unwrap();
        let e = s.add_edge_type("E", 1.0, false).unwrap();
        let g = build_csr(&s, 4, vec![n_lbl; 4], &[(0, 1, e, None), (1, 2, e, None), (2, 3, e, None)], None);
        let acc = ProfileAccelerator::build(&g, &s.default_profile());
        let mut scratch = AccelScratch::new();
        let cancelled = AtomicBool::new(true);

        let (p, st) = acc.pair_with_cancel(&g, &mut scratch, 0, 3, 10.0, 4, CancelToken::from_flag(&cancelled));
        assert!(p.is_none());
        assert!(st.cancelled);

        let (hits, c) = acc.cross_with_cancel(&g, &[0, 1], &[2, 3], 10.0, 4, 2, CancelToken::from_flag(&cancelled));
        assert_eq!(hits, Vec::new());
        assert!(c);
    }

    #[test]
    fn pair_astar_direct_matches_pair_query_with_exempt_endpoints_and_snapshot_helper() {
        use crate::attrs::{EdgeAttrs, NodeAttrs};
        use crate::snapshot::{Provenance, Snapshot};

        let mut s = Schema::new(0.25);
        let person = s.add_label("Person", false).unwrap();
        let phone = s.add_label("Phone", false).unwrap();
        let knows = s.add_edge_type("KNOWS", 1.0, false).unwrap();
        let has_phone = s.add_edge_type("HAS_PHONE", 0.7, true).unwrap();

        let mut edges = vec![(0, 1, knows, None), (1, 2, knows, None), (2, 3, knows, None), (0, 4, knows, Some(5.0))];
        for p in 2..8u32 {
            edges.push((p, 8, has_phone, None));
        }
        let n = 9;
        let mut labels = vec![person; n];
        labels[8] = phone;
        let g = build_csr(&s, n, labels, &edges, None);

        let mut mass_limits = BTreeMap::new();
        mass_limits.insert(has_phone, 2);
        let profile = Profile {
            name: "fast".into(),
            allowed_types: s.all_edge_types_mask(),
            direction: Direction::Undirected,
            hub_threshold: 50,
            max_hops: 5,
            default_cost_cap: 15.0,
            exempt_endpoints: true,
            mass_limits,
        };
        s.add_profile(profile.clone()).unwrap();
        let keys: Vec<String> = (0..n).map(|i| format!("k{i}")).collect();
        let prov = Provenance {
            node_count: u32::try_from(n).unwrap(),
            edge_count: edges.len() as u64,
            created_at: 0,
            dataset: "t".into(),
        };
        let snap = Snapshot::from_parts(s, prov, g, NodeAttrs::default(), EdgeAttrs::default(), &keys, &[]);

        assert!(snap.build_profile_accelerator("nonexistent").is_none());
        let acc = snap.build_profile_accelerator("fast").expect("registered profile");
        assert_eq!(acc.profile_name(), "fast");

        let rules = HopRules::from_profile(&profile);
        let view = snap.graph.view_for(&profile).with_rules(&rules);
        let mut scratch = AccelScratch::new();
        let mut sc = Searcher::new(n);

        for &(a, b) in &[(0, 8), (8, 0), (1, 8), (8, 1), (2, 3), (3, 4), (0, 3)] {
            for max_hops in [2u8, 3, 4, 5] {
                let (exp, _) = PairQuery::new(a, b).max_hops(max_hops).cost_cap(12.0).run(&mut sc, view);
                let (got, _) = acc.pair_astar(
                    &snap.graph,
                    NoopHopFilter,
                    &mut scratch,
                    a,
                    b,
                    12.0,
                    max_hops,
                    None,
                    12.0 + cost_eps(12.0),
                    SearchStats::default(),
                    CancelToken::none(),
                );
                match (exp, got) {
                    (None, None) => {}
                    (Some(ep), Some(gp)) => {
                        assert!(
                            (ep.cost - gp.cost).abs() < 1e-6,
                            "astar {a}->{b} hops={max_hops}: exp={} got={}",
                            ep.cost,
                            gp.cost
                        );
                    }
                    (e, gp) => panic!("astar {a}->{b} hops={max_hops}: exp={e:?} got={gp:?}"),
                }
            }
        }
    }

    #[test]
    fn superseded_parent_chain_respects_exact_hop_limit() {
        // 0 -> 1 (10.0) -> 2 (1.0) -> 3 (1.0) has 3 hops (cost 12.0).
        // 0 -> 4 (1.0) -> 1 (1.0) improves node 1 in round 2, making 0->4->1->2->3 cost 4.0 (4 hops).
        // 0 -> 5 (0.5) -> 6 (0.5) -> 1 (0.5) improves node 1 again in round 3 (5 hops to 3).
        let mut s = Schema::new(0.0);
        let lbl = s.add_label("N", false).unwrap();
        let e = s.add_edge_type("E", 1.0, true).unwrap();
        let edges = vec![
            (0, 1, e, Some(10.0)),
            (1, 2, e, Some(1.0)),
            (2, 3, e, Some(1.0)),
            (0, 4, e, Some(1.0)),
            (4, 1, e, Some(1.0)),
            (0, 5, e, Some(0.5)),
            (5, 6, e, Some(0.5)),
            (6, 1, e, Some(0.5)),
        ];
        let g = build_csr(&s, 7, vec![lbl; 7], &edges, None);

        for dir in [Direction::Undirected, Direction::Outgoing] {
            let profile = Profile {
                name: format!("sup_{dir:?}"),
                allowed_types: s.all_edge_types_mask(),
                direction: dir,
                hub_threshold: 100,
                max_hops: 5,
                default_cost_cap: 20.0,
                exempt_endpoints: true,
                mass_limits: BTreeMap::new(),
            };
            let view = g.view_for(&profile);
            let acc = ProfileAccelerator::build(&g, &profile);
            assert_eq!(acc.allowed_types(), profile.allowed_types);
            assert_eq!(acc.direction(), dir);
            assert_eq!(acc.hub_threshold(), 100);
            assert!(acc.exempt_endpoints());
            assert!(!acc.has_exempt_arcs());

            let mut scratch = AccelScratch::new();
            let mut sc = Searcher::new(7);
            for max_hops in [2u8, 3, 4, 5] {
                let (exp, _) = PairQuery::new(0, 3).max_hops(max_hops).cost_cap(20.0).run(&mut sc, view);
                let (got, _) = acc.pair(&g, &mut scratch, 0, 3, 20.0, max_hops);
                match (exp, got) {
                    (None, None) => {}
                    (Some(ep), Some(gp)) => {
                        assert!(
                            (ep.cost - gp.cost).abs() < 1e-6,
                            "dir={dir:?} hops={max_hops}: exp={} ({:?}) got={} ({:?})",
                            ep.cost,
                            ep.nodes,
                            gp.cost,
                            gp.nodes
                        );
                        assert!(gp.len() <= max_hops as usize);
                    }
                    (want_path, actual_path) => {
                        panic!("dir={dir:?} hops={max_hops}: exp={want_path:?} got={actual_path:?}")
                    }
                }
            }
        }
    }

    #[derive(Clone, Copy)]
    struct BlockEdgeType(EdgeTypeId);
    impl HopFilter for BlockEdgeType {
        fn allow_hop(&self, _g: &Graph, _u: NodeId, _v: NodeId, _arc: usize, t: EdgeTypeId, _fwd: bool) -> bool {
            t != self.0
        }

        fn is_symmetric(&self) -> bool {
            true
        }
    }

    #[test]
    fn filtered_budget_and_cross_auto_flip_parity() {
        let mut s = Schema::new(0.25);
        let l = s.add_label("Person", false).unwrap();
        let e_cheap_blocked = s.add_edge_type("WEAK", 0.5, false).unwrap();
        let e_ok = s.add_edge_type("STRONG", 2.0, false).unwrap();
        let edges = vec![
            (0, 1, e_cheap_blocked, None),
            (0, 1, e_ok, None),
            (1, 2, e_ok, None),
            (2, 3, e_cheap_blocked, None),
            (2, 4, e_ok, None),
            (4, 3, e_ok, None),
            (5, 1, e_ok, None),
            (6, 2, e_ok, None),
        ];
        let g = build_csr(&s, 7, vec![l; 7], &edges, None);
        let profile = Profile {
            name: "sym".into(),
            allowed_types: s.all_edge_types_mask(),
            direction: Direction::Undirected,
            hub_threshold: 100,
            max_hops: 6,
            default_cost_cap: 20.0,
            exempt_endpoints: true,
            mass_limits: BTreeMap::new(),
        };
        let flt = BlockEdgeType(e_cheap_blocked);

        // Estimate & budget-bounded build
        let est = ProfileAccelerator::estimate_bytes_with_filter(&g, &profile, flt, 2);
        assert!(est > 0);
        assert!(ProfileAccelerator::try_build_with_budget(&g, &profile, flt, est.saturating_sub(1), 2).is_none());
        let acc =
            ProfileAccelerator::try_build_with_budget(&g, &profile, flt, est, 2).expect("exact budget should succeed");
        assert!(acc.is_bidirectional_eligible());
        assert_eq!(acc.resident_bytes(), est);

        // Pair parity: must NOT reconstruct the cheaper blocked WEAK parallel arc (0-1) or (2-3).
        let view = g.view_for(&profile).with_filter(flt);
        let mut sc = Searcher::new(7);
        let mut scratch = AccelScratch::new();
        for src in 0..7u32 {
            for dst in 0..7u32 {
                let (exp, _) = PairQuery::new(src, dst).max_hops(6).cost_cap(20.0).run(&mut sc, view);
                let (got, _) =
                    acc.pair_with_filter_and_cancel(&g, flt, &mut scratch, src, dst, 20.0, 6, CancelToken::none());
                match (exp, got) {
                    (None, None) => {}
                    (Some(ep), Some(gp)) => {
                        assert!((ep.cost - gp.cost).abs() < 1e-6, "{src}->{dst}: exp={} got={}", ep.cost, gp.cost);
                        assert!(gp.hops.iter().all(|h| h.edge_type != e_cheap_blocked));
                    }
                    (e, g) => panic!("{src}->{dst}: exp={e:?} got={g:?}"),
                }
            }
        }

        // Cross parity when |right| < |left| (exercises auto-flip!).
        let left = vec![0, 1, 4, 5, 6];
        let right = vec![3];
        let (hits, cancelled) =
            acc.cross_with_filter_and_cancel(&g, flt, &left, &right, 20.0, 6, 2, CancelToken::none());
        assert!(!cancelled);
        assert_eq!(hits.len(), left.len());
        for (u, v, p) in &hits {
            assert_eq!(*v, 3);
            assert_eq!(p.nodes.first().copied(), Some(*u));
            assert_eq!(p.nodes.last().copied(), Some(*v));
            assert!(p.hops.iter().all(|h| h.edge_type != e_cheap_blocked));
            let (exp, _) = PairQuery::new(*u, *v).max_hops(6).cost_cap(20.0).run(&mut sc, view);
            let ep = exp.expect("tier 0 must match");
            assert!((ep.cost - p.cost).abs() < 1e-6);
        }

        // Directed/asymmetric profile with mass_limits + exempt_endpoints exercises `exempt_in` sizing.
        let mut s_dir = Schema::new(0.0);
        let lp = s_dir.add_label("Person", false).unwrap();
        let lc = s_dir.add_label("Company", false).unwrap();
        let e_emp = s_dir.add_edge_type("EMP", 1.0, true).unwrap();
        let mut dir_edges = Vec::new();
        for p in 0..5u32 {
            dir_edges.push((p, 5, e_emp, None));
        }
        let g_dir = build_csr(&s_dir, 6, vec![lp, lp, lp, lp, lp, lc], &dir_edges, None);
        let mut mass_limits = BTreeMap::new();
        mass_limits.insert(e_emp, 2);
        let dir_profile = Profile {
            name: "dir_exempt".into(),
            allowed_types: s_dir.all_edge_types_mask(),
            direction: Direction::Outgoing,
            hub_threshold: 100,
            max_hops: 3,
            default_cost_cap: 10.0,
            exempt_endpoints: true,
            mass_limits,
        };
        let dir_est = ProfileAccelerator::estimate_bytes(&g_dir, &dir_profile);
        assert!(
            ProfileAccelerator::try_build_with_budget(&g_dir, &dir_profile, NoopHopFilter, dir_est - 1, 2).is_none()
        );
        let dir_acc = ProfileAccelerator::try_build_with_budget(&g_dir, &dir_profile, NoopHopFilter, dir_est, 2)
            .expect("exact budget should build directed exempt_in accelerator");
        assert!(!dir_acc.is_bidirectional_eligible());
        assert_eq!(dir_acc.resident_bytes(), dir_est);
    }

    #[test]
    fn accel_scratch_default_does_not_allocate() {
        let scratch = AccelScratch::default();
        assert_eq!(scratch.cand_fwd.capacity(), 0);
        assert_eq!(scratch.cand_rev.capacity(), 0);
        assert_eq!(scratch.cand_nodes.capacity(), 0);
        assert_eq!(scratch.heap.capacity(), 0);
    }
}
