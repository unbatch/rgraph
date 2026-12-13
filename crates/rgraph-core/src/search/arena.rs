use super::{DEFAULT_RETAINED_CAP, DEFAULT_SUPERSEDED_CAP, EMPTY_SLOT, SPARSE_MAX_CAP, shrink_retained, sparse_hash};
use crate::graph::NodeId;
use crate::hash::FastMap;

#[derive(Clone, Copy)]
pub(super) struct SparseSlot {
    pub(super) node: NodeId,
    pub(super) level: u8,
    pub(super) dist: f64,
}

impl SparseSlot {
    pub(super) const EMPTY: Self = Self { node: EMPTY_SLOT, level: 0, dist: f64::INFINITY };
}

pub(super) const PAGE_SHIFT: u32 = 8;
pub(super) const PAGE_SIZE: usize = 1 << PAGE_SHIFT;
pub(super) const PAGE_MASK: usize = PAGE_SIZE - 1;
pub(super) const UNALLOC_PAGE: u32 = u32::MAX;

/// One 256-node page (`2,304 B = 2.25 KiB`) in the 2-level paged dense arena.
pub(super) struct DensePage {
    pub(super) dist: [f64; PAGE_SIZE],
    pub(super) level: [u8; PAGE_SIZE],
}

impl DensePage {
    #[inline]
    fn new_boxed() -> Box<Self> {
        Box::new(Self { dist: [f64::INFINITY; PAGE_SIZE], level: [0; PAGE_SIZE] })
    }
}

/// Reusable search arena with a 2-level paged dense layout (`256` nodes / `2.25 KiB` per page,
/// lazily allocated only when a query spills past sparse mode).
///
/// Allocate one per worker thread / pool slot and reuse across queries.
#[expect(clippy::struct_excessive_bools, reason = "arena tracks independent mode, spill, and history state flags")]
pub struct Searcher {
    pub(super) n: usize,
    /// Directory mapping `page_idx = node >> 8` to an index in `page_pool` (`UNALLOC_PAGE` = absent).
    pub(super) page_dir: Vec<u32>,
    /// Allocated 256-node dense pages (`page_pool[0..dirty_pages.len()]` are active in the current search).
    #[expect(
        clippy::vec_box,
        reason = "each DensePage is a large fixed-size array whose stable heap address avoids copies on Vec growth"
    )]
    pub(super) page_pool: Vec<Box<DensePage>>,
    /// `page_idx` values dirtied in the current search (`dirty_pages[pool_idx] == page_idx`).
    pub(super) dirty_pages: Vec<u32>,
    /// Upper bound on total dense memory (`page_dir + page_pool`), defaulting to `usize::MAX`.
    pub(super) max_dense_bytes: usize,
    pub(super) sparse: Vec<SparseSlot>,
    pub(super) rehash_buf: Vec<SparseSlot>,
    pub(super) sparse_active_cap: usize,
    pub(super) sparse_len: usize,
    pub(super) sparse_max_cap: usize,
    pub(super) allow_dense_spill: bool,
    pub(super) spill_blocked: bool,
    pub(super) frontier: Vec<(NodeId, f64)>,
    pub(super) next: Vec<NodeId>,
    pub(super) retained_cap: usize,
    pub(super) superseded: Vec<(NodeId, u8, f64)>,
    pub(super) superseded_cap: usize,
    pub(super) history_complete: bool,
    pub(super) superseded_sorted: bool,
    /// Best cost/round reached exclusively via endpoint-exempt terminal hops (not relayable).
    pub(super) terminal_best: FastMap<NodeId, (f64, u8)>,
    pub(super) fallbacks: u64,
    pub(super) source: NodeId,
}

impl std::fmt::Debug for Searcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Searcher")
            .field("capacity", &self.n)
            .field("dense_allocated", &self.dense_allocated())
            .field("dense_pages", &self.page_pool.len())
            .field("frontier", &self.frontier.len())
            .field("sparse_mode", &(self.sparse_active_cap > 0))
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

impl Searcher {
    /// Allocate a search arena sized for a graph with `node_count` nodes.
    ///
    /// Dense page directory and `2.25 KiB` pages are allocated lazily on first dense spill so
    /// sparse local queries stay in O(settled) memory.
    #[must_use]
    pub fn new(node_count: usize) -> Self {
        Self {
            n: node_count,
            page_dir: Vec::new(),
            page_pool: Vec::new(),
            dirty_pages: Vec::new(),
            max_dense_bytes: usize::MAX,
            sparse: Vec::new(),
            rehash_buf: Vec::new(),
            sparse_active_cap: 0,
            sparse_len: 0,
            sparse_max_cap: SPARSE_MAX_CAP,
            allow_dense_spill: true,
            spill_blocked: false,
            frontier: Vec::new(),
            next: Vec::new(),
            retained_cap: DEFAULT_RETAINED_CAP,
            superseded: Vec::new(),
            superseded_cap: DEFAULT_SUPERSEDED_CAP,
            history_complete: true,
            superseded_sorted: false,
            terminal_best: FastMap::default(),
            fallbacks: 0,
            source: NodeId::MAX,
        }
    }

    /// Worst-case fixed dense bytes per arena (`9 * node_count`) used for capacity planning.
    #[must_use]
    pub const fn fixed_bytes(node_count: usize) -> usize {
        node_count.saturating_mul(std::mem::size_of::<f64>() + std::mem::size_of::<u8>())
    }

    /// Conservative worst-case bytes for a sparse-only arena serving a graph of `node_count` nodes.
    #[must_use]
    pub const fn sparse_bytes_for(node_count: usize) -> usize {
        let cap = if node_count == 0 {
            16
        } else {
            let doubled = match node_count.checked_next_power_of_two() {
                Some(p) => p.saturating_mul(2),
                None => SPARSE_MAX_CAP,
            };
            if doubled < 16 {
                16
            } else if doubled > SPARSE_MAX_CAP {
                SPARSE_MAX_CAP
            } else {
                doubled
            }
        };
        cap * std::mem::size_of::<SparseSlot>() * 2
    }

    /// Control whether this arena may spill from its L2-resident sparse table into paged dense
    /// storage. When `false`, any search that would exceed `sparse_max_cap` aborts immediately with
    /// [`SearchStats::spilled_blocked`](super::SearchStats::spilled_blocked) set to `true` and allocates zero dense memory.
    pub fn set_allow_dense_spill(&mut self, allow: bool) {
        self.allow_dense_spill = allow;
    }

    /// Returns `true` if this arena is permitted to spill into paged dense storage.
    #[must_use]
    pub const fn allow_dense_spill(&self) -> bool {
        self.allow_dense_spill
    }

    /// Bound total dense arena memory (`page_dir + page_pool`) in bytes.
    ///
    /// When a spill or dense relaxation would exceed `max_bytes`, the search aborts cleanly with
    /// [`SearchStats::spilled_blocked`](super::SearchStats::spilled_blocked) set to `true`. Defaults to `usize::MAX`.
    /// Any idle dense pages exceeding the new budget are released immediately (active search
    /// pages are retained until the next `reset()` / `release()`).
    pub fn set_max_dense_bytes(&mut self, max_bytes: usize) {
        self.max_dense_bytes = max_bytes;
        self.trim_dense_to_budget();
    }

    pub(super) fn trim_dense_to_budget(&mut self) {
        if self.max_dense_bytes == usize::MAX {
            return;
        }
        let dir_bytes = self.page_dir.len().saturating_mul(std::mem::size_of::<u32>());
        if self.dirty_pages.is_empty() && dir_bytes > self.max_dense_bytes {
            self.page_pool = Vec::new();
            self.page_dir = Vec::new();
            self.dirty_pages = Vec::new();
            return;
        }
        let page_bytes = std::mem::size_of::<DensePage>();
        let allowed_pages = self.max_dense_bytes.saturating_sub(dir_bytes) / page_bytes;
        let keep = allowed_pages.max(self.dirty_pages.len());
        if self.page_pool.len() > keep {
            self.page_pool.truncate(keep);
            self.page_pool.shrink_to_fit();
        }
    }

    /// Current dense arena byte ceiling (`usize::MAX` when unbounded).
    #[must_use]
    pub const fn max_dense_bytes(&self) -> usize {
        self.max_dense_bytes
    }

    /// Returns `true` if any paged dense directory or pages are currently allocated in this arena.
    #[must_use]
    pub fn dense_allocated(&self) -> bool {
        !self.page_dir.is_empty() || !self.page_pool.is_empty()
    }

    /// Number of `256`-node dense pages currently allocated in this arena's pool.
    #[must_use]
    pub fn dense_pages_allocated(&self) -> usize {
        self.page_pool.len()
    }

    /// Retained for backwards compatibility (paged dense mode resets in `O(dirty_pages)` directly).
    pub fn set_evicted_cap(&mut self, _entries: usize) {}

    pub fn set_retained_cap(&mut self, entries: usize) {
        self.retained_cap = entries;
    }

    pub fn set_superseded_cap(&mut self, entries: usize) {
        self.superseded_cap = entries;
    }

    /// Override sparse table ceiling (set to `0` to force dense mode in tests/benchmarks).
    ///
    /// Values `< 16` disable sparse mode (`0`); values `>= 16` are rounded down to the nearest
    /// power of two so open-addressing bitmask probing remains valid.
    pub fn set_sparse_max_cap(&mut self, cap: usize) {
        self.sparse_max_cap = if cap < 16 { 0 } else { 1usize << cap.ilog2() };
    }

    #[must_use]
    pub fn capacity(&self) -> usize {
        self.n
    }

    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        self.page_dir.capacity() * std::mem::size_of::<u32>()
            + self.page_pool.capacity() * std::mem::size_of::<Box<DensePage>>()
            + self.page_pool.len() * std::mem::size_of::<DensePage>()
            + self.dirty_pages.capacity() * std::mem::size_of::<u32>()
            + self.frontier.capacity() * std::mem::size_of::<(NodeId, f64)>()
            + self.superseded.capacity() * std::mem::size_of::<(NodeId, u8, f64)>()
            + self.next.capacity() * std::mem::size_of::<NodeId>()
            + self.sparse.capacity() * std::mem::size_of::<SparseSlot>()
            + self.rehash_buf.capacity() * std::mem::size_of::<SparseSlot>()
    }

    #[must_use]
    pub fn fallbacks(&self) -> u64 {
        self.fallbacks
    }

    /// Clear transient state, free dense pages/directory, drop `rehash_buf`, and trim overgrown
    /// scratch buffers when returning this arena to a pool.
    pub fn release(&mut self) {
        self.reset();
        self.page_pool = Vec::new();
        self.page_dir = Vec::new();
        self.dirty_pages = Vec::new();
        self.rehash_buf = Vec::new();
        let cap = self.retained_cap;
        shrink_retained(&mut self.frontier, cap);
        shrink_retained(&mut self.superseded, cap);
        shrink_retained(&mut self.next, cap);
        if self.sparse.capacity() > cap {
            self.sparse.clear();
            self.sparse.shrink_to(cap);
        }
        if self.terminal_best.capacity() > cap {
            self.terminal_best = FastMap::default();
        }
    }

    pub(super) fn reset(&mut self) {
        if self.sparse_active_cap > 0 {
            self.sparse[..self.sparse_active_cap].fill(SparseSlot::EMPTY);
            self.sparse_active_cap = 0;
            self.sparse_len = 0;
        }
        if !self.dirty_pages.is_empty() {
            for (pool_idx, &page_idx) in self.dirty_pages.iter().enumerate() {
                self.page_pool[pool_idx].dist.fill(f64::INFINITY);
                self.page_dir[page_idx as usize] = UNALLOC_PAGE;
            }
            self.dirty_pages.clear();
        }
        self.trim_dense_to_budget();
        self.frontier.clear();
        self.next.clear();
        self.superseded.clear();
        self.rehash_buf.clear();
        self.terminal_best.clear();
        self.history_complete = true;
        self.superseded_sorted = false;
        self.spill_blocked = false;
    }

    /// Returns `true` if every overwritten label in the last search was retained.
    #[must_use]
    pub fn history_complete(&self) -> bool {
        self.history_complete
    }

    #[inline]
    pub(super) fn supersede(&mut self, v: NodeId, round: u8, old: f64) {
        if self.superseded.len() < self.superseded_cap {
            self.superseded.push((v, round, old));
        } else {
            self.history_complete = false;
        }
    }

    #[inline]
    pub(super) fn dense_dist(&self, v: NodeId) -> f64 {
        let page_idx = (v as usize) >> PAGE_SHIFT;
        if page_idx >= self.page_dir.len() {
            return f64::INFINITY;
        }
        let pool_idx = self.page_dir[page_idx];
        if pool_idx == UNALLOC_PAGE {
            f64::INFINITY
        } else {
            self.page_pool[pool_idx as usize].dist[(v as usize) & PAGE_MASK]
        }
    }

    #[inline]
    pub(super) fn get_label(&self, v: NodeId) -> (f64, u8) {
        if self.sparse_active_cap > 0 {
            let mask = self.sparse_active_cap - 1;
            let mut idx = sparse_hash(v) & mask;
            loop {
                let slot = self.sparse[idx];
                if slot.node == v {
                    return (slot.dist, slot.level);
                }
                if slot.node == EMPTY_SLOT {
                    return (f64::INFINITY, 0);
                }
                idx = (idx + 1) & mask;
            }
        }
        let page_idx = (v as usize) >> PAGE_SHIFT;
        if page_idx >= self.page_dir.len() {
            return (f64::INFINITY, 0);
        }
        let pool_idx = self.page_dir[page_idx];
        if pool_idx == UNALLOC_PAGE {
            return (f64::INFINITY, 0);
        }
        let page = &self.page_pool[pool_idx as usize];
        let off = (v as usize) & PAGE_MASK;
        let d = page.dist[off];
        if d.is_infinite() { (f64::INFINITY, 0) } else { (d, page.level[off]) }
    }

    #[inline]
    pub(super) fn best_terminal_label(&self, v: NodeId) -> (f64, u8) {
        let base = self.get_label(v);
        if !self.terminal_best.is_empty()
            && let Some(&term) = self.terminal_best.get(&v)
            && (term.0 < base.0 || (term.0.to_bits() == base.0.to_bits() && term.1 < base.1))
        {
            return term;
        }
        base
    }

    #[inline]
    pub(super) fn record_terminal_only(&mut self, v: NodeId, nc: f64, round: u8) {
        match self.terminal_best.entry(v) {
            std::collections::hash_map::Entry::Occupied(mut e) => {
                let (cur_d, cur_r) = *e.get();
                if nc < cur_d || (nc.to_bits() == cur_d.to_bits() && round < cur_r) {
                    *e.get_mut() = (nc, round);
                }
            }
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert((nc, round));
            }
        }
    }

    #[inline]
    pub(super) fn sparse_dist(&self, v: NodeId, mask: usize) -> f64 {
        let mut idx = sparse_hash(v) & mask;
        loop {
            let slot = self.sparse[idx];
            if slot.node == v {
                return slot.dist;
            }
            debug_assert!(slot.node != EMPTY_SLOT, "enqueued node missing from sparse table");
            idx = (idx + 1) & mask;
        }
    }

    #[cold]
    pub(super) fn grow_or_spill(&mut self) {
        let new_cap = self.sparse_active_cap * 2;
        if new_cap > self.sparse_max_cap {
            if self.allow_dense_spill {
                self.spill_to_dense();
            } else {
                self.spill_blocked = true;
            }
            return;
        }
        let old_cap = self.sparse_active_cap;
        self.rehash_buf = vec![SparseSlot::EMPTY; new_cap];
        let mask = new_cap - 1;
        for slot in &mut self.sparse[..old_cap] {
            if slot.node != EMPTY_SLOT {
                let s = *slot;
                *slot = SparseSlot::EMPTY;
                let mut idx = sparse_hash(s.node) & mask;
                while self.rehash_buf[idx].node != EMPTY_SLOT {
                    idx = (idx + 1) & mask;
                }
                self.rehash_buf[idx] = s;
            }
        }
        std::mem::swap(&mut self.sparse, &mut self.rehash_buf);
        // Drop old table capacity immediately so sparse mode never retains a 2x mirror buffer.
        self.rehash_buf = Vec::new();
        self.sparse_active_cap = new_cap;
    }

    #[cold]
    pub(super) fn ensure_dense_dir(&mut self) -> bool {
        let num_pages = self.n.div_ceil(PAGE_SIZE);
        let dir_bytes = num_pages.saturating_mul(std::mem::size_of::<u32>());
        if dir_bytes > self.max_dense_bytes {
            self.spill_blocked = true;
            return false;
        }
        if self.page_dir.len() < num_pages {
            self.page_dir.resize(num_pages, UNALLOC_PAGE);
        }
        true
    }

    #[cold]
    pub(super) fn alloc_page(&mut self, page_idx: usize) -> Option<usize> {
        let existing = self.page_dir[page_idx];
        if existing != UNALLOC_PAGE {
            return Some(existing as usize);
        }
        let pool_idx = self.dirty_pages.len();
        let dir_bytes = self.page_dir.len().saturating_mul(std::mem::size_of::<u32>());
        let needed = dir_bytes.saturating_add((pool_idx + 1).saturating_mul(std::mem::size_of::<DensePage>()));
        if needed > self.max_dense_bytes {
            self.spill_blocked = true;
            return None;
        }
        if pool_idx == self.page_pool.len() {
            self.page_pool.push(DensePage::new_boxed());
        }
        #[expect(
            clippy::cast_possible_truncation,
            reason = "node count <= u32::MAX so dense page_idx and pool_idx fit in u32"
        )]
        {
            self.page_dir[page_idx] = pool_idx as u32;
            self.dirty_pages.push(page_idx as u32);
        }
        Some(pool_idx)
    }

    #[cold]
    pub(super) fn spill_to_dense(&mut self) {
        if !self.ensure_dense_dir() {
            return;
        }
        let active = self.sparse_active_cap;
        for i in 0..active {
            let slot = self.sparse[i];
            if slot.node != EMPTY_SLOT {
                let u = slot.node;
                let page_idx = (u as usize) >> PAGE_SHIFT;
                let off = (u as usize) & PAGE_MASK;
                let pool_idx = match self.page_dir[page_idx] {
                    UNALLOC_PAGE => {
                        let Some(p) = self.alloc_page(page_idx) else {
                            // Clean remaining sparse entries so the next `reset()` starts fresh.
                            self.sparse[i..active].fill(SparseSlot::EMPTY);
                            self.sparse_active_cap = 0;
                            self.sparse_len = 0;
                            return;
                        };
                        p
                    }
                    existing => existing as usize,
                };
                let page = &mut self.page_pool[pool_idx];
                page.dist[off] = slot.dist;
                page.level[off] = slot.level;
                self.sparse[i] = SparseSlot::EMPTY;
            }
        }
        self.sparse_active_cap = 0;
        self.sparse_len = 0;
    }

    #[inline]
    pub(super) fn relax_label_dense<const PUSH_NEXT: bool>(
        &mut self,
        v: NodeId,
        nc: f64,
        round: u8,
        settled: &mut u64,
    ) -> bool {
        let page_idx = (v as usize) >> PAGE_SHIFT;
        let off = (v as usize) & PAGE_MASK;
        let pool_idx = match self.page_dir[page_idx] {
            UNALLOC_PAGE => {
                let Some(p) = self.alloc_page(page_idx) else {
                    return false;
                };
                p
            }
            existing => existing as usize,
        };
        let page = &mut self.page_pool[pool_idx];
        let dv = page.dist[off];
        if nc < dv {
            page.dist[off] = nc;
            if dv.is_infinite() {
                *settled += 1;
                page.level[off] = round;
                if PUSH_NEXT {
                    self.next.push(v);
                }
            } else {
                let lv = page.level[off];
                if lv != round {
                    page.level[off] = round;
                    self.supersede(v, lv, dv);
                    if PUSH_NEXT {
                        self.next.push(v);
                    }
                }
            }
            return true;
        }
        false
    }

    #[inline]
    pub(super) fn relax_label_sparse<const PUSH_NEXT: bool>(
        &mut self,
        v: NodeId,
        nc: f64,
        round: u8,
        settled: &mut u64,
    ) -> bool {
        let mask = self.sparse_active_cap - 1;
        let mut idx = sparse_hash(v) & mask;
        loop {
            let slot = self.sparse[idx];
            if slot.node == v {
                if nc < slot.dist {
                    let lv = slot.level;
                    if lv != round {
                        self.supersede(v, lv, slot.dist);
                        if PUSH_NEXT {
                            self.next.push(v);
                        }
                    }
                    self.sparse[idx].dist = nc;
                    self.sparse[idx].level = round;
                    return true;
                }
                return false;
            }
            if slot.node == EMPTY_SLOT {
                self.sparse[idx] = SparseSlot { node: v, level: round, dist: nc };
                self.sparse_len += 1;
                *settled += 1;
                if PUSH_NEXT {
                    self.next.push(v);
                }
                if self.sparse_len * 2 >= self.sparse_active_cap {
                    self.grow_or_spill();
                }
                return true;
            }
            idx = (idx + 1) & mask;
        }
    }

    #[inline]
    pub(super) fn relax_label<const PUSH_NEXT: bool>(
        &mut self,
        v: NodeId,
        nc: f64,
        round: u8,
        settled: &mut u64,
    ) -> bool {
        if self.sparse_active_cap > 0 {
            self.relax_label_sparse::<PUSH_NEXT>(v, nc, round, settled)
        } else {
            self.relax_label_dense::<PUSH_NEXT>(v, nc, round, settled)
        }
    }
}
