//! Split sparse/dense search arena pools with interactive vs. batch `QoS` and per-client
//! concurrency caps.
//!
//! - **Sparse pool** (`sparse_permits`, default `max(dense_permits * 4, 16)`): tiny L2-resident
//!   arenas with `allow_dense_spill = false`. Handles 95%+ of interactive queries at high
//!   concurrency without allocating `9 * N` dense arrays.
//! - **Dense spill pool** (`dense_permits`, default `search_permits`): bounded full `9 * N`-byte
//!   arenas acquired *only* after releasing the sparse lease when a search hits the sparse spill
//!   threshold (zero deadlock).

use std::collections::HashMap;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use rgraph_core::search::Searcher;

/// Failure to acquire an arena from [`Arenas`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcquireError {
    Timeout,
    Closed,
    DenseDisabled,
}

/// Failure to acquire a per-client or global batch concurrency slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotRefusal {
    ClientLimit,
    BatchLimit,
}

/// Sentinel stored in `SinglePool::sparse_max_cap_override` when no override has been configured.
const NO_SPARSE_CAP_OVERRIDE: usize = usize::MAX;

#[derive(Debug)]
struct SinglePool {
    sem: Arc<Semaphore>,
    pool: Arc<Mutex<Vec<Searcher>>>,
    total: usize,
    allow_dense_spill: bool,
    /// Optional override for `Searcher::set_sparse_max_cap` (`NO_SPARSE_CAP_OVERRIDE` = default).
    sparse_max_cap_override: Arc<AtomicUsize>,
    /// Optional byte ceiling for `Searcher::set_max_dense_bytes` (`usize::MAX` = unbounded).
    max_dense_bytes: Arc<AtomicUsize>,
}

impl SinglePool {
    fn new(permits: usize, node_count: usize, allow_dense_spill: bool) -> Self {
        let permits = permits.max(1);
        let mut arenas = Vec::with_capacity(permits);
        for _ in 0..permits {
            let mut s = Searcher::new(node_count);
            s.set_allow_dense_spill(allow_dense_spill);
            arenas.push(s);
        }
        Self {
            sem: Arc::new(Semaphore::new(permits)),
            pool: Arc::new(Mutex::new(arenas)),
            total: permits,
            allow_dense_spill,
            sparse_max_cap_override: Arc::new(AtomicUsize::new(NO_SPARSE_CAP_OVERRIDE)),
            max_dense_bytes: Arc::new(AtomicUsize::new(usize::MAX)),
        }
    }

    async fn acquire(&self, timeout: Duration, min_nodes: usize) -> Result<Lease, AcquireError> {
        let permit = match tokio::time::timeout(timeout, Arc::clone(&self.sem).acquire_owned()).await {
            Ok(Ok(p)) => p,
            Ok(Err(_)) => return Err(AcquireError::Closed),
            Err(_) => return Err(AcquireError::Timeout),
        };
        let maybe_searcher = {
            let mut guard = self.pool.lock().unwrap_or_else(PoisonError::into_inner);
            guard.pop()
        };
        let allow_spill = self.allow_dense_spill;
        let cap_override = self.sparse_max_cap_override.load(Ordering::Relaxed);
        let max_dense = self.max_dense_bytes.load(Ordering::Relaxed);
        let mut searcher = match maybe_searcher {
            Some(s) if s.capacity() >= min_nodes => s,
            other => {
                // Drop the old arena before allocating the larger one, on a blocking thread.
                tokio::task::spawn_blocking(move || {
                    drop(other);
                    let mut s = Searcher::new(min_nodes);
                    s.set_allow_dense_spill(allow_spill);
                    s
                })
                .await
                .map_err(|_| AcquireError::Closed)?
            }
        };
        searcher.set_allow_dense_spill(allow_spill);
        if cap_override != NO_SPARSE_CAP_OVERRIDE {
            searcher.set_sparse_max_cap(cap_override);
        }
        if allow_spill {
            searcher.set_max_dense_bytes(max_dense);
        }
        Ok(Lease { searcher, pool: Arc::clone(&self.pool), _permit: permit })
    }

    fn resize_to(&self, node_count: usize) {
        let mut guard = self.pool.lock().unwrap_or_else(PoisonError::into_inner);
        let idle = guard.len();
        if idle == 0 {
            return;
        }
        let needs_resize = guard.iter().any(|s| s.capacity() != node_count);
        if !needs_resize {
            return;
        }
        let cap_override = self.sparse_max_cap_override.load(Ordering::Relaxed);
        let max_dense = self.max_dense_bytes.load(Ordering::Relaxed);
        guard.clear();
        for _ in 0..idle {
            let mut s = Searcher::new(node_count);
            s.set_allow_dense_spill(self.allow_dense_spill);
            if cap_override != NO_SPARSE_CAP_OVERRIDE {
                s.set_sparse_max_cap(cap_override);
            }
            if self.allow_dense_spill {
                s.set_max_dense_bytes(max_dense);
            }
            guard.push(s);
        }
    }

    fn set_sparse_max_cap(&self, cap: usize) {
        self.sparse_max_cap_override.store(cap, Ordering::Relaxed);
        let mut guard = self.pool.lock().unwrap_or_else(PoisonError::into_inner);
        for s in guard.iter_mut() {
            s.set_sparse_max_cap(cap);
        }
    }

    fn set_max_dense_bytes(&self, max_bytes: usize) {
        self.max_dense_bytes.store(max_bytes, Ordering::Relaxed);
        let mut guard = self.pool.lock().unwrap_or_else(PoisonError::into_inner);
        for s in guard.iter_mut() {
            s.set_max_dense_bytes(max_bytes);
        }
    }

    fn total(&self) -> usize {
        self.total
    }

    fn in_use(&self) -> usize {
        self.total.saturating_sub(self.sem.available_permits())
    }
}

/// Split pool of reusable sparse-only and optional dense-capable [`Searcher`] arenas.
#[derive(Debug)]
pub struct Arenas {
    sparse: SinglePool,
    dense: Option<SinglePool>,
}

impl Arenas {
    /// Allocate a split arena pool with `dense_permits = permits.max(1)` and
    /// `sparse_permits = max(dense_permits * 4, 16)` sized for `node_count` nodes.
    #[must_use]
    pub fn new(permits: usize, node_count: usize) -> Self {
        let dense_permits = permits.max(1);
        let sparse_permits = dense_permits.saturating_mul(4).max(16);
        Self::new_split(sparse_permits, dense_permits, node_count)
    }

    /// Allocate a split arena pool with explicit `sparse_permits` and `dense_permits`.
    /// Passing `dense_permits = 0` disables the dense spill pool (for memory-constrained hosts).
    #[must_use]
    pub fn new_split(sparse_permits: usize, dense_permits: usize, node_count: usize) -> Self {
        let dense = (dense_permits > 0).then(|| SinglePool::new(dense_permits, node_count, true));
        Self { sparse: SinglePool::new(sparse_permits.max(1), node_count, false), dense }
    }

    /// Borrow a sparse-only L2-resident arena (`allow_dense_spill = false`), waiting up to
    /// `timeout` and ensuring capacity `>= min_nodes`.
    ///
    /// # Errors
    ///
    /// Returns [`AcquireError::Timeout`] if no permit becomes available within `timeout` or
    /// [`AcquireError::Closed`] if the pool semaphore is closed.
    pub async fn acquire_sparse(&self, timeout: Duration, min_nodes: usize) -> Result<Lease, AcquireError> {
        self.sparse.acquire(timeout, min_nodes).await
    }

    /// Borrow a full dense-capable arena (`allow_dense_spill = true`), waiting up to `timeout`
    /// and ensuring capacity `>= min_nodes`. Returns [`AcquireError::DenseDisabled`] when
    /// `dense_permits = 0`.
    ///
    /// # Errors
    ///
    /// Returns [`AcquireError::DenseDisabled`], [`AcquireError::Timeout`], or [`AcquireError::Closed`].
    pub async fn acquire_dense(&self, timeout: Duration, min_nodes: usize) -> Result<Lease, AcquireError> {
        match &self.dense {
            Some(pool) => pool.acquire(timeout, min_nodes).await,
            None => Err(AcquireError::DenseDisabled),
        }
    }

    /// Borrow a dense-capable arena (alias for [`Self::acquire_dense`]).
    ///
    /// # Errors
    ///
    /// Returns [`AcquireError::DenseDisabled`], [`AcquireError::Timeout`], or [`AcquireError::Closed`].
    pub async fn acquire(&self, timeout: Duration, min_nodes: usize) -> Result<Lease, AcquireError> {
        self.acquire_dense(timeout, min_nodes).await
    }

    /// Resize all currently idle sparse and dense arenas in the pool to `node_count` (called
    /// inside `spawn_blocking` during snapshot reload so future queries do not pay resize latency).
    pub fn resize_to(&self, node_count: usize) {
        self.sparse.resize_to(node_count);
        if let Some(ref dense) = self.dense {
            dense.resize_to(node_count);
        }
    }

    /// Override the sparse table spill threshold on sparse and dense arenas (useful for tuning
    /// sparse-only hosts or exercising paged dense spill promotion on smaller graphs).
    pub fn set_sparse_max_cap(&self, cap: usize) {
        self.sparse.set_sparse_max_cap(cap);
        if let Some(ref dense) = self.dense {
            dense.set_sparse_max_cap(cap);
        }
    }

    /// Bound per-arena paged dense memory (`Searcher::set_max_dense_bytes`) across all dense arenas.
    pub fn set_max_dense_bytes(&self, max_bytes: usize) {
        if let Some(ref dense) = self.dense {
            dense.set_max_dense_bytes(max_bytes);
        }
    }

    /// Total capacity across both sparse and dense pools (matches `in_use()`).
    #[must_use]
    pub fn total(&self) -> usize {
        self.sparse.total() + self.dense.as_ref().map_or(0, SinglePool::total)
    }

    /// Total arenas currently leased across both sparse and dense pools.
    #[must_use]
    pub fn in_use(&self) -> usize {
        self.sparse.in_use() + self.dense.as_ref().map_or(0, SinglePool::in_use)
    }

    #[must_use]
    pub fn sparse_total(&self) -> usize {
        self.sparse.total()
    }

    #[must_use]
    pub fn sparse_in_use(&self) -> usize {
        self.sparse.in_use()
    }

    #[must_use]
    pub fn dense_total(&self) -> usize {
        self.dense.as_ref().map_or(0, SinglePool::total)
    }

    #[must_use]
    pub fn dense_in_use(&self) -> usize {
        self.dense.as_ref().map_or(0, SinglePool::in_use)
    }
}

/// RAII lease of a pooled [`Searcher`]; automatically calls [`Searcher::release`] on drop.
#[derive(Debug)]
pub struct Lease {
    searcher: Searcher,
    pool: Arc<Mutex<Vec<Searcher>>>,
    _permit: OwnedSemaphorePermit,
}

impl Deref for Lease {
    type Target = Searcher;

    fn deref(&self) -> &Self::Target {
        &self.searcher
    }
}

impl DerefMut for Lease {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.searcher
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut s = std::mem::replace(&mut self.searcher, Searcher::new(0));
        s.release();
        let mut guard = self.pool.lock().unwrap_or_else(PoisonError::into_inner);
        guard.push(s);
    }
}

/// Per-client concurrency limits + shared batch-client semaphore so batch workloads cannot
/// starve interactive clients.
#[derive(Debug)]
pub struct ClientLimits {
    by_client: HashMap<String, (Arc<Semaphore>, bool)>,
    batch: Arc<Semaphore>,
}

impl ClientLimits {
    #[must_use]
    pub fn new(clients: &[(String, usize, bool)], batch_permits: usize) -> Self {
        let mut by_client = HashMap::with_capacity(clients.len());
        for (name, max_searches, interactive) in clients {
            by_client.insert(name.clone(), (Arc::new(Semaphore::new((*max_searches).max(1))), *interactive));
        }
        Self { by_client, batch: Arc::new(Semaphore::new(batch_permits.max(1))) }
    }

    /// Try to acquire a concurrency slot for `client` without blocking.
    ///
    /// # Errors
    ///
    /// Returns [`SlotRefusal::ClientLimit`] or [`SlotRefusal::BatchLimit`] when concurrency limits are saturated.
    pub fn try_acquire(&self, client: &str) -> Result<ClientSlot, SlotRefusal> {
        let (sem, interactive) = match self.by_client.get(client) {
            Some((s, i)) => (Some(Arc::clone(s)), *i),
            None => (None, true),
        };
        let client_permit = match sem {
            Some(s) => Some(s.try_acquire_owned().map_err(|_| SlotRefusal::ClientLimit)?),
            None => None,
        };
        let batch_permit = if interactive {
            None
        } else {
            Some(Arc::clone(&self.batch).try_acquire_owned().map_err(|_| SlotRefusal::BatchLimit)?)
        };
        Ok(ClientSlot { _client: client_permit, _batch: batch_permit })
    }

    /// Acquire a batch slot asynchronously (used by background cross-job workers).
    pub async fn acquire_batch(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.batch).acquire_owned().await.ok()
    }
}

/// RAII guard holding per-client and (for non-interactive clients) batch permits.
#[derive(Debug)]
pub struct ClientSlot {
    _client: Option<OwnedSemaphorePermit>,
    _batch: Option<OwnedSemaphorePermit>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn split_pool_allows_high_sparse_concurrency_while_bounding_dense() {
        let pool = Arenas::new_split(8, 2, 10_000);
        assert_eq!(pool.sparse_total(), 8);
        assert_eq!(pool.dense_total(), 2);

        // Acquire 6 sparse leases (> dense_total = 2) concurrently without blocking.
        let mut sparse_leases = Vec::new();
        for _ in 0..6 {
            let l = pool.acquire_sparse(Duration::from_millis(50), 10_000).await.expect("sparse lease");
            assert!(!l.allow_dense_spill());
            sparse_leases.push(l);
        }
        assert_eq!(pool.sparse_in_use(), 6);
        assert_eq!(pool.dense_in_use(), 0);
        assert_eq!(pool.in_use(), 6);

        // Dense pool still independently grants up to 2 leases and times out on the 3rd.
        let d1 = pool.acquire_dense(Duration::from_millis(50), 10_000).await.expect("dense 1");
        let d2 = pool.acquire_dense(Duration::from_millis(50), 10_000).await.expect("dense 2");
        assert!(d1.allow_dense_spill());
        assert_eq!(pool.dense_in_use(), 2);
        let d3 = pool.acquire_dense(Duration::from_millis(20), 10_000).await;
        assert_eq!(d3.unwrap_err(), AcquireError::Timeout);

        drop(d1);
        drop(d2);
        drop(sparse_leases);
        assert_eq!(pool.in_use(), 0);
        assert_eq!(pool.sparse_in_use(), 0);
        assert_eq!(pool.dense_in_use(), 0);
    }

    #[tokio::test]
    async fn dense_permits_zero_returns_dense_disabled_and_max_dense_bytes_applies() {
        let pool = Arenas::new_split(4, 0, 10_000);
        assert_eq!(pool.sparse_total(), 4);
        assert_eq!(pool.dense_total(), 0);
        assert_eq!(pool.total(), 4);

        let sp = pool.acquire_sparse(Duration::from_millis(50), 10_000).await.expect("sparse ok");
        assert!(!sp.allow_dense_spill());
        drop(sp);

        let err = pool.acquire_dense(Duration::from_millis(50), 10_000).await.expect_err("dense disabled");
        assert_eq!(err, AcquireError::DenseDisabled);
        pool.resize_to(20_000);
        assert_eq!(pool.dense_in_use(), 0);

        // Verify `set_max_dense_bytes` propagates to acquired dense arenas.
        let capped = Arenas::new_split(2, 1, 10_000);
        capped.set_max_dense_bytes(64 << 10);
        let d = capped.acquire_dense(Duration::from_millis(50), 10_000).await.expect("dense lease");
        assert_eq!(d.max_dense_bytes(), 64 << 10);
        drop(d);

        // Verify `set_sparse_max_cap(0)` survives `resize_to()` and dynamic resize on `acquire()`.
        capped.set_sparse_max_cap(0);
        capped.resize_to(12_000);
        let mut sp2 = capped.acquire_sparse(Duration::from_millis(50), 15_000).await.expect("resized sparse");
        assert_eq!(sp2.capacity(), 15_000);
        assert!(!sp2.allow_dense_spill());
        let mut s = rgraph_core::schema::Schema::new(0.0);
        let lbl = s.add_label("N", false).unwrap();
        let et = s.add_edge_type("E", 1.0, false).unwrap();
        let g = rgraph_core::graph::build_csr(&s, 4, vec![lbl; 4], &[(0, 1, et, None), (1, 2, et, None)], None);
        let st = sp2.run_to(
            g.view(1, u32::MAX, rgraph_core::schema::Direction::Undirected),
            0,
            2,
            10.0,
            4,
            rgraph_core::search::Mask::default(),
        );
        assert!(st.spilled_blocked, "sparse_max_cap=0 must persist across resize and trigger spill_blocked");
        drop(sp2);
    }
}
