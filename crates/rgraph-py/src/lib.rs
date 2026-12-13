//! `PyO3` native extension module (`rgraph._rgraph`) over [`rgraph_core`].
//!
//! Releases the Python GIL (`py.detach`) during snapshot loading, warmup, serialization, and
//! every graph traversal / analytics query so multi-threaded Python workloads run concurrently.
//! All query execution, profile resolution, predicate/temporal/hop-template dispatch, and
//! [`DeltaOverlay`] composition delegate to [`rgraph_core::engine::QueryEngine`].

use std::collections::HashMap;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};

use pyo3::exceptions::{PyIOError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use rgraph_core::attrs::{EdgeAttrs, NodeAttrs};
use rgraph_core::delta::DeltaOverlay;
use rgraph_core::engine::{DeltaMutation, QueryEngine, QuerySpec, delta_stats_to_json};
use rgraph_core::graph::{CancelToken, NodeId, build_csr_with_hot_cols};
use rgraph_core::pack::{
    OpenOptions, VerifyMode, open_snapshot_from_vec_with_options, open_snapshot_with_options, write_snapshot,
    write_snapshot_to_vec,
};
use rgraph_core::report;
use rgraph_core::schema::{EdgeTypeId, LabelId, Schema};
use rgraph_core::search::Searcher;
use rgraph_core::snapshot::{Provenance, Snapshot};

/// Maximum number of idle [`Searcher`] arenas retained per snapshot to bound memory after bursts.
const MAX_POOLED_SEARCHERS: usize = 8;

/// RAII lease borrowing a reusable [`Searcher`] arena from a [`NativeSnapshot`]'s pool, calling
/// [`Searcher::release`] and returning it on drop (even across panics).
struct SearcherLease {
    pool: Arc<Mutex<Vec<Searcher>>>,
    searcher: Searcher,
}

impl SearcherLease {
    fn acquire(pool: Arc<Mutex<Vec<Searcher>>>, node_count: usize, max_dense_bytes: Option<usize>) -> Self {
        let existing = pool.lock().unwrap_or_else(std::sync::PoisonError::into_inner).pop();
        let mut searcher = existing.unwrap_or_else(|| Searcher::new(node_count));
        if let Some(cap) = max_dense_bytes {
            searcher.set_max_dense_bytes(cap);
        }
        Self { pool, searcher }
    }

    const fn as_mut(&mut self) -> &mut Searcher {
        &mut self.searcher
    }
}

impl Drop for SearcherLease {
    fn drop(&mut self) {
        let mut sc = std::mem::replace(&mut self.searcher, Searcher::new(0));
        sc.release();
        let mut guard = self.pool.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.len() < MAX_POOLED_SEARCHERS {
            guard.push(sc);
        }
    }
}

fn parse_verify_mode(verify: bool, verify_mode: &str) -> PyResult<VerifyMode> {
    match verify_mode.trim().to_ascii_lowercase().as_str() {
        "full" => Ok(VerifyMode::Full),
        "structural" => Ok(if verify { VerifyMode::Full } else { VerifyMode::Structural }),
        "header_only" => {
            if verify {
                Err(PyValueError::new_err("cannot combine verify=True with verify_mode='header_only'"))
            } else {
                Ok(VerifyMode::HeaderOnly)
            }
        }
        other => Err(PyValueError::new_err(format!(
            "invalid verify_mode '{other}': expected 'full', 'structural', or 'header_only'"
        ))),
    }
}

fn resolve_delta(
    snap: &Snapshot,
    base: &Arc<DeltaOverlay>,
    extra_delta_json: Option<&str>,
) -> Result<Arc<DeltaOverlay>, String> {
    match extra_delta_json.map(str::trim).filter(|s| !s.is_empty()) {
        None => Ok(Arc::clone(base)),
        Some(raw) => {
            let mutation = DeltaMutation::from_json(raw).map_err(|e| e.to_string())?;
            let next = mutation.apply_to(snap, base).map_err(|e| e.to_string())?;
            Ok(Arc::new(next))
        }
    }
}

/// Native handle to a loaded zero-copy `RGRAPH01` snapshot.
#[pyclass(name = "_NativeSnapshot", frozen)]
struct NativeSnapshot {
    inner: Arc<Snapshot>,
    searchers: Arc<Mutex<Vec<Searcher>>>,
    delta: Arc<RwLock<Arc<DeltaOverlay>>>,
    max_dense_bytes: Option<usize>,
}

impl NativeSnapshot {
    fn from_snapshot(snap: Snapshot, max_dense_bytes: Option<usize>) -> Self {
        Self {
            inner: Arc::new(snap),
            searchers: Arc::new(Mutex::new(Vec::new())),
            delta: Arc::new(RwLock::new(Arc::new(DeltaOverlay::new()))),
            max_dense_bytes,
        }
    }

    fn current_delta(&self) -> Arc<DeltaOverlay> {
        Arc::clone(&self.delta.read().unwrap_or_else(std::sync::PoisonError::into_inner))
    }
}

#[pymethods]
#[expect(clippy::too_many_arguments, reason = "PyO3 Python constructor mirrors the full keyword-argument surface")]
impl NativeSnapshot {
    #[staticmethod]
    #[pyo3(signature = (path, verify = false, verify_mode = "structural", max_dense_bytes = None))]
    fn open(
        py: Python<'_>,
        path: &str,
        verify: bool,
        verify_mode: &str,
        max_dense_bytes: Option<usize>,
    ) -> PyResult<Self> {
        let mode = parse_verify_mode(verify, verify_mode)?;
        let path_owned = path.to_string();
        let snap = py
            .detach(move || open_snapshot_with_options(Path::new(&path_owned), OpenOptions { verify: mode }))
            .map_err(|e| match e.kind() {
                ErrorKind::InvalidData | ErrorKind::InvalidInput => PyValueError::new_err(e.to_string()),
                _ => PyIOError::new_err(e.to_string()),
            })?;
        Ok(Self::from_snapshot(snap, max_dense_bytes))
    }

    #[staticmethod]
    #[pyo3(signature = (data, verify = false, verify_mode = "structural", max_dense_bytes = None))]
    fn from_bytes(
        py: Python<'_>,
        data: &[u8],
        verify: bool,
        verify_mode: &str,
        max_dense_bytes: Option<usize>,
    ) -> PyResult<Self> {
        let mode = parse_verify_mode(verify, verify_mode)?;
        let owned = data.to_vec();
        let snap = py
            .detach(move || open_snapshot_from_vec_with_options(owned, OpenOptions { verify: mode }))
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok(Self::from_snapshot(snap, max_dense_bytes))
    }

    #[staticmethod]
    #[pyo3(signature = (
        node_keys,
        node_labels,
        node_names,
        edge_srcs,
        edge_dsts,
        edge_types,
        edge_weights = None,
        dataset = "arrow",
        degree_penalty_alpha = 0.0,
        edge_timestamps = None,
        edge_amounts = None,
        node_codes = None,
        node_scores = None,
    ))]
    #[expect(
        clippy::too_many_arguments,
        clippy::too_many_lines,
        reason = "PyO3 snapshot builder unpacks all Python keyword arguments into CSR parts in one boundary function"
    )]
    fn build_from_columns(
        py: Python<'_>,
        node_keys: Vec<String>,
        node_labels: Vec<String>,
        node_names: Vec<String>,
        edge_srcs: Vec<String>,
        edge_dsts: Vec<String>,
        edge_types: Vec<String>,
        edge_weights: Option<Vec<Option<f32>>>,
        dataset: &str,
        degree_penalty_alpha: f64,
        edge_timestamps: Option<Vec<i64>>,
        edge_amounts: Option<Vec<f64>>,
        node_codes: Option<Vec<u32>>,
        node_scores: Option<Vec<f32>>,
    ) -> PyResult<Self> {
        if !degree_penalty_alpha.is_finite() || degree_penalty_alpha < 0.0 {
            return Err(PyValueError::new_err("degree_penalty_alpha must be finite and >= 0.0"));
        }
        let n = node_keys.len();
        if n >= NodeId::MAX as usize {
            return Err(PyValueError::new_err("node count exceeds maximum supported u32::MAX - 1"));
        }
        if node_labels.len() != n {
            return Err(PyValueError::new_err("node_labels length must match node_keys length"));
        }
        if !node_names.is_empty() && node_names.len() != n {
            return Err(PyValueError::new_err("node_names must be empty or match node_keys length"));
        }
        if let Some(ref nc) = node_codes
            && nc.len() != n
        {
            return Err(PyValueError::new_err("node_codes length must match node_keys length"));
        }
        if let Some(ref ns) = node_scores
            && ns.len() != n
        {
            return Err(PyValueError::new_err("node_scores length must match node_keys length"));
        }
        let m = edge_srcs.len();
        if edge_dsts.len() != m || edge_types.len() != m {
            return Err(PyValueError::new_err("edge_srcs, edge_dsts, and edge_types must have identical lengths"));
        }
        if let Some(ref ws) = edge_weights
            && ws.len() != m
        {
            return Err(PyValueError::new_err("edge_weights length must match edge_srcs length"));
        }
        if let Some(ref ts) = edge_timestamps
            && ts.len() != m
        {
            return Err(PyValueError::new_err("edge_timestamps length must match edge_srcs length"));
        }
        if let Some(ref amt) = edge_amounts
            && amt.len() != m
        {
            return Err(PyValueError::new_err("edge_amounts length must match edge_srcs length"));
        }
        let ds = dataset.to_string();

        let snap = py
            .detach(move || -> Result<Snapshot, String> {
                let node_count = u32::try_from(n).map_err(|_| format!("node count {n} exceeds u32::MAX"))?;
                let mut schema = Schema::new(degree_penalty_alpha);
                let mut label_map: HashMap<String, LabelId> = HashMap::new();
                let mut labels: Vec<LabelId> = Vec::with_capacity(n);
                let mut key_to_id: HashMap<String, NodeId> = HashMap::with_capacity(n);

                for (idx, (key, lbl_name)) in node_keys.iter().zip(&node_labels).enumerate() {
                    let lid = if let Some(&existing) = label_map.get(lbl_name) {
                        existing
                    } else {
                        let created = schema.add_label(lbl_name, false).map_err(|e| e.to_string())?;
                        label_map.insert(lbl_name.clone(), created);
                        created
                    };
                    labels.push(lid);
                    let node_id = NodeId::try_from(idx).map_err(|_| format!("node index {idx} exceeds u32::MAX"))?;
                    if key_to_id.insert(key.clone(), node_id).is_some() {
                        return Err(format!("duplicate node key '{key}'"));
                    }
                }

                let mut et_map: HashMap<String, EdgeTypeId> = HashMap::new();
                let mut edges: Vec<(NodeId, NodeId, EdgeTypeId, Option<f32>)> = Vec::with_capacity(m);
                for i in 0..m {
                    let Some(&u) = key_to_id.get(&edge_srcs[i]) else {
                        return Err(format!("edge {i}: unknown source key '{}'", edge_srcs[i]));
                    };
                    let Some(&v) = key_to_id.get(&edge_dsts[i]) else {
                        return Err(format!("edge {i}: unknown target key '{}'", edge_dsts[i]));
                    };
                    let et_name = &edge_types[i];
                    let et = if let Some(&existing) = et_map.get(et_name) {
                        existing
                    } else {
                        let created = schema.add_edge_type(et_name, 1.0, false).map_err(|e| e.to_string())?;
                        et_map.insert(et_name.clone(), created);
                        created
                    };
                    let weight = match edge_weights.as_ref().and_then(|ws| ws[i]) {
                        None => None,
                        Some(val) if val.is_nan() => None,
                        Some(val) if val.is_finite() && val > 0.0 => Some(val),
                        Some(val) => {
                            return Err(format!("edge {i}: weight must be finite and > 0.0, got {val}"));
                        }
                    };
                    edges.push((u, v, et, weight));
                }

                let graph = build_csr_with_hot_cols(
                    &schema,
                    n,
                    labels,
                    &edges,
                    None,
                    edge_timestamps.as_deref(),
                    edge_amounts.as_deref(),
                    node_codes,
                    node_scores,
                );
                let provenance = Provenance {
                    node_count,
                    edge_count: (graph.arc_count() / 2) as u64,
                    created_at: Provenance::now_unix(),
                    dataset: ds,
                };
                Ok(Snapshot::from_parts(
                    schema,
                    provenance,
                    graph,
                    NodeAttrs::default(),
                    EdgeAttrs::default(),
                    &node_keys,
                    &node_names,
                ))
            })
            .map_err(PyValueError::new_err)?;
        Ok(Self::from_snapshot(snap, None))
    }

    fn warm(&self, py: Python<'_>) {
        let snap = Arc::clone(&self.inner);
        py.detach(move || snap.warm());
    }

    fn warm_hybrid(&self, py: Python<'_>) {
        let snap = Arc::clone(&self.inner);
        py.detach(move || snap.warm_hybrid());
    }

    fn clear_searchers(&self) {
        let mut guard = self.searchers.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.clear();
        guard.shrink_to_fit();
    }

    fn save(&self, py: Python<'_>, path: &str) -> PyResult<u64> {
        let snap = Arc::clone(&self.inner);
        let p = path.to_string();
        py.detach(move || write_snapshot(&snap, Path::new(&p))).map_err(|e| PyIOError::new_err(e.to_string()))
    }

    fn to_bytes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let snap = Arc::clone(&self.inner);
        let raw = py.detach(move || write_snapshot_to_vec(&snap)).map_err(|e| PyIOError::new_err(e.to_string()))?;
        Ok(PyBytes::new(py, &raw))
    }

    #[getter]
    fn node_count(&self) -> u32 {
        self.inner.provenance.node_count
    }

    #[getter]
    fn edge_count(&self) -> u64 {
        self.inner.provenance.edge_count
    }

    fn schema_json(&self) -> String {
        report::schema_to_json(&self.inner.schema)
    }

    fn info_json(&self) -> String {
        report::snapshot_summary_to_json(&self.inner)
    }

    fn resolve_ref(&self, spec: &str) -> Option<u32> {
        self.inner.resolve_ref(spec)
    }

    fn apply_delta_json(&self, py: Python<'_>, mutation_json: &str) -> PyResult<String> {
        let snap = Arc::clone(&self.inner);
        let delta_lock = Arc::clone(&self.delta);
        let raw = mutation_json.to_string();
        py.detach(move || -> Result<String, String> {
            let mutation = DeltaMutation::from_json(&raw).map_err(|e| e.to_string())?;
            let mut guard = delta_lock.write().unwrap_or_else(std::sync::PoisonError::into_inner);
            let next = mutation.apply_to(&snap, &guard).map_err(|e| e.to_string())?;
            let stats = delta_stats_to_json(&next.stats());
            *guard = Arc::new(next);
            Ok(stats)
        })
        .map_err(PyValueError::new_err)
    }

    fn delta_stats_json(&self) -> String {
        let delta = self.current_delta();
        delta_stats_to_json(&delta.stats())
    }

    fn clear_delta(&self, py: Python<'_>) {
        let delta_lock = Arc::clone(&self.delta);
        py.detach(move || {
            let mut guard = delta_lock.write().unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut next = (**guard).clone();
            next.clear();
            *guard = Arc::new(next);
        });
    }

    #[pyo3(signature = (node_id, include_attrs = false, delta_json = None))]
    fn node_json(
        &self,
        py: Python<'_>,
        node_id: u32,
        include_attrs: bool,
        delta_json: Option<&str>,
    ) -> PyResult<String> {
        let snap = Arc::clone(&self.inner);
        let delta_lock = Arc::clone(&self.delta);
        let djson = delta_json.map(str::to_string);
        py.detach(move || -> Result<String, String> {
            let base = Arc::clone(&delta_lock.read().unwrap_or_else(std::sync::PoisonError::into_inner));
            let delta = resolve_delta(&snap, &base, djson.as_deref())?;
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            engine.node_json(node_id, include_attrs).map_err(|e| e.to_string())
        })
        .map_err(PyValueError::new_err)
    }

    #[pyo3(signature = (query, label = None, limit = 20, sort_by_degree = false, include_attrs = false, delta_json = None))]
    fn search_nodes_json(
        &self,
        py: Python<'_>,
        query: &str,
        label: Option<&str>,
        limit: usize,
        sort_by_degree: bool,
        include_attrs: bool,
        delta_json: Option<&str>,
    ) -> PyResult<String> {
        let snap = Arc::clone(&self.inner);
        let base_delta = self.current_delta();
        let q = query.to_string();
        let lbl = label.map(str::to_string);
        let djson = delta_json.map(str::to_string);
        py.detach(move || -> Result<String, String> {
            let delta = resolve_delta(&snap, &base_delta, djson.as_deref())?;
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            let lim = if limit == 0 { 20 } else { limit };
            engine
                .search_nodes_json(&q, lbl.as_deref(), lim, sort_by_degree, include_attrs, CancelToken::none())
                .map_err(|e| e.to_string())
        })
        .map_err(PyValueError::new_err)
    }

    #[pyo3(signature = (source, target, profile = None, max_hops = None, cost_cap = None, include_attrs = false, opts_json = None, delta_json = None))]
    fn pair_json(
        &self,
        py: Python<'_>,
        source: u32,
        target: u32,
        profile: Option<&str>,
        max_hops: Option<u8>,
        cost_cap: Option<f64>,
        include_attrs: bool,
        opts_json: Option<&str>,
        delta_json: Option<&str>,
    ) -> PyResult<String> {
        let snap = Arc::clone(&self.inner);
        let pool = Arc::clone(&self.searchers);
        let max_dense_bytes = self.max_dense_bytes;
        let base_delta = self.current_delta();
        let prof = profile.map(str::to_string);
        let ojson = opts_json.map(str::to_string);
        let djson = delta_json.map(str::to_string);
        py.detach(move || -> Result<String, String> {
            let mut spec = QuerySpec::from_json(ojson.as_deref()).map_err(|e| e.to_string())?;
            if let Some(p) = prof {
                spec.profile = Some(p);
            }
            if let Some(h) = max_hops {
                spec.max_hops = Some(h);
            }
            if let Some(c) = cost_cap {
                spec.cost_cap = Some(c);
            }
            if include_attrs {
                spec.include_attrs = true;
            }
            let delta = resolve_delta(&snap, &base_delta, djson.as_deref())?;
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            let mut sc = SearcherLease::acquire(pool, snap.graph.node_count(), max_dense_bytes);
            engine.pair_json(sc.as_mut(), source, target, &spec, CancelToken::none()).map_err(|e| e.to_string())
        })
        .map_err(PyValueError::new_err)
    }

    #[pyo3(signature = (source, target, k = 5, profile = None, max_hops = None, cost_cap = None, include_attrs = false, opts_json = None, delta_json = None))]
    fn yens_json(
        &self,
        py: Python<'_>,
        source: u32,
        target: u32,
        k: usize,
        profile: Option<&str>,
        max_hops: Option<u8>,
        cost_cap: Option<f64>,
        include_attrs: bool,
        opts_json: Option<&str>,
        delta_json: Option<&str>,
    ) -> PyResult<String> {
        let snap = Arc::clone(&self.inner);
        let pool = Arc::clone(&self.searchers);
        let max_dense_bytes = self.max_dense_bytes;
        let base_delta = self.current_delta();
        let prof = profile.map(str::to_string);
        let ojson = opts_json.map(str::to_string);
        let djson = delta_json.map(str::to_string);
        py.detach(move || -> Result<String, String> {
            let mut spec = QuerySpec::from_json(ojson.as_deref()).map_err(|e| e.to_string())?;
            if let Some(p) = prof {
                spec.profile = Some(p);
            }
            if let Some(h) = max_hops {
                spec.max_hops = Some(h);
            }
            if let Some(c) = cost_cap {
                spec.cost_cap = Some(c);
            }
            if include_attrs {
                spec.include_attrs = true;
            }
            let delta = resolve_delta(&snap, &base_delta, djson.as_deref())?;
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            let mut sc = SearcherLease::acquire(pool, snap.graph.node_count(), max_dense_bytes);
            engine
                .yens_json(sc.as_mut(), source, target, k.max(1), &spec, CancelToken::none())
                .map_err(|e| e.to_string())
        })
        .map_err(PyValueError::new_err)
    }

    #[pyo3(signature = (source, target, profile = None, min_hops = 1, max_hops = None, limit = 50, include_attrs = false, opts_json = None, delta_json = None))]
    fn shortest_json(
        &self,
        py: Python<'_>,
        source: u32,
        target: u32,
        profile: Option<&str>,
        min_hops: u8,
        max_hops: Option<u8>,
        limit: usize,
        include_attrs: bool,
        opts_json: Option<&str>,
        delta_json: Option<&str>,
    ) -> PyResult<String> {
        let snap = Arc::clone(&self.inner);
        let base_delta = self.current_delta();
        let prof = profile.map(str::to_string);
        let ojson = opts_json.map(str::to_string);
        let djson = delta_json.map(str::to_string);
        py.detach(move || -> Result<String, String> {
            let mut spec = QuerySpec::from_json(ojson.as_deref()).map_err(|e| e.to_string())?;
            if let Some(p) = prof {
                spec.profile = Some(p);
            }
            if spec.min_hops.is_none() {
                spec.min_hops = Some(min_hops.max(1));
            }
            if let Some(h) = max_hops {
                spec.max_hops = Some(h);
            }
            if spec.limit.is_none() {
                spec.limit = Some(if limit == 0 { 50 } else { limit });
            }
            if include_attrs {
                spec.include_attrs = true;
            }
            let delta = resolve_delta(&snap, &base_delta, djson.as_deref())?;
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            engine.enumerate_json(source, target, true, &spec, CancelToken::none()).map_err(|e| e.to_string())
        })
        .map_err(PyValueError::new_err)
    }

    #[pyo3(signature = (source, target, profile = None, min_hops = 1, max_hops = None, limit = 50, include_attrs = false, opts_json = None, delta_json = None))]
    fn pattern_json(
        &self,
        py: Python<'_>,
        source: u32,
        target: u32,
        profile: Option<&str>,
        min_hops: u8,
        max_hops: Option<u8>,
        limit: usize,
        include_attrs: bool,
        opts_json: Option<&str>,
        delta_json: Option<&str>,
    ) -> PyResult<String> {
        let snap = Arc::clone(&self.inner);
        let base_delta = self.current_delta();
        let prof = profile.map(str::to_string);
        let ojson = opts_json.map(str::to_string);
        let djson = delta_json.map(str::to_string);
        py.detach(move || -> Result<String, String> {
            let mut spec = QuerySpec::from_json(ojson.as_deref()).map_err(|e| e.to_string())?;
            if let Some(p) = prof {
                spec.profile = Some(p);
            }
            if spec.min_hops.is_none() {
                spec.min_hops = Some(min_hops.max(1));
            }
            if let Some(h) = max_hops {
                spec.max_hops = Some(h);
            }
            if spec.limit.is_none() {
                spec.limit = Some(if limit == 0 { 50 } else { limit });
            }
            if include_attrs {
                spec.include_attrs = true;
            }
            let delta = resolve_delta(&snap, &base_delta, djson.as_deref())?;
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            engine.enumerate_json(source, target, false, &spec, CancelToken::none()).map_err(|e| e.to_string())
        })
        .map_err(PyValueError::new_err)
    }

    #[pyo3(signature = (source, depth = 2, limit = 200, profile = None, include_attrs = false, opts_json = None, delta_json = None))]
    fn expand_json(
        &self,
        py: Python<'_>,
        source: u32,
        depth: u8,
        limit: usize,
        profile: Option<&str>,
        include_attrs: bool,
        opts_json: Option<&str>,
        delta_json: Option<&str>,
    ) -> PyResult<String> {
        let snap = Arc::clone(&self.inner);
        let base_delta = self.current_delta();
        let prof = profile.map(str::to_string);
        let ojson = opts_json.map(str::to_string);
        let djson = delta_json.map(str::to_string);
        py.detach(move || -> Result<String, String> {
            let mut spec = QuerySpec::from_json(ojson.as_deref()).map_err(|e| e.to_string())?;
            if let Some(p) = prof {
                spec.profile = Some(p);
            }
            if spec.limit.is_none() {
                spec.limit = Some(if limit == 0 { 200 } else { limit });
            }
            if include_attrs {
                spec.include_attrs = true;
            }
            let delta = resolve_delta(&snap, &base_delta, djson.as_deref())?;
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            engine.expand_json(source, depth, &spec, CancelToken::none()).map_err(|e| e.to_string())
        })
        .map_err(PyValueError::new_err)
    }

    #[pyo3(signature = (source, profile = None, max_hops = None, cost_cap = None, limit = 200, include_attrs = false, opts_json = None, delta_json = None))]
    fn reach_json(
        &self,
        py: Python<'_>,
        source: u32,
        profile: Option<&str>,
        max_hops: Option<u8>,
        cost_cap: Option<f64>,
        limit: usize,
        include_attrs: bool,
        opts_json: Option<&str>,
        delta_json: Option<&str>,
    ) -> PyResult<String> {
        let snap = Arc::clone(&self.inner);
        let pool = Arc::clone(&self.searchers);
        let max_dense_bytes = self.max_dense_bytes;
        let base_delta = self.current_delta();
        let prof = profile.map(str::to_string);
        let ojson = opts_json.map(str::to_string);
        let djson = delta_json.map(str::to_string);
        py.detach(move || -> Result<String, String> {
            let mut spec = QuerySpec::from_json(ojson.as_deref()).map_err(|e| e.to_string())?;
            if let Some(p) = prof {
                spec.profile = Some(p);
            }
            if let Some(h) = max_hops {
                spec.max_hops = Some(h);
            }
            if let Some(c) = cost_cap {
                spec.cost_cap = Some(c);
            }
            if spec.limit.is_none() {
                spec.limit = Some(if limit == 0 { 200 } else { limit });
            }
            if include_attrs {
                spec.include_attrs = true;
            }
            let delta = resolve_delta(&snap, &base_delta, djson.as_deref())?;
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            let mut sc = SearcherLease::acquire(pool, snap.graph.node_count(), max_dense_bytes);
            engine.reach_json(sc.as_mut(), source, &spec, CancelToken::none()).map_err(|e| e.to_string())
        })
        .map_err(PyValueError::new_err)
    }

    #[pyo3(signature = (seeds, profile = None, max_hops = None, cost_cap = None, min_seeds = 2, limit = 100, include_attrs = false, opts_json = None, delta_json = None))]
    fn meet_json(
        &self,
        py: Python<'_>,
        seeds: Vec<u32>,
        profile: Option<&str>,
        max_hops: Option<u8>,
        cost_cap: Option<f64>,
        min_seeds: usize,
        limit: usize,
        include_attrs: bool,
        opts_json: Option<&str>,
        delta_json: Option<&str>,
    ) -> PyResult<String> {
        let snap = Arc::clone(&self.inner);
        let pool = Arc::clone(&self.searchers);
        let max_dense_bytes = self.max_dense_bytes;
        let base_delta = self.current_delta();
        let prof = profile.map(str::to_string);
        let ojson = opts_json.map(str::to_string);
        let djson = delta_json.map(str::to_string);
        py.detach(move || -> Result<String, String> {
            let mut spec = QuerySpec::from_json(ojson.as_deref()).map_err(|e| e.to_string())?;
            if let Some(p) = prof {
                spec.profile = Some(p);
            }
            if let Some(h) = max_hops {
                spec.max_hops = Some(h);
            }
            if let Some(c) = cost_cap {
                spec.cost_cap = Some(c);
            }
            if spec.min_seeds.is_none() {
                spec.min_seeds = Some(min_seeds.max(2));
            }
            if spec.limit.is_none() {
                spec.limit = Some(if limit == 0 { 100 } else { limit });
            }
            if include_attrs {
                spec.include_attrs = true;
            }
            let delta = resolve_delta(&snap, &base_delta, djson.as_deref())?;
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            let mut sc = SearcherLease::acquire(pool, snap.graph.node_count(), max_dense_bytes);
            engine.meet_json(sc.as_mut(), &seeds, &spec, CancelToken::none()).map_err(|e| e.to_string())
        })
        .map_err(PyValueError::new_err)
    }

    #[pyo3(signature = (seed, profile = None, min_hops = 2, max_hops = None, cost_cap = None, limit = 50, include_attrs = false, opts_json = None, delta_json = None))]
    fn cycles_json(
        &self,
        py: Python<'_>,
        seed: u32,
        profile: Option<&str>,
        min_hops: u8,
        max_hops: Option<u8>,
        cost_cap: Option<f64>,
        limit: usize,
        include_attrs: bool,
        opts_json: Option<&str>,
        delta_json: Option<&str>,
    ) -> PyResult<String> {
        let snap = Arc::clone(&self.inner);
        let base_delta = self.current_delta();
        let prof = profile.map(str::to_string);
        let ojson = opts_json.map(str::to_string);
        let djson = delta_json.map(str::to_string);
        py.detach(move || -> Result<String, String> {
            let mut spec = QuerySpec::from_json(ojson.as_deref()).map_err(|e| e.to_string())?;
            if let Some(p) = prof {
                spec.profile = Some(p);
            }
            if spec.min_hops.is_none() {
                spec.min_hops = Some(min_hops.max(2));
            }
            if let Some(h) = max_hops {
                spec.max_hops = Some(h);
            }
            if let Some(c) = cost_cap {
                spec.cost_cap = Some(c);
            }
            if spec.limit.is_none() {
                spec.limit = Some(if limit == 0 { 50 } else { limit });
            }
            if include_attrs {
                spec.include_attrs = true;
            }
            let delta = resolve_delta(&snap, &base_delta, djson.as_deref())?;
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            engine.cycles_json(seed, &spec, CancelToken::none()).map_err(|e| e.to_string())
        })
        .map_err(PyValueError::new_err)
    }

    #[pyo3(signature = (seeds, profile = None, alpha = 0.15, eps = 1e-4, limit = 50, include_attrs = false, opts_json = None, delta_json = None))]
    fn ppr_json(
        &self,
        py: Python<'_>,
        seeds: Vec<u32>,
        profile: Option<&str>,
        alpha: f64,
        eps: f64,
        limit: usize,
        include_attrs: bool,
        opts_json: Option<&str>,
        delta_json: Option<&str>,
    ) -> PyResult<String> {
        let snap = Arc::clone(&self.inner);
        let base_delta = self.current_delta();
        let prof = profile.map(str::to_string);
        let ojson = opts_json.map(str::to_string);
        let djson = delta_json.map(str::to_string);
        py.detach(move || -> Result<String, String> {
            let mut spec = QuerySpec::from_json(ojson.as_deref()).map_err(|e| e.to_string())?;
            if let Some(p) = prof {
                spec.profile = Some(p);
            }
            if spec.alpha.is_none() {
                spec.alpha = Some(alpha);
            }
            if spec.eps.is_none() {
                spec.eps = Some(eps);
            }
            if spec.limit.is_none() {
                spec.limit = Some(if limit == 0 { 50 } else { limit });
            }
            if include_attrs {
                spec.include_attrs = true;
            }
            let delta = resolve_delta(&snap, &base_delta, djson.as_deref())?;
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            engine.ppr_json(&seeds, &spec, CancelToken::none()).map_err(|e| e.to_string())
        })
        .map_err(PyValueError::new_err)
    }

    #[pyo3(signature = (top = 10, profile = None, opts_json = None, delta_json = None))]
    fn components_json(
        &self,
        py: Python<'_>,
        top: usize,
        profile: Option<&str>,
        opts_json: Option<&str>,
        delta_json: Option<&str>,
    ) -> PyResult<String> {
        let snap = Arc::clone(&self.inner);
        let base_delta = self.current_delta();
        let prof = profile.map(str::to_string);
        let ojson = opts_json.map(str::to_string);
        let djson = delta_json.map(str::to_string);
        py.detach(move || -> Result<String, String> {
            let mut spec = QuerySpec::from_json(ojson.as_deref()).map_err(|e| e.to_string())?;
            if let Some(p) = prof {
                spec.profile = Some(p);
            }
            let delta = resolve_delta(&snap, &base_delta, djson.as_deref())?;
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            let t0 = std::time::Instant::now();
            let top_n = if top == 0 { 10 } else { top };
            let comp = engine
                .components(&spec, CancelToken::none())
                .map_err(|e| e.to_string())?
                .ok_or_else(|| "query cancelled".to_string())?;
            let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
            Ok(report::components_to_json(&snap, &comp, top_n, elapsed_ms))
        })
        .map_err(PyValueError::new_err)
    }
}

#[pymodule]
#[expect(
    clippy::used_underscore_items,
    reason = "PyO3 native extension module is named `_rgraph` by Python package convention"
)]
fn _rgraph(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", rgraph_core::VERSION)?;
    m.add_class::<NativeSnapshot>()?;
    Ok(())
}
