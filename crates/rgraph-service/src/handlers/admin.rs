//! Administrative, health/readiness, metrics, `OpenAPI`, catalog, reload, delta, and sync handlers.

use std::path::PathBuf;
use std::sync::Arc;

use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, JsonRejection};
use axum::extract::{Path as AxumPath, State as AxumState};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use crate::dto::{
    DeltaApplyRequest, DeltaStatsOut, ErrorResponse, GraphInfoOut, GraphsCatalogResponse, HealthResponse,
    ReadyResponse, ReloadRequest, SnapshotOut, json_to_attr_value,
};
use crate::jobs::resolve_reload_path;
use crate::memory::MemoryPlan;
use crate::metrics::{Endpoint, Gauges, Reject};
use crate::openapi;
use crate::sync::{self, SyncError, SyncRequest};
use crate::{
    GraphSlot, Loaded, ReloadStrategy, State, StorageMode, build_accelerators, check_dataset_hot_quota_bytes,
    validate_accelerate_profiles, validate_accelerate_profiles_schema,
};
use rgraph_core::delta::{DeltaEdge, DeltaError};
use rgraph_core::pack::{OpenOptions, VerifyMode, inspect_snapshot, open_snapshot_with_options};

use super::{Audit, Failure, resolve_graph_slot};

pub(super) async fn healthz() -> impl IntoResponse {
    Json(HealthResponse { status: "ok", version: rgraph_core::VERSION, git_sha: rgraph_core::GIT_SHA })
}

pub(super) async fn readyz(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> impl IntoResponse {
    if state.is_shutting_down() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ErrorResponse { error: "shutting_down".to_string(), detail: "service is shutting down".to_string() }),
        )
            .into_response();
    }
    let mut include_snapshot = false;
    #[cfg(feature = "auth")]
    if let Some(ref auth_rt) = state.auth
        && let Ok(Some(id)) = auth_rt.authenticate_request(&headers, &Method::GET, false, None).await
    {
        include_snapshot = id.can_access_graph(&state.default_graph);
    }
    if !include_snapshot {
        let has_auth = headers.contains_key(header::AUTHORIZATION);
        let auth_header = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok());
        include_snapshot = if let Some(client) = state.config.client(auth_header) {
            client.allowed_graphs.as_deref().is_none_or(|list| list.iter().any(|g| g == &state.default_graph))
        } else {
            !has_auth && state.config.allow_anonymous
        };
    }
    let snapshot = include_snapshot.then(|| SnapshotOut::from_loaded(&state.loaded()));
    Json(ReadyResponse { ready: true, version: rgraph_core::VERSION, snapshot }).into_response()
}

pub(super) async fn metrics_handler(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> Response {
    let mut allowed = false;
    #[cfg(feature = "auth")]
    if let Some(ref auth_rt) = state.auth {
        match auth_rt.authenticate_request(&headers, &Method::GET, false, None).await {
            Ok(Some(_)) => allowed = true,
            Ok(None) => {}
            Err(rej) => return rej.into_response(),
        }
    }
    if !allowed {
        let has_auth = headers.contains_key(header::AUTHORIZATION);
        let auth_header = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok());
        allowed = state.config.client(auth_header).is_some() || (!has_auth && state.config.allow_anonymous);
    }
    if !allowed {
        let audit = json!({
            "kind": "auth",
            "endpoint": "metrics",
            "status": 401,
            "reason": "unauthorized",
        });
        state.config.audit.write(&audit.to_string());
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"))],
            Json(ErrorResponse {
                error: "unauthorized".to_string(),
                detail: "valid Authorization: Bearer <token> header required".to_string(),
            }),
        )
            .into_response();
    }
    let mut total_nodes = 0u64;
    let mut total_edges = 0u64;
    let mut total_hot = 0u64;
    let mut total_accel_bytes = 0u64;
    let mut latest_created_at = 0i64;
    for slot in state.graphs().values() {
        let loaded = slot.loaded();
        let snap = &loaded.snapshot;
        total_nodes = total_nodes.saturating_add(u64::from(snap.provenance.node_count));
        total_edges = total_edges.saturating_add(snap.provenance.edge_count);
        total_hot = total_hot.saturating_add(snap.hot_bytes() as u64);
        total_accel_bytes = total_accel_bytes.saturating_add(loaded.accelerator_bytes as u64);
        latest_created_at = latest_created_at.max(snap.provenance.created_at);
    }
    let (jobs_running, jobs_queued, jobs_stored, jobs_result_bytes) = state.jobs.counts();
    let body = state.metrics.render(Gauges {
        snapshot_nodes: total_nodes,
        snapshot_edges: total_edges,
        snapshot_created_at: latest_created_at,
        snapshot_hot_bytes: total_hot,
        accelerator_bytes: total_accel_bytes,
        arenas_total: state.arenas.total(),
        arenas_in_use: state.arenas.in_use(),
        sparse_arenas_total: state.arenas.sparse_total(),
        sparse_arenas_in_use: state.arenas.sparse_in_use(),
        dense_arenas_total: state.arenas.dense_total(),
        dense_arenas_in_use: state.arenas.dense_in_use(),
        jobs_running,
        jobs_queued,
        jobs_stored,
        jobs_result_bytes,
    });
    ([(header::CONTENT_TYPE, HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"))], body)
        .into_response()
}

pub(super) async fn openapi_handler() -> impl IntoResponse {
    Json(openapi::spec())
}

pub(super) async fn graphs_catalog(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> Response {
    let audit = match Audit::begin(&state, &headers, Endpoint::Graphs).await {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let mut graphs = Vec::new();
    for (name, slot) in state.graphs() {
        if !audit.can_access_graph(name) {
            continue;
        }
        let (loaded, delta_stats) = slot.loaded_with_delta_stats();
        graphs.push(GraphInfoOut {
            name: name.clone(),
            default: name == &state.default_graph,
            default_profile: slot.config.default_profile.clone(),
            max_hot_bytes: slot.config.max_hot_bytes,
            snapshot: SnapshotOut::from_loaded(&loaded),
            delta: DeltaStatsOut::from(delta_stats),
        });
    }
    let default_graph = if audit.can_access_graph(&state.default_graph) {
        state.default_graph.clone()
    } else {
        graphs.first().map_or_else(String::new, |g| g.name.clone())
    };
    audit.finish(Ok(Json(GraphsCatalogResponse { default_graph, graphs }).into_response()))
}

struct OwnedReloadGuard(Arc<GraphSlot>);

impl Drop for OwnedReloadGuard {
    fn drop(&mut self) {
        self.0.finish_reload();
    }
}

pub(super) async fn reload(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<ReloadRequest>, JsonRejection>,
) -> Response {
    reload_impl(state, headers, None, body).await
}

pub(super) async fn reload_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<ReloadRequest>, JsonRejection>,
) -> Response {
    reload_impl(state, headers, Some(dataset), body).await
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn reload_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<ReloadRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Reload).await {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        if state.is_shutting_down() {
            return Err(Failure::shutting_down());
        }
        if !audit.is_admin() {
            return Err(Failure::new(
                StatusCode::FORBIDDEN,
                "forbidden",
                Reject::Forbidden,
                "admin privilege required for /admin/reload",
            ));
        }
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));

        let Json(req) = body.map_err(|r| Failure::from_json(&r))?;
        if !graph_slot.try_begin_reload() {
            return Err(Failure::new(
                StatusCode::CONFLICT,
                "reload_in_progress",
                Reject::Conflict,
                "another snapshot reload is already in progress",
            ));
        }
        let guard = OwnedReloadGuard(Arc::clone(&graph_slot));
        let st = Arc::clone(&state);
        let sl = Arc::clone(&graph_slot);

        // Run inside a detached task so client disconnects cannot prematurely drop the reload
        // guard or leave memory plan / swap half-completed.
        let out = tokio::spawn(async move {
            let _guard = guard;
            let (candidate, relative_to_snapshot_dir) = match req.path {
                Some(p) => (PathBuf::from(p), true),
                None => (sl.config.snapshot.clone(), false),
            };
            let base_dir = sl.config.snapshot_dir.clone();
            let safe_path = tokio::task::spawn_blocking(move || {
                resolve_reload_path(&base_dir, &candidate, relative_to_snapshot_dir)
            })
            .await
            .map_err(|e| Failure::internal("reload_panic", format!("reload path worker panicked: {e}")))?
            .map_err(|e| Failure::bad_request(e.to_string()))?;

            let mem_guard = st.reload_mem_lock.lock().await;
            let verify_checksums = req.verify_checksums;
            let reload_strategy = st.config.reload_strategy;
            let storage_mode = sl.config.storage_mode;
            let trusted_open = sl.config.trusted_open;
            let sparse_permits = st.config.effective_sparse_permits();
            let dense_permits = st.config.effective_dense_permits();
            let sparse_max_cap = st.config.sparse_max_cap;
            let dense_arena_max_bytes = st.config.dense_arena_max_bytes;
            let results_budget = st.config.max_results_bytes;
            let mem_limit = st.memory_limit;
            let accel_budget = st.remaining_accel_budget_excluding(&sl.name);
            let existing_planned_hot = st.planned_hot_bytes();
            let has_hybrid = st.has_hybrid_graph();
            let old_loaded_cur = sl.loaded();
            let old_slot_hot = match storage_mode {
                StorageMode::Ram => old_loaded_cur.snapshot.hot_bytes() as u64,
                StorageMode::Hybrid => MemoryPlan::hybrid_index_bytes_for_snapshot(&old_loaded_cur.snapshot),
            };
            let old_slot_accel = old_loaded_cur.accelerator_bytes as u64;
            drop(old_loaded_cur);
            let existing_max_nodes = st.max_node_count();
            let other_max_nodes = st.max_node_count_excluding(&sl.name);
            let active_comp_bytes = st.components_reserved_bytes() as u64;
            let slot_for_check = Arc::clone(&sl);

            let new_loaded = tokio::task::spawn_blocking(move || -> std::io::Result<Arc<Loaded>> {
                // O(1) header-only pre-check so oversized reloads reject with OutOfMemory BEFORE
                // mapping, structurally scanning, or checksum-hashing gigabytes of file pages.
                let pre_info = inspect_snapshot(&safe_path, false)?;
                let pre_full_hot = MemoryPlan::hot_bytes_from_info(&pre_info);
                check_dataset_hot_quota_bytes(&slot_for_check.name, slot_for_check.config.max_hot_bytes, pre_full_hot)?;
                validate_accelerate_profiles_schema(
                    &slot_for_check.name,
                    &pre_info.schema,
                    &slot_for_check.config.accelerate_profiles,
                )?;
                let pre_slot_hot = match storage_mode {
                    StorageMode::Ram => pre_full_hot,
                    StorageMode::Hybrid => MemoryPlan::hybrid_index_bytes_from_info(&pre_info),
                };
                let pre_nodes = pre_info.provenance.node_count as usize;
                let (pre_base_hot, pre_max_nodes) = match reload_strategy {
                    ReloadStrategy::DoubleBuffer => {
                        (existing_planned_hot.saturating_add(pre_slot_hot), existing_max_nodes.max(pre_nodes))
                    }
                    ReloadStrategy::EvictThenWarm => (
                        existing_planned_hot
                            .saturating_sub(old_slot_hot.saturating_add(old_slot_accel))
                            .saturating_add(pre_slot_hot),
                        other_max_nodes.max(pre_nodes),
                    ),
                };
                let pre_plan = MemoryPlan::estimate_configured(
                    pre_base_hot,
                    pre_max_nodes,
                    sparse_permits,
                    dense_permits,
                    sparse_max_cap,
                    dense_arena_max_bytes,
                    results_budget,
                    has_hybrid,
                );
                pre_plan.check_with_reserved(mem_limit, active_comp_bytes)?;

                let verify = if verify_checksums {
                    VerifyMode::Full
                } else if trusted_open {
                    VerifyMode::HeaderOnly
                } else {
                    VerifyMode::Structural
                };
                let snap = open_snapshot_with_options(&safe_path, OpenOptions { verify })?;
                slot_for_check.check_hot_quota(&snap)?;
                validate_accelerate_profiles(&slot_for_check.name, &snap, &slot_for_check.config.accelerate_profiles)?;
                let new_slot_hot = match storage_mode {
                    StorageMode::Ram => snap.hot_bytes() as u64,
                    StorageMode::Hybrid => MemoryPlan::hybrid_index_bytes_for_snapshot(&snap),
                };
                let (base_hot, max_nodes) = match reload_strategy {
                    ReloadStrategy::DoubleBuffer => (
                        existing_planned_hot.saturating_add(new_slot_hot),
                        existing_max_nodes.max(snap.graph.node_count()),
                    ),
                    ReloadStrategy::EvictThenWarm => (
                        existing_planned_hot
                            .saturating_sub(old_slot_hot.saturating_add(old_slot_accel))
                            .saturating_add(new_slot_hot),
                        other_max_nodes.max(snap.graph.node_count()),
                    ),
                };
                let plan = MemoryPlan::estimate_configured(
                    base_hot,
                    max_nodes,
                    sparse_permits,
                    dense_permits,
                    sparse_max_cap,
                    dense_arena_max_bytes,
                    results_budget,
                    has_hybrid,
                );
                plan.check_with_reserved(mem_limit, active_comp_bytes)?;
                let (accelerators, accelerator_bytes) = build_accelerators(
                    &slot_for_check.name,
                    &snap,
                    &slot_for_check.config.accelerate_profiles,
                    accel_budget,
                )?;
                plan.with_accelerator_bytes(accelerator_bytes as u64)
                    .check_with_reserved(mem_limit, active_comp_bytes)?;
                if reload_strategy == ReloadStrategy::DoubleBuffer {
                    match storage_mode {
                        StorageMode::Ram => snap.warm(),
                        StorageMode::Hybrid => snap.warm_hybrid(),
                    }
                }
                Ok(Arc::new(Loaded { snapshot: Arc::new(snap), path: safe_path, accelerators, accelerator_bytes }))
            })
            .await
            .map_err(|e| Failure::internal("reload_panic", format!("reload worker panicked: {e}")))?
            .map_err(|e| {
                if e.kind() == std::io::ErrorKind::OutOfMemory {
                    Failure::new(
                        StatusCode::INSUFFICIENT_STORAGE,
                        "out_of_memory",
                        Reject::Internal,
                        format!("snapshot reload exceeds memory limit: {e}"),
                    )
                } else {
                    Failure::bad_request(format!("failed to load snapshot: {e}"))
                }
            })?;

            let out = SnapshotOut::from_loaded(&new_loaded);
            let new_snap_for_warm = Arc::clone(&new_loaded.snapshot);
            let old_loaded = sl.swap_loaded(new_loaded);
            if reload_strategy == ReloadStrategy::EvictThenWarm {
                let _ = tokio::task::spawn_blocking(move || {
                    let old_path = old_loaded.path.clone();
                    drop(old_loaded);
                    rgraph_core::region::evict_file_cache(&old_path);
                    match storage_mode {
                        StorageMode::Ram => new_snap_for_warm.warm(),
                        StorageMode::Hybrid => new_snap_for_warm.warm_hybrid(),
                    }
                })
                .await;
            } else {
                drop(old_loaded);
            }
            let peak_nodes = st.max_node_count();
            drop(mem_guard);

            // Resize idle arenas off the async worker thread to cover the largest active dataset.
            let resize_state = Arc::clone(&st);
            let _ = tokio::task::spawn_blocking(move || resize_state.arenas.resize_to(peak_nodes)).await;

            st.metrics.record_reload();
            Ok(out)
        })
        .await
        .map_err(|e| Failure::internal("reload_panic", format!("reload task failed: {e}")))??;

        Ok(Json(out).into_response())
    }
    .await;
    audit.finish(res)
}

fn require_admin_delta(audit: &Audit<'_>) -> Result<(), Failure> {
    if audit.is_admin() {
        Ok(())
    } else {
        Err(Failure::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            Reject::Forbidden,
            "admin privilege required for /admin/delta",
        ))
    }
}

fn map_delta_error(err: DeltaError) -> Failure {
    match err {
        DeltaError::InvalidEdge(msg) => Failure::bad_request(msg),
        DeltaError::CapacityExceeded { kind, limit } => Failure::new(
            StatusCode::CONFLICT,
            "delta_capacity_exceeded",
            Reject::Conflict,
            format!("delta overlay capacity exceeded for {kind} (limit {limit})"),
        ),
    }
}

pub(super) async fn delta_get(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> Response {
    delta_get_impl(state, headers, None).await
}

pub(super) async fn delta_get_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
) -> Response {
    delta_get_impl(state, headers, Some(dataset)).await
}

async fn delta_get_impl(state: Arc<State>, headers: HeaderMap, dataset: Option<String>) -> Response {
    let mut audit = match Audit::begin_with_method(&state, &headers, &Method::GET, Endpoint::Delta).await {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        require_admin_delta(&audit)?;
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        let out = DeltaStatsOut::from(graph_slot.delta_stats());
        Ok(Json(out).into_response())
    }
    .await;
    audit.finish(res)
}

pub(super) async fn delta_apply(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<DeltaApplyRequest>, JsonRejection>,
) -> Response {
    delta_apply_impl(state, headers, None, body).await
}

pub(super) async fn delta_apply_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<DeltaApplyRequest>, JsonRejection>,
) -> Response {
    delta_apply_impl(state, headers, Some(dataset), body).await
}

async fn delta_apply_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<DeltaApplyRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin_with_method(&state, &headers, &Method::POST, Endpoint::Delta).await {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        if state.is_shutting_down() {
            return Err(Failure::shutting_down());
        }
        require_admin_delta(&audit)?;
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        let Json(req) = body.map_err(|r| Failure::from_json(&r))?;
        let slot_for_work = Arc::clone(&graph_slot);
        let delta_stats = tokio::task::spawn_blocking(move || {
            slot_for_work.update_delta(|snap, delta| -> Result<(), Failure> {
                for e in &req.delete_edges {
                    let from = snap
                        .resolve_ref(&e.from)
                        .ok_or_else(|| Failure::not_found("node_not_found", format!("node '{}' not found", e.from)))?;
                    let to = snap
                        .resolve_ref(&e.to)
                        .ok_or_else(|| Failure::not_found("node_not_found", format!("node '{}' not found", e.to)))?;
                    let et = snap
                        .schema
                        .edge_type_by_name(&e.edge_type)
                        .ok_or_else(|| Failure::bad_request(format!("unknown edge type '{}'", e.edge_type)))?;
                    delta.delete_edge(from, to, et).map_err(map_delta_error)?;
                }
                for e in &req.add_edges {
                    let from = snap
                        .resolve_ref(&e.from)
                        .ok_or_else(|| Failure::not_found("node_not_found", format!("node '{}' not found", e.from)))?;
                    let to = snap
                        .resolve_ref(&e.to)
                        .ok_or_else(|| Failure::not_found("node_not_found", format!("node '{}' not found", e.to)))?;
                    let et = snap
                        .schema
                        .edge_type_by_name(&e.edge_type)
                        .ok_or_else(|| Failure::bad_request(format!("unknown edge type '{}'", e.edge_type)))?;
                    let edge = DeltaEdge {
                        from,
                        to,
                        edge_type: et,
                        weight: e.weight,
                        timestamp: e.timestamp,
                        amount: e.amount,
                    };
                    delta.add_edge(edge).map_err(map_delta_error)?;
                }
                for p in &req.patch_node_attrs {
                    let node = snap
                        .resolve_ref(&p.node)
                        .ok_or_else(|| Failure::not_found("node_not_found", format!("node '{}' not found", p.node)))?;
                    let mut converted = Vec::with_capacity(p.attrs.len());
                    for (k, v) in &p.attrs {
                        let av = json_to_attr_value(v).map_err(Failure::bad_request)?;
                        converted.push((k.clone(), av));
                    }
                    delta.patch_node_attrs(node, converted).map_err(map_delta_error)?;
                }
                Ok(())
            })
        })
        .await
        .map_err(|e| Failure::internal("worker_panic", format!("delta apply worker failed: {e}")))??;
        Ok(Json(DeltaStatsOut::from(delta_stats)).into_response())
    }
    .await;
    audit.finish(res)
}

pub(super) async fn delta_clear(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> Response {
    delta_clear_impl(state, headers, None).await
}

pub(super) async fn delta_clear_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
) -> Response {
    delta_clear_impl(state, headers, Some(dataset)).await
}

async fn delta_clear_impl(state: Arc<State>, headers: HeaderMap, dataset: Option<String>) -> Response {
    let mut audit = match Audit::begin_with_method(&state, &headers, &Method::DELETE, Endpoint::Delta).await {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        require_admin_delta(&audit)?;
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        let delta_stats = graph_slot.clear_delta();
        Ok(Json(DeltaStatsOut::from(delta_stats)).into_response())
    }
    .await;
    audit.finish(res)
}

fn require_admin_sync(audit: &Audit<'_>) -> Result<(), Failure> {
    if audit.is_admin() {
        Ok(())
    } else {
        Err(Failure::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            Reject::Forbidden,
            "admin privilege required for /admin/sync",
        ))
    }
}

pub(super) async fn sync_get(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> Response {
    sync_get_impl(state, headers, None).await
}

pub(super) async fn sync_get_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
) -> Response {
    sync_get_impl(state, headers, Some(dataset)).await
}

async fn sync_get_impl(state: Arc<State>, headers: HeaderMap, dataset: Option<String>) -> Response {
    let mut audit = match Audit::begin_with_method(&state, &headers, &Method::GET, Endpoint::Sync).await {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        require_admin_sync(&audit)?;
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        Ok(Json(graph_slot.sync_status()).into_response())
    }
    .await;
    audit.finish(res)
}

pub(super) async fn sync_trigger(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    sync_trigger_impl(state, headers, None, body).await
}

pub(super) async fn sync_trigger_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    sync_trigger_impl(state, headers, Some(dataset), body).await
}

async fn sync_trigger_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let mut audit = match Audit::begin_with_method(&state, &headers, &Method::POST, Endpoint::Sync).await {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        if state.is_shutting_down() {
            return Err(Failure::shutting_down());
        }
        require_admin_sync(&audit)?;
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));

        let body = body.map_err(|rej| Failure::from_bytes(&rej))?;
        let req: SyncRequest = if body.iter().all(u8::is_ascii_whitespace) {
            SyncRequest::default()
        } else {
            serde_json::from_slice(&body).map_err(|e| Failure::bad_request(format!("invalid sync JSON body: {e}")))?
        };

        let out = sync::sync_dataset(&state, &graph_slot, req.manifest_url.as_deref()).await.map_err(|e| match e {
            SyncError::NotConfigured(msg) | SyncError::Failed(msg) => Failure::bad_request(msg),
            SyncError::Busy(msg) => Failure::new(StatusCode::CONFLICT, "reload_in_progress", Reject::Conflict, msg),
            SyncError::OutOfMemory(msg) => {
                Failure::new(StatusCode::INSUFFICIENT_STORAGE, "out_of_memory", Reject::Internal, msg)
            }
        })?;
        Ok(Json(out).into_response())
    }
    .await;
    audit.finish(res)
}
