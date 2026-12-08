//! Axum HTTP router, request handlers, structured audit logging, and cooperative timeouts.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use axum::Json;
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::rejection::{BytesRejection, JsonRejection};
use axum::extract::{DefaultBodyLimit, Path as AxumPath, RawQuery, Request, State as AxumState};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde_json::{Map, Value, json};

use super::dto::{
    ComponentOut, ComponentsResponse, CyclesRequest, CyclesResponse, DeltaApplyRequest, DeltaStatsOut,
    EnumerateRequest, EnumerateResponse, ErrorResponse, ExpandRequest, ExpandResponse, GraphInfoOut,
    GraphsCatalogResponse, HealthResponse, MeetBridgeOut, MeetLegOut, MeetRequest, MeetResponse, NodeOut,
    NodeSearchResponse, PairRequest, PairResponse, PathOut, PprRequest, PprResponse, PprScoreOut, ReachEntryOut,
    ReachRequest, ReachResponse, ReadyResponse, ReloadRequest, SchemaResponse, SnapshotOut, StatsOut, YensRequest,
    YensResponse, json_to_attr_value, parse_direction, parse_edge_predicate_with_named, parse_edge_types,
    parse_hop_template, parse_label_filter, parse_temporal,
};
use super::jobs::{delete_job, get_job, list_jobs, resolve_reload_path, submit_cross, submit_cross_graph};
use super::mcp::{self, McpContext, McpLimits};
use super::memory::MemoryPlan;
use super::metrics::{Endpoint, Gauges, Reject};
use super::openapi;
use super::pool::{AcquireError, ClientSlot, Lease, SlotRefusal};
use super::sync::{self, SyncError, SyncRequest};
use super::{
    ComponentsCacheEntry, GraphSlot, Loaded, ReloadStrategy, State, StorageMode, build_accelerators,
    build_resolved_view, check_dataset_hot_quota_bytes, select_accelerator, validate_accelerate_profiles,
    validate_accelerate_profiles_schema,
};
use rgraph_core::analytics;
use rgraph_core::components;
use rgraph_core::delta::{DeltaEdge, DeltaError};
use rgraph_core::engine::{QueryEngine, QuerySpec};
use rgraph_core::graph::{CancelToken, HopFilter, View};
use rgraph_core::pack::{OpenOptions, VerifyMode, inspect_snapshot, open_snapshot_with_options};
use rgraph_core::schema::Profile;
use rgraph_core::search::{Mask, Path, Potential};
use rgraph_core::snapshot::Snapshot;

const MAX_EXPAND_NODES: usize = 20_000;
const MAX_ENUMERATE_PATHS: usize = 200;
const MAX_ENUMERATE_BUDGET: u64 = 20_000_000;
const MAX_YENS_K: usize = 100;
const MAX_YENS_CANDIDATES: usize = 500;
const MAX_HOPS_LIMIT: u8 = 16;
const MAX_REACH_ENTRIES: usize = 10_000;
const MAX_MEET_SEEDS: usize = 64;
const MAX_PPR_PUSHES: usize = 2_000_000;
const MAX_PPR_LIMIT: usize = 1_000;
const MAX_MCP_BODY_BYTES: usize = 1 << 20;

const EXPLORER_HTML: &str = include_str!("explorer.html");

/// Construct the Axum [`Router`] for `rgraphd`.
pub fn router(state: Arc<State>) -> Router {
    let max_body = state.config.max_body_bytes;
    let cors_origin = state.config.cors_allow_origin.clone();
    let app = Router::new()
        .route("/", get(explorer_ui))
        .route("/paths/pair", post(pair))
        .route("/paths/yens", post(yens))
        .route("/paths/shortest", post(shortest))
        .route("/paths/pattern", post(pattern))
        .route("/paths/expand", post(expand_handler))
        .route("/paths/reach", post(reach_handler))
        .route("/paths/meet", post(meet_handler))
        .route("/paths/cycles", post(cycles_handler))
        .route("/paths/ppr", post(ppr_handler))
        .route("/nodes", get(node_get_query))
        .route("/nodes/search", get(nodes_search))
        .route("/nodes/{ref}", get(node_get))
        .route("/components", get(components_handler))
        .route("/jobs/cross", post(submit_cross))
        .route("/jobs", get(list_jobs))
        .route("/jobs/{id}", get(get_job).delete(delete_job))
        .route("/schema", get(schema_handler))
        .route("/openapi.json", get(openapi_handler))
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics_handler))
        .route("/admin/reload", post(reload))
        .route("/admin/delta", get(delta_get).post(delta_apply).delete(delta_clear))
        .route("/admin/sync", get(sync_get).post(sync_trigger))
        .route("/mcp", post(mcp_handler).layer(DefaultBodyLimit::max(MAX_MCP_BODY_BYTES.min(max_body))))
        // Multi-snapshot v1 API
        .route("/v1/graphs", get(graphs_catalog))
        .route("/v1/graphs/{dataset}/schema", get(schema_handler_graph))
        .route("/v1/graphs/{dataset}/nodes", get(node_get_query_graph))
        .route("/v1/graphs/{dataset}/nodes/search", get(nodes_search_graph))
        .route("/v1/graphs/{dataset}/nodes/{ref}", get(node_get_graph))
        .route("/v1/graphs/{dataset}/components", get(components_handler_graph))
        .route("/v1/graphs/{dataset}/paths/pair", post(pair_graph))
        .route("/v1/graphs/{dataset}/paths/yens", post(yens_graph))
        .route("/v1/graphs/{dataset}/paths/shortest", post(shortest_graph))
        .route("/v1/graphs/{dataset}/paths/pattern", post(pattern_graph))
        .route("/v1/graphs/{dataset}/paths/expand", post(expand_handler_graph))
        .route("/v1/graphs/{dataset}/paths/reach", post(reach_handler_graph))
        .route("/v1/graphs/{dataset}/paths/meet", post(meet_handler_graph))
        .route("/v1/graphs/{dataset}/paths/cycles", post(cycles_handler_graph))
        .route("/v1/graphs/{dataset}/paths/ppr", post(ppr_handler_graph))
        .route("/v1/graphs/{dataset}/jobs/cross", post(submit_cross_graph))
        .route("/v1/graphs/{dataset}/admin/reload", post(reload_graph))
        .route(
            "/v1/graphs/{dataset}/admin/delta",
            get(delta_get_graph).post(delta_apply_graph).delete(delta_clear_graph),
        )
        .route("/v1/graphs/{dataset}/admin/sync", get(sync_get_graph).post(sync_trigger_graph))
        .layer(DefaultBodyLimit::max(max_body))
        .with_state(state);

    if let Some(origin) = cors_origin {
        app.layer(middleware::from_fn(move |req: Request<Body>, next: Next| {
            let origin = origin.clone();
            async move { cors_middleware(req, next, &origin).await }
        }))
    } else {
        app
    }
}

async fn cors_middleware(req: Request<Body>, next: Next, origin: &str) -> Response {
    let mut resp =
        if req.method() == Method::OPTIONS { StatusCode::NO_CONTENT.into_response() } else { next.run(req).await };
    let h = resp.headers_mut();
    if let Ok(val) = HeaderValue::from_str(origin) {
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, val);
        if origin != "*" {
            h.append(header::VARY, HeaderValue::from_static("Origin"));
        }
    }
    h.insert(header::ACCESS_CONTROL_ALLOW_METHODS, HeaderValue::from_static("GET, POST, DELETE, OPTIONS"));
    h.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("Authorization, Content-Type, Mcp-Session-Id, Mcp-Protocol-Version"),
    );
    h.insert(header::ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static("86400"));
    resp
}

/// Structured HTTP error carrying status code, error code, and metric rejection category.
#[derive(Debug)]
pub(super) struct Failure {
    status: StatusCode,
    error: &'static str,
    detail: String,
    reason: Reject,
    retry_after: bool,
}

impl Failure {
    pub(super) fn new(status: StatusCode, error: &'static str, reason: Reject, detail: impl Into<String>) -> Self {
        Self { status, error, detail: detail.into(), reason, retry_after: false }
    }

    pub(super) fn bad_request(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "bad_request", Reject::BadRequest, detail)
    }

    pub(super) fn not_found(error: &'static str, detail: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, error, Reject::NotFound, detail)
    }

    pub(super) fn internal(error: &'static str, detail: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, error, Reject::Internal, detail)
    }

    pub(super) fn busy(error: &'static str, reason: Reject, detail: impl Into<String>) -> Self {
        Self { retry_after: true, ..Self::new(StatusCode::SERVICE_UNAVAILABLE, error, reason, detail) }
    }

    pub(super) fn shutting_down() -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, "shutting_down", Reject::QueueTimeout, "service is shutting down")
    }

    pub(super) fn from_json(rejection: &JsonRejection) -> Self {
        let status = rejection.status();
        if status == StatusCode::PAYLOAD_TOO_LARGE {
            Self::new(status, "payload_too_large", Reject::PayloadTooLarge, rejection.body_text())
        } else {
            Self::new(status, "bad_request", Reject::BadRequest, rejection.body_text())
        }
    }

    pub(super) fn from_bytes(rejection: &BytesRejection) -> Self {
        let status = rejection.status();
        if status == StatusCode::PAYLOAD_TOO_LARGE {
            Self::new(status, "payload_too_large", Reject::PayloadTooLarge, rejection.body_text())
        } else {
            Self::new(status, "bad_request", Reject::BadRequest, rejection.body_text())
        }
    }

    fn into_response(self) -> Response {
        let body = Json(ErrorResponse { error: self.error.to_string(), detail: self.detail });
        if self.retry_after {
            (self.status, [(header::RETRY_AFTER, HeaderValue::from_static("1"))], body).into_response()
        } else {
            (self.status, body).into_response()
        }
    }
}

/// Request-scoped audit & metrics helper.
pub(super) struct Audit<'s> {
    state: &'s State,
    client_name: String,
    admin: bool,
    allowed_graphs: Option<Vec<String>>,
    endpoint: Endpoint,
    started: Instant,
    fields: Map<String, Value>,
}

impl<'s> Audit<'s> {
    #[allow(clippy::result_large_err)]
    pub(super) fn begin(state: &'s State, headers: &HeaderMap, endpoint: Endpoint) -> Result<Self, Response> {
        let (client_name, admin, allowed_graphs) = authorize(state, headers, endpoint)?;
        Ok(Self { state, client_name, admin, allowed_graphs, endpoint, started: Instant::now(), fields: Map::new() })
    }

    pub(super) fn client_name(&self) -> &str {
        &self.client_name
    }

    pub(super) fn is_admin(&self) -> bool {
        self.admin
    }

    pub(super) fn can_access_graph(&self, dataset: &str) -> bool {
        match self.allowed_graphs.as_deref() {
            None => true,
            Some(list) => list.iter().any(|g| g == dataset),
        }
    }

    pub(super) fn allowed_graphs(&self) -> Option<&[String]> {
        self.allowed_graphs.as_deref()
    }

    pub(super) fn set(&mut self, key: &str, val: Value) {
        self.fields.insert(key.to_string(), val);
    }

    pub(super) fn finish(self, result: Result<Response, Failure>) -> Response {
        let dur = self.started.elapsed();
        let (resp, status_code, error_code) = match result {
            Ok(resp) => {
                self.state.metrics.record_ok(self.endpoint, dur);
                let code = resp.status().as_u16();
                (resp, code, None)
            }
            Err(fail) => {
                self.state.metrics.record_err(self.endpoint, fail.reason, dur);
                let code = fail.status.as_u16();
                let err = fail.error;
                (fail.into_response(), code, Some(err))
            }
        };
        self.write_audit_line(dur, status_code, error_code);
        resp
    }

    fn finish_with_outcome(self, resp: Response, metric_err: Option<(Reject, &'static str)>) -> Response {
        let dur = self.started.elapsed();
        let status_code = resp.status().as_u16();
        let error_code = if let Some((reason, code)) = metric_err {
            self.state.metrics.record_err(self.endpoint, reason, dur);
            Some(code)
        } else {
            self.state.metrics.record_ok(self.endpoint, dur);
            None
        };
        self.write_audit_line(dur, status_code, error_code);
        resp
    }

    fn write_audit_line(self, dur: Duration, status_code: u16, error_code: Option<&'static str>) {
        let elapsed_ms = dur.as_secs_f64() * 1000.0;
        let mut line = Map::new();
        line.insert("kind".into(), Value::String("request".into()));
        line.insert("endpoint".into(), Value::String(self.endpoint.label().into()));
        line.insert("client".into(), Value::String(self.client_name));
        line.insert("status".into(), Value::from(status_code));
        line.insert("elapsedMs".into(), json!((elapsed_ms * 1000.0).round() / 1000.0));
        if let Some(err) = error_code {
            line.insert("error".into(), Value::String(err.into()));
        }
        for (k, v) in self.fields {
            line.insert(k, v);
        }
        if let Ok(s) = serde_json::to_string(&Value::Object(line)) {
            self.state.config.audit.write(&s);
        }
    }
}

#[allow(clippy::result_large_err)]
fn authorize(
    state: &State,
    headers: &HeaderMap,
    endpoint: Endpoint,
) -> Result<(String, bool, Option<Vec<String>>), Response> {
    let has_auth = headers.contains_key(header::AUTHORIZATION);
    let auth_header = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok());
    if let Some(client) = state.config.client(auth_header) {
        return Ok((client.name.clone(), client.admin, client.allowed_graphs.clone()));
    }
    if !has_auth && state.config.allow_anonymous {
        return Ok(("anonymous".to_string(), false, None));
    }

    state.metrics.record_err(endpoint, Reject::Unauthorized, std::time::Duration::ZERO);
    let audit = json!({
        "kind": "auth",
        "endpoint": endpoint.label(),
        "status": 401,
        "reason": "unauthorized",
    });
    state.config.audit.write(&audit.to_string());
    Err((
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"))],
        Json(ErrorResponse {
            error: "unauthorized".to_string(),
            detail: "valid Authorization: Bearer <token> header required".to_string(),
        }),
    )
        .into_response())
}

pub(super) fn resolve_graph_slot(
    state: &State,
    audit: &Audit<'_>,
    dataset: Option<&str>,
) -> Result<Arc<GraphSlot>, Failure> {
    let name = dataset.unwrap_or(&state.default_graph);
    if !audit.can_access_graph(name) {
        let detail = if dataset.is_some() {
            format!("client '{}' is not permitted to access dataset '{name}'", audit.client_name())
        } else {
            format!("client '{}' is not permitted to access the default dataset", audit.client_name())
        };
        return Err(Failure::new(StatusCode::FORBIDDEN, "forbidden", Reject::Forbidden, detail));
    }
    state
        .graph(name)
        .cloned()
        .ok_or_else(|| Failure::not_found("graph_not_found", format!("dataset '{name}' not found")))
}

fn resolve_profile(slot: &GraphSlot, snap: &Snapshot, requested: Option<&str>) -> Result<Profile, Failure> {
    QueryEngine::new(snap)
        .with_default_profile(&slot.config.default_profile)
        .resolve_profile(requested)
        .map_err(|e| Failure::bad_request(e.to_string()))
}

pub(super) fn validate_hops(hops: u8) -> Result<u8, Failure> {
    if hops == 0 || hops > MAX_HOPS_LIMIT {
        return Err(Failure::bad_request(format!("maxHops must be in 1..={MAX_HOPS_LIMIT}, got {hops}")));
    }
    Ok(hops)
}

pub(super) fn validate_cost_cap(cap: f64) -> Result<f64, Failure> {
    if !cap.is_finite() || cap <= 0.0 {
        return Err(Failure::bad_request(format!("costCap must be finite and > 0.0, got {cap}")));
    }
    Ok(cap)
}

fn acquire_client_slot(state: &State, client_name: &str) -> Result<ClientSlot, Failure> {
    if state.is_shutting_down() {
        return Err(Failure::shutting_down());
    }
    state.client_limits.try_acquire(client_name).map_err(|refusal| match refusal {
        SlotRefusal::ClientLimit => {
            Failure::busy("client_limit", Reject::ClientLimit, "client concurrency limit reached")
        }
        SlotRefusal::BatchLimit => {
            Failure::busy("batch_limit", Reject::ClientLimit, "shared batch concurrency limit reached")
        }
    })
}

enum SparseAttempt<T, C = ()> {
    Done(T),
    NeedsDense(C),
}

fn dense_disabled_failure() -> Failure {
    Failure::new(
        StatusCode::UNPROCESSABLE_ENTITY,
        "dense_disabled",
        Reject::BadRequest,
        "query exceeded sparse arena capacity and dense arenas are disabled (dense_permits = 0); narrow maxHops/costCap or increase sparse_max_cap/dense_permits",
    )
}

fn dense_budget_failure() -> Failure {
    Failure::new(
        StatusCode::UNPROCESSABLE_ENTITY,
        "dense_budget_exceeded",
        Reject::BadRequest,
        "query exceeded dense_arena_max_mb limit; narrow maxHops/costCap or increase dense_arena_max_mb",
    )
}

async fn acquire_sparse_arena(state: &State, timeout: Duration, node_count: usize) -> Result<Lease, Failure> {
    state.arenas.acquire_sparse(timeout, node_count).await.map_err(|err| match err {
        AcquireError::Timeout => {
            Failure::busy("queue_timeout", Reject::QueueTimeout, "timed out waiting for a free sparse search arena")
        }
        AcquireError::Closed => Failure::shutting_down(),
        AcquireError::DenseDisabled => dense_disabled_failure(),
    })
}

async fn acquire_dense_arena(state: &State, timeout: Duration, node_count: usize) -> Result<Lease, Failure> {
    state.arenas.acquire_dense(timeout, node_count).await.map_err(|err| match err {
        AcquireError::Timeout => {
            Failure::busy("queue_timeout", Reject::QueueTimeout, "timed out waiting for a free dense search arena")
        }
        AcquireError::Closed => Failure::shutting_down(),
        AcquireError::DenseDisabled => dense_disabled_failure(),
    })
}

/// Run a search query on the high-concurrency sparse pool first and transparently promote to a
/// bounded dense spill lease only if `spilled_blocked` triggers. The sparse lease is always
/// dropped *before* acquiring the dense lease so there is zero deadlock.
async fn run_with_sparse_or_dense<T, C, F1, F2>(
    state: &State,
    client_name: &str,
    node_count: usize,
    sparse_fn: F1,
    dense_fn: F2,
) -> Result<T, Failure>
where
    T: Send + 'static,
    C: Send + 'static,
    F1: FnOnce(Lease, Arc<AtomicBool>, Instant) -> Result<(SparseAttempt<T, C>, bool), Failure> + Send + 'static,
    F2: FnOnce(Lease, C, Arc<AtomicBool>, Instant) -> Result<(T, bool), Failure> + Send + 'static,
{
    let slot = Arc::new(acquire_client_slot(state, client_name)?);
    let overall_deadline = Instant::now() + state.config.request_timeout;

    let rem0 = overall_deadline.saturating_duration_since(Instant::now());
    if rem0.is_zero() {
        return Err(timeout_failure(state));
    }
    let sparse_lease = acquire_sparse_arena(state, state.config.queue_timeout.min(rem0), node_count).await?;
    let rem1 = overall_deadline.saturating_duration_since(Instant::now());
    if rem1.is_zero() {
        drop(sparse_lease);
        return Err(timeout_failure(state));
    }
    let s1 = Arc::clone(&slot);
    let attempt = run_blocking_cancellable_with_timeout(state, rem1, move |cancel, dl| {
        let _slot_guard = s1;
        sparse_fn(sparse_lease, cancel, dl)
    })
    .await?;

    match attempt {
        SparseAttempt::Done(val) => Ok(val),
        SparseAttempt::NeedsDense(ctx) => {
            // `sparse_lease` was owned by the Phase 1 blocking closure and is already released.
            let rem2 = overall_deadline.saturating_duration_since(Instant::now());
            if rem2.is_zero() {
                return Err(timeout_failure(state));
            }
            state.metrics.record_dense_spill();
            let dense_lease = acquire_dense_arena(state, state.config.queue_timeout.min(rem2), node_count).await?;
            let rem3 = overall_deadline.saturating_duration_since(Instant::now());
            if rem3.is_zero() {
                drop(dense_lease);
                return Err(timeout_failure(state));
            }
            let s2 = Arc::clone(&slot);
            run_blocking_cancellable_with_timeout(state, rem3, move |cancel, dl| {
                let _slot_guard = s2;
                dense_fn(dense_lease, ctx, cancel, dl)
            })
            .await
        }
    }
}

fn timeout_failure(state: &State) -> Failure {
    state.metrics.record_cancelled();
    Failure::new(
        StatusCode::GATEWAY_TIMEOUT,
        "request_timeout",
        Reject::RequestTimeout,
        format!("search exceeded request_timeout ({} ms) and was cancelled", state.config.request_timeout.as_millis()),
    )
}

/// Run a blocking search with both an atomic flag and an exact [`Instant`] deadline passed into
/// [`CancelToken`]. Guarantees cooperative cancellation inside the hot loop even when OS timer
/// granularity exceeds `request_timeout`.
async fn run_blocking_cancellable<T, F>(state: &State, task: F) -> Result<T, Failure>
where
    T: Send + 'static,
    F: FnOnce(Arc<AtomicBool>, Instant) -> Result<(T, bool), Failure> + Send + 'static,
{
    run_blocking_cancellable_with_timeout(state, state.config.request_timeout, task).await
}

async fn run_blocking_cancellable_with_timeout<T, F>(state: &State, timeout: Duration, task: F) -> Result<T, Failure>
where
    T: Send + 'static,
    F: FnOnce(Arc<AtomicBool>, Instant) -> Result<(T, bool), Failure> + Send + 'static,
{
    let cancel = Arc::new(AtomicBool::new(false));
    let deadline = Instant::now() + timeout;
    let c_worker = Arc::clone(&cancel);
    let handle = tokio::task::spawn_blocking(move || task(c_worker, deadline));
    match tokio::time::timeout(timeout, handle).await {
        Ok(Ok(Ok((val, cancelled)))) => {
            if cancelled || cancel.load(Ordering::Relaxed) {
                Err(timeout_failure(state))
            } else {
                Ok(val)
            }
        }
        Ok(Ok(Err(fail))) => Err(fail),
        Ok(Err(e)) => Err(Failure::internal("worker_panic", format!("search worker failed: {e}"))),
        Err(_) => {
            cancel.store(true, Ordering::Relaxed);
            Err(timeout_failure(state))
        }
    }
}

async fn explorer_ui() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, HeaderValue::from_static("text/html; charset=utf-8")),
            (
                header::CONTENT_SECURITY_POLICY,
                HeaderValue::from_static(
                    "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'",
                ),
            ),
            (header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff")),
            (header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY")),
        ],
        EXPLORER_HTML,
    )
}

async fn healthz() -> impl IntoResponse {
    Json(HealthResponse { status: "ok", version: rgraph_core::VERSION, git_sha: rgraph_core::GIT_SHA })
}

async fn readyz(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> impl IntoResponse {
    if state.is_shutting_down() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ErrorResponse { error: "shutting_down".to_string(), detail: "service is shutting down".to_string() }),
        )
            .into_response();
    }
    let has_auth = headers.contains_key(header::AUTHORIZATION);
    let auth_header = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok());
    let include_snapshot = if let Some(client) = state.config.client(auth_header) {
        client.allowed_graphs.as_deref().is_none_or(|list| list.iter().any(|g| g == &state.default_graph))
    } else {
        !has_auth && state.config.allow_anonymous
    };
    let snapshot = include_snapshot.then(|| SnapshotOut::from_loaded(&state.loaded()));
    Json(ReadyResponse { ready: true, version: rgraph_core::VERSION, snapshot }).into_response()
}

async fn metrics_handler(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> Response {
    let has_auth = headers.contains_key(header::AUTHORIZATION);
    let auth_header = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok());
    let allowed = state.config.client(auth_header).is_some() || (!has_auth && state.config.allow_anonymous);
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

async fn openapi_handler() -> impl IntoResponse {
    Json(openapi::spec())
}

fn is_mcp_origin_allowed(state: &State, headers: &HeaderMap) -> bool {
    let mut origins = headers.get_all(header::ORIGIN).iter();
    let Some(first) = origins.next() else {
        return true;
    };
    for origin in std::iter::once(first).chain(origins) {
        let Ok(origin_str) = origin.to_str() else {
            return false;
        };
        let ok = match state.config.cors_allow_origin.as_deref() {
            Some("*") => true,
            Some(allowed) => origin_str == allowed,
            None => false,
        };
        if !ok {
            return false;
        }
    }
    true
}

fn map_mcp_rpc_error(code: i64) -> (Reject, &'static str) {
    match code {
        -32700 => (Reject::BadRequest, "mcp_parse_error"),
        -32600 => (Reject::BadRequest, "mcp_invalid_request"),
        -32601 => (Reject::BadRequest, "mcp_method_not_found"),
        -32602 => (Reject::BadRequest, "mcp_invalid_params"),
        -32003 => (Reject::Forbidden, "mcp_forbidden"),
        -32004 => (Reject::NotFound, "mcp_not_found"),
        -32029 => (Reject::ClientLimit, "mcp_busy"),
        _ => (Reject::Internal, "mcp_internal_error"),
    }
}

async fn mcp_handler(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Mcp) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    if !is_mcp_origin_allowed(&state, &headers) {
        return audit.finish(Err(Failure::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            Reject::Forbidden,
            "Origin header is not permitted by cors_allow_origin for POST /mcp",
        )));
    }
    if state.is_shutting_down() {
        return audit.finish(Err(Failure::shutting_down()));
    }
    let body = match body {
        Ok(b) => b,
        Err(rej) => return audit.finish(Err(Failure::from_bytes(&rej))),
    };
    if body.len() > MAX_MCP_BODY_BYTES {
        return audit.finish(Err(Failure::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            Reject::PayloadTooLarge,
            format!("MCP request body exceeds {MAX_MCP_BODY_BYTES} byte limit"),
        )));
    }
    // Do not acquire ClientSlot before JSON-RPC parsing so notifications return 202 Accepted and
    // lightweight control methods (`initialize`, `ping`, `tools/list`, `graph_schema`) remain
    // responsive; search tool handlers inside `mcp.rs` acquire `ClientSlot` when `slot_held == false`.
    let ctx = McpContext {
        client_name: audit.client_name().to_string(),
        allowed_graphs: audit.allowed_graphs().map(<[String]>::to_vec),
        limits: McpLimits::default(),
        slot_held: false,
    };
    let (maybe_payload, meta) = mcp::handle_jsonrpc_bytes_with_meta(&state, &ctx, &body).await;
    if let Some(m) = meta.method {
        audit.set("mcpMethod", Value::String(m));
    }
    if let Some(t) = meta.tool {
        audit.set("mcpTool", Value::String(t));
    }
    if let Some(ds) = meta.dataset {
        audit.set("dataset", Value::String(ds));
    }
    if let Some(code) = meta.rpc_error_code {
        audit.set("mcpError", json!(code));
    }
    if meta.tool_error {
        audit.set("mcpToolError", Value::Bool(true));
    }
    let resp = match maybe_payload {
        Some(payload) => Json(payload).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    };
    let metric_err = meta.rpc_error_code.map(map_mcp_rpc_error);
    audit.finish_with_outcome(resp, metric_err)
}

async fn graphs_catalog(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> Response {
    let audit = match Audit::begin(&state, &headers, Endpoint::Graphs) {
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

async fn schema_handler(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> Response {
    schema_handler_impl(state, headers, None).await
}

async fn schema_handler_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
) -> Response {
    schema_handler_impl(state, headers, Some(dataset)).await
}

async fn schema_handler_impl(state: Arc<State>, headers: HeaderMap, dataset: Option<String>) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Schema) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        let loaded = graph_slot.loaded();
        let out = SchemaResponse::from_schema(&loaded.snapshot.schema);
        Ok(Json(out).into_response())
    }
    .await;
    audit.finish(res)
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn query_param(raw: Option<&str>, key: &str) -> Option<String> {
    let raw = raw?;
    for pair in raw.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && k == key
        {
            return Some(percent_decode(v));
        }
    }
    None
}

async fn node_get_query(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Response {
    node_get_query_impl(state, headers, None, raw_query).await
}

async fn node_get_query_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    RawQuery(raw_query): RawQuery,
) -> Response {
    node_get_query_impl(state, headers, Some(dataset), raw_query).await
}

async fn node_get_query_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    raw_query: Option<String>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::NodeGet) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        let node_ref = query_param(raw_query.as_deref(), "ref")
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| Failure::bad_request("missing required query parameter 'ref'"))?;
        let slot = acquire_client_slot(&state, audit.client_name())?;
        let (loaded, delta) = graph_slot.loaded_with_delta();
        let snap = Arc::clone(&loaded.snapshot);
        let include_attrs = query_param(raw_query.as_deref(), "includeAttrs")
            .is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1");
        let out = run_blocking_cancellable(&state, move |_cancel, _dl| {
            let id = snap
                .resolve_ref(&node_ref)
                .ok_or_else(|| Failure::not_found("node_not_found", format!("node '{node_ref}' not found")))?;
            let out = NodeOut::from_snapshot_with_delta(&snap, Some(&delta), id, include_attrs);
            drop(slot);
            Ok((out, false))
        })
        .await?;
        Ok(Json(out).into_response())
    }
    .await;
    audit.finish(res)
}

async fn nodes_search(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Response {
    nodes_search_impl(state, headers, None, raw_query).await
}

async fn nodes_search_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    RawQuery(raw_query): RawQuery,
) -> Response {
    nodes_search_impl(state, headers, Some(dataset), raw_query).await
}

async fn nodes_search_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    raw_query: Option<String>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::NodeSearch) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        let q = query_param(raw_query.as_deref(), "q").unwrap_or_default();
        let label_name = query_param(raw_query.as_deref(), "label").filter(|s| !s.trim().is_empty());
        let limit = match query_param(raw_query.as_deref(), "limit") {
            Some(v) => {
                v.parse::<usize>().map_err(|_| Failure::bad_request(format!("invalid limit '{v}'")))?.clamp(1, 200)
            }
            None => 20,
        };
        let sort_degree = match query_param(raw_query.as_deref(), "sort").as_deref() {
            None | Some("" | "relevance") => false,
            Some("degree") => true,
            Some(other) => {
                return Err(Failure::bad_request(format!("invalid sort '{other}' (expected 'relevance' or 'degree')")));
            }
        };
        let include_attrs = query_param(raw_query.as_deref(), "includeAttrs")
            .is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1");

        let (loaded, delta) = graph_slot.loaded_with_delta();
        let snap = Arc::clone(&loaded.snapshot);
        let label_filter = match label_name.as_deref() {
            Some(name) => Some(
                snap.schema
                    .label_by_name(name)
                    .ok_or_else(|| Failure::bad_request(format!("unknown label '{name}'")))?,
            ),
            None => None,
        };

        let slot = acquire_client_slot(&state, audit.client_name())?;
        let t0 = Instant::now();
        let resp = run_blocking_cancellable(&state, move |cancel, deadline| {
            let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
            let ids = if q.trim().is_empty() {
                snap.top_degree_nodes_with_cancel(label_filter, limit, token)
            } else if sort_degree {
                snap.search_nodes_by_degree(&q, label_filter, limit, token)
            } else {
                snap.search_nodes(&q, label_filter, limit, token)
            };
            let cancelled = token.is_cancelled();
            let nodes: Vec<NodeOut> = if cancelled {
                Vec::new()
            } else {
                ids.into_iter()
                    .map(|id| NodeOut::from_snapshot_with_delta(&snap, Some(&delta), id, include_attrs))
                    .collect()
            };
            let count = nodes.len();
            drop(slot);
            Ok((NodeSearchResponse { nodes, count, elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0 }, cancelled))
        })
        .await?;
        Ok(Json(resp).into_response())
    }
    .await;
    audit.finish(res)
}

async fn node_get(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(node_ref): AxumPath<String>,
    RawQuery(raw_query): RawQuery,
) -> Response {
    node_get_impl(state, headers, None, node_ref, raw_query).await
}

async fn node_get_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath((dataset, node_ref)): AxumPath<(String, String)>,
    RawQuery(raw_query): RawQuery,
) -> Response {
    node_get_impl(state, headers, Some(dataset), node_ref, raw_query).await
}

async fn node_get_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    node_ref: String,
    raw_query: Option<String>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::NodeGet) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        let slot = acquire_client_slot(&state, audit.client_name())?;
        let (loaded, delta) = graph_slot.loaded_with_delta();
        let snap = Arc::clone(&loaded.snapshot);
        let include_attrs = query_param(raw_query.as_deref(), "includeAttrs")
            .is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1");
        let out = run_blocking_cancellable(&state, move |_cancel, _dl| {
            let id = snap
                .resolve_ref(&node_ref)
                .ok_or_else(|| Failure::not_found("node_not_found", format!("node '{node_ref}' not found")))?;
            let out = NodeOut::from_snapshot_with_delta(&snap, Some(&delta), id, include_attrs);
            drop(slot);
            Ok((out, false))
        })
        .await?;
        Ok(Json(out).into_response())
    }
    .await;
    audit.finish(res)
}

async fn components_handler(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Response {
    components_handler_impl(state, headers, None, raw_query).await
}

async fn components_handler_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    RawQuery(raw_query): RawQuery,
) -> Response {
    components_handler_impl(state, headers, Some(dataset), raw_query).await
}

#[allow(clippy::too_many_lines)]
async fn components_handler_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    raw_query: Option<String>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Components) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        let top = match query_param(raw_query.as_deref(), "top") {
            Some(v) => {
                v.parse::<usize>().map_err(|_| Failure::bad_request(format!("invalid top '{v}'")))?.clamp(1, 100)
            }
            None => 10,
        };
        let (loaded, delta, snap_gen) = graph_slot.loaded_with_delta_and_gen();
        let snap = Arc::clone(&loaded.snapshot);
        let profile_name = query_param(raw_query.as_deref(), "profile");
        let profile = resolve_profile(&graph_slot, &snap, profile_name.as_deref())?;
        let et_list: Option<Vec<String>> = query_param(raw_query.as_deref(), "edgeTypes")
            .map(|csv| csv.split(',').map(str::trim).filter(|s| !s.is_empty()).map(ToString::to_string).collect());
        let et_override = parse_edge_types(&snap.schema, et_list.as_deref()).map_err(Failure::bad_request)?;
        audit.set("profile", Value::String(profile.name.clone()));
        let slot = acquire_client_slot(&state, audit.client_name())?;
        let allowed_types = et_override.unwrap_or(profile.allowed_types) & snap.schema.all_edge_types_mask();
        let cache_key = (snap_gen, allowed_types);
        let t0 = Instant::now();
        let deadline = t0 + state.config.request_timeout;

        let entry = if let Some(hit) = graph_slot.get_cached_components(cache_key) {
            hit
        } else {
            let wait_budget = deadline.saturating_duration_since(Instant::now());
            let compute_guard =
                tokio::time::timeout(wait_budget, Arc::clone(&graph_slot.components_compute_lock).lock_owned())
                    .await
                    .map_err(|_| timeout_failure(&state))?;
            if let Some(hit) = graph_slot.get_cached_components(cache_key) {
                drop(compute_guard);
                hit
            } else {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    drop(compute_guard);
                    return Err(timeout_failure(&state));
                }
                let node_count = snap.graph.node_count();
                let comp_bytes = if node_count < (1usize << 31) {
                    node_count.saturating_mul(4)
                } else {
                    node_count.saturating_mul(8)
                };
                let mem_guard = state.try_reserve_components_mem(comp_bytes).map_err(|detail| {
                    Failure::new(StatusCode::INSUFFICIENT_STORAGE, "out_of_memory", Reject::Internal, detail)
                })?;
                let snap_for_work = Arc::clone(&snap);
                let delta_for_work = Arc::clone(&delta);
                let slot_for_cache = Arc::clone(&graph_slot);
                let profile_for_work = profile.clone();
                run_blocking_cancellable_with_timeout(&state, remaining, move |cancel, dl| {
                    // Hold `compute_guard` and global `mem_guard` inside the blocking task until
                    // the `4 * N` DSU summary completes and frees its working buffer.
                    let _guard = compute_guard;
                    let _mem_guard = mem_guard;
                    let view = snap_for_work
                        .graph
                        .view_for(&profile_for_work)
                        .with_allowed_types(allowed_types)
                        .with_delta(&delta_for_work);
                    let token = CancelToken::from_flag(&cancel).with_deadline(dl);
                    let Some(summary) = components::compute_summary_view(view, 100, token) else {
                        return Ok((None, true));
                    };
                    let entry = Arc::new(ComponentsCacheEntry {
                        component_count: summary.count,
                        isolated: summary.isolated,
                        top_roots: summary.largest,
                    });
                    slot_for_cache.put_cached_components(cache_key, Arc::clone(&entry));
                    Ok((Some(entry), false))
                })
                .await?
                .ok_or_else(|| timeout_failure(&state))?
            }
        };

        let entry_for_hydrate = Arc::clone(&entry);
        let snap_for_hydrate = Arc::clone(&snap);
        let largest: Vec<ComponentOut> = tokio::task::spawn_blocking(move || {
            let out = entry_for_hydrate
                .top_roots
                .iter()
                .take(top)
                .map(|&(root, size)| ComponentOut {
                    root: NodeOut::from_snapshot(&snap_for_hydrate, root, false),
                    size,
                })
                .collect();
            drop(slot);
            out
        })
        .await
        .map_err(|e| Failure::internal("worker_panic", format!("components hydration worker failed: {e}")))?;
        let resp = ComponentsResponse {
            component_count: entry.component_count,
            isolated: entry.isolated,
            largest,
            elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
        };
        Ok(Json(resp).into_response())
    }
    .await;
    audit.finish(res)
}

type DensePairCtx = (rgraph_core::graph::NodeId, rgraph_core::graph::NodeId, bool, Option<Potential>);

struct PairRunOutcome {
    path: Option<Path>,
    settled: u64,
    relaxed: u64,
    cancelled: bool,
    spilled: bool,
    dense_ctx: DensePairCtx,
}

fn run_pair_with_view<F: HopFilter>(
    lease: &mut Lease,
    view: View<'_, F>,
    src: rgraph_core::graph::NodeId,
    dst: rgraph_core::graph::NodeId,
    cost_cap: f64,
    max_hops: u8,
    token: CancelToken<'_>,
) -> PairRunOutcome {
    let flipped = view.is_reversible() && view.degree(src) > view.degree(dst);
    let (s_node, t_node) = if flipped { (dst, src) } else { (src, dst) };
    let pot = if max_hops > 1 {
        Potential::build_with_cancel(view, &[t_node], cost_cap * 0.5, 65_536, 500_000, token)
    } else {
        None
    };
    let pot_settled = pot.as_ref().map_or(0, |p| p.settled);
    let pot_relaxed = pot.as_ref().map_or(0, |p| p.relaxed);
    let st = lease.run_to_with_cancel(view, s_node, t_node, cost_cap, max_hops, Mask::default(), pot.as_ref(), token);
    let cancelled = st.cancelled || token.is_cancelled();
    if !cancelled && st.spilled_blocked {
        return PairRunOutcome {
            path: None,
            settled: st.settled + pot_settled,
            relaxed: st.relaxed + pot_relaxed,
            cancelled: false,
            spilled: true,
            dense_ctx: (s_node, t_node, flipped, pot),
        };
    }
    let path = if cancelled { None } else { lease.path(view, t_node).map(|p| if flipped { p.reversed() } else { p }) };
    PairRunOutcome {
        path,
        settled: st.settled + pot_settled,
        relaxed: st.relaxed + pot_relaxed,
        cancelled,
        spilled: false,
        dense_ctx: (s_node, t_node, flipped, pot),
    }
}

async fn pair(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<PairRequest>, JsonRejection>,
) -> Response {
    pair_impl(state, headers, None, body).await
}

async fn pair_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<PairRequest>, JsonRejection>,
) -> Response {
    pair_impl(state, headers, Some(dataset), body).await
}

#[allow(clippy::too_many_lines)]
async fn pair_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<PairRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Pair) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        let Json(req) = body.map_err(|r| Failure::from_json(&r))?;
        let (loaded, delta) = graph_slot.loaded_with_delta();
        let snap = Arc::clone(&loaded.snapshot);
        let profile = resolve_profile(&graph_slot, &snap, req.profile.as_deref())?;
        let dir_override = parse_direction(req.direction.as_deref()).map_err(Failure::bad_request)?;
        let et_override = parse_edge_types(&snap.schema, req.edge_types.as_deref()).map_err(Failure::bad_request)?;
        let label_mask = parse_label_filter(&snap.schema, req.allowed_labels.as_deref(), req.exclude_labels.as_deref())
            .map_err(Failure::bad_request)?;
        let pred = parse_edge_predicate_with_named(
            req.min_ts,
            req.max_ts,
            req.min_amount,
            req.max_amount,
            req.named_predicates.as_deref(),
        )
        .map_err(Failure::bad_request)?;
        let temporal_bounds = parse_temporal(req.temporal.as_ref()).map_err(Failure::bad_request)?;
        let hop_template = parse_hop_template(&snap.schema, req.hop_template.as_deref(), MAX_HOPS_LIMIT as usize)
            .map_err(Failure::bad_request)?;
        let max_hops = validate_hops(req.max_hops.unwrap_or(profile.max_hops))?;
        let cost_cap = validate_cost_cap(req.cost_cap.unwrap_or(profile.default_cost_cap))?;

        audit.set("profile", Value::String(profile.name.clone()));
        let node_count = snap.graph.node_count();
        let include_attrs = req.include_attrs;
        let hub_override = req.hub_degree;
        let src_ref = req.source;
        let dst_ref = req.target;

        let accel = {
            let named_b = pred.borrowed_named();
            let ep = pred.as_edge_predicate(&named_b);
            select_accelerator(
                &loaded,
                &delta,
                &profile,
                dir_override,
                hub_override,
                et_override,
                label_mask,
                &ep,
                temporal_bounds,
                hop_template.as_ref(),
            )
        };

        let t0 = Instant::now();
        let (path_out, settled, relaxed) = if let Some(accel) = accel {
            let slot = acquire_client_slot(&state, audit.client_name())?;
            let mut scratch = state.lease_accel_scratch();
            run_blocking_cancellable(&state, move |cancel, deadline| {
                let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
                let src = snap
                    .resolve_ref(&src_ref)
                    .ok_or_else(|| Failure::not_found("node_not_found", format!("source '{src_ref}' not found")))?;
                let dst = snap
                    .resolve_ref(&dst_ref)
                    .ok_or_else(|| Failure::not_found("node_not_found", format!("target '{dst_ref}' not found")))?;
                let (path, st) = accel.pair_with_cancel(&snap.graph, &mut scratch, src, dst, cost_cap, max_hops, token);
                let cancelled = st.cancelled || token.is_cancelled();
                let out = if cancelled {
                    None
                } else {
                    path.map(|p| PathOut::from_path_with_delta(&snap, Some(&delta), &p, include_attrs))
                };
                drop(scratch);
                drop(slot);
                Ok(((out, st.settled, st.relaxed), cancelled))
            })
            .await?
        } else if temporal_bounds.is_active() || hop_template.is_some() {
            let slot = acquire_client_slot(&state, audit.client_name())?;
            let spec = QuerySpec {
                profile: Some(profile.name.clone()),
                direction: dir_override,
                max_hops: Some(max_hops),
                cost_cap: Some(cost_cap),
                hub_threshold: hub_override,
                allowed_types: et_override,
                label_mask,
                min_ts: pred.min_ts,
                max_ts: pred.max_ts,
                min_amount: pred.min_amount,
                max_amount: pred.max_amount,
                named_predicates: pred.named,
                temporal: Some(temporal_bounds),
                hop_template_stages: req.hop_template.filter(|s| !s.is_empty()).map(|stages| {
                    stages
                        .into_iter()
                        .map(|s| rgraph_core::engine::HopStageSpec {
                            edge_types: s.edge_types.filter(|v| !v.is_empty()),
                            target_labels: s.target_labels.filter(|v| !v.is_empty()),
                        })
                        .collect()
                }),
                max_template_stages: Some(MAX_HOPS_LIMIT as usize),
                ..QuerySpec::default()
            };
            run_blocking_cancellable(&state, move |cancel, deadline| {
                let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
                let src = snap
                    .resolve_ref(&src_ref)
                    .ok_or_else(|| Failure::not_found("node_not_found", format!("source '{src_ref}' not found")))?;
                let dst = snap
                    .resolve_ref(&dst_ref)
                    .ok_or_else(|| Failure::not_found("node_not_found", format!("target '{dst_ref}' not found")))?;
                let engine = QueryEngine::new(&snap).with_delta(&delta);
                let mut sc = rgraph_core::search::Searcher::new(0);
                let (path, st) =
                    engine.pair(&mut sc, src, dst, &spec, token).map_err(|e| Failure::bad_request(e.to_string()))?;
                let cancelled = st.cancelled || token.is_cancelled();
                let out = if cancelled {
                    None
                } else {
                    path.map(|p| PathOut::from_path_with_delta(&snap, Some(&delta), &p, include_attrs))
                };
                drop(slot);
                Ok(((out, st.settled, st.relaxed), cancelled))
            })
            .await?
        } else {
            let snap2 = Arc::clone(&snap);
            let delta2 = Arc::clone(&delta);
            let profile2 = profile.clone();
            let pred2 = pred.clone();
            run_with_sparse_or_dense(
                &state,
                audit.client_name(),
                node_count,
                move |mut lease, cancel, deadline| {
                    let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
                    let src = snap
                        .resolve_ref(&src_ref)
                        .ok_or_else(|| Failure::not_found("node_not_found", format!("source '{src_ref}' not found")))?;
                    let dst = snap
                        .resolve_ref(&dst_ref)
                        .ok_or_else(|| Failure::not_found("node_not_found", format!("target '{dst_ref}' not found")))?;
                    if src == dst {
                        let p = Path { nodes: vec![src], hops: Vec::new(), cost: 0.0 };
                        let out = PathOut::from_path_with_delta(&snap, Some(&delta), &p, include_attrs);
                        return Ok((SparseAttempt::Done((Some(out), 1, 0)), false));
                    }

                    let rules = snap.profile_rules(&profile);
                    let view = build_resolved_view(
                        &snap,
                        &delta,
                        &profile,
                        &rules,
                        dir_override,
                        hub_override,
                        et_override,
                        label_mask,
                    );
                    let outcome = if pred.is_empty() {
                        run_pair_with_view(&mut lease, view, src, dst, cost_cap, max_hops, token)
                    } else {
                        let named_b = pred.borrowed_named();
                        let ep = pred.as_edge_predicate(&named_b);
                        run_pair_with_view(&mut lease, view.with_filter(ep), src, dst, cost_cap, max_hops, token)
                    };
                    if outcome.spilled {
                        return Ok((SparseAttempt::NeedsDense(outcome.dense_ctx), false));
                    }
                    let p = outcome
                        .path
                        .map(|path| PathOut::from_path_with_delta(&snap, Some(&delta), &path, include_attrs));
                    Ok((SparseAttempt::Done((p, outcome.settled, outcome.relaxed)), outcome.cancelled))
                },
                move |mut lease, (s_node, t_node, flipped, pot), cancel, deadline| {
                    let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
                    let rules = snap2.profile_rules(&profile2);
                    let view = build_resolved_view(
                        &snap2,
                        &delta2,
                        &profile2,
                        &rules,
                        dir_override,
                        hub_override,
                        et_override,
                        label_mask,
                    );
                    let pot_settled = pot.as_ref().map_or(0, |p| p.settled);
                    let pot_relaxed = pot.as_ref().map_or(0, |p| p.relaxed);
                    let (st, path) = if pred2.is_empty() {
                        let st = lease.run_to_with_cancel(
                            view,
                            s_node,
                            t_node,
                            cost_cap,
                            max_hops,
                            Mask::default(),
                            pot.as_ref(),
                            token,
                        );
                        let p = if st.cancelled || token.is_cancelled() { None } else { lease.path(view, t_node) };
                        (st, p)
                    } else {
                        let named_b = pred2.borrowed_named();
                        let ep = pred2.as_edge_predicate(&named_b);
                        let fview = view.with_filter(ep);
                        let st = lease.run_to_with_cancel(
                            fview,
                            s_node,
                            t_node,
                            cost_cap,
                            max_hops,
                            Mask::default(),
                            pot.as_ref(),
                            token,
                        );
                        let p = if st.cancelled || token.is_cancelled() { None } else { lease.path(fview, t_node) };
                        (st, p)
                    };
                    let cancelled = st.cancelled || token.is_cancelled();
                    if !cancelled && st.spilled_blocked {
                        return Err(dense_budget_failure());
                    }
                    let p = path.map(|path| {
                        let oriented = if flipped { path.reversed() } else { path };
                        PathOut::from_path_with_delta(&snap2, Some(&delta2), &oriented, include_attrs)
                    });
                    Ok(((p, st.settled + pot_settled, st.relaxed + pot_relaxed), cancelled))
                },
            )
            .await?
        };

        Ok(Json(PairResponse {
            found: path_out.is_some(),
            path: path_out,
            stats: StatsOut { settled, relaxed, elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0 },
        })
        .into_response())
    }
    .await;
    audit.finish(res)
}

async fn yens(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<YensRequest>, JsonRejection>,
) -> Response {
    yens_impl(state, headers, None, body).await
}

async fn yens_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<YensRequest>, JsonRejection>,
) -> Response {
    yens_impl(state, headers, Some(dataset), body).await
}

#[allow(clippy::too_many_lines)]
async fn yens_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<YensRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Yens) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        let Json(req) = body.map_err(|r| Failure::from_json(&r))?;
        let k = req.k.unwrap_or(5);
        if k == 0 || k > MAX_YENS_K {
            return Err(Failure::bad_request(format!("k must be in 1..={MAX_YENS_K}, got {k}")));
        }
        let max_candidates = req.max_candidates.unwrap_or((k * 10).clamp(30, MAX_YENS_CANDIDATES));
        if max_candidates == 0 || max_candidates > MAX_YENS_CANDIDATES {
            return Err(Failure::bad_request(format!(
                "maxCandidates must be in 1..={MAX_YENS_CANDIDATES}, got {max_candidates}"
            )));
        }

        let (loaded, delta) = graph_slot.loaded_with_delta();
        let snap = Arc::clone(&loaded.snapshot);
        let profile = resolve_profile(&graph_slot, &snap, req.profile.as_deref())?;
        let dir_override = parse_direction(req.direction.as_deref()).map_err(Failure::bad_request)?;
        let et_override = parse_edge_types(&snap.schema, req.edge_types.as_deref()).map_err(Failure::bad_request)?;
        let label_mask = parse_label_filter(&snap.schema, req.allowed_labels.as_deref(), req.exclude_labels.as_deref())
            .map_err(Failure::bad_request)?;
        let pred = parse_edge_predicate_with_named(
            req.min_ts,
            req.max_ts,
            req.min_amount,
            req.max_amount,
            req.named_predicates.as_deref(),
        )
        .map_err(Failure::bad_request)?;
        let temporal_bounds = parse_temporal(req.temporal.as_ref()).map_err(Failure::bad_request)?;
        let hop_template = parse_hop_template(&snap.schema, req.hop_template.as_deref(), MAX_HOPS_LIMIT as usize)
            .map_err(Failure::bad_request)?;
        let max_hops = validate_hops(req.max_hops.unwrap_or(profile.max_hops))?;
        let cost_cap = validate_cost_cap(req.cost_cap.unwrap_or(profile.default_cost_cap))?;

        audit.set("profile", Value::String(profile.name.clone()));
        audit.set("k", Value::from(k));
        let node_count = snap.graph.node_count();
        let include_attrs = req.include_attrs;
        let hub_override = req.hub_degree;
        let src_ref = req.source;
        let dst_ref = req.target;

        let yens_spec = QuerySpec {
            profile: Some(profile.name.clone()),
            direction: dir_override,
            max_hops: Some(max_hops),
            cost_cap: Some(cost_cap),
            max_candidates: Some(max_candidates),
            hub_threshold: hub_override,
            allowed_types: et_override,
            label_mask,
            min_ts: pred.min_ts,
            max_ts: pred.max_ts,
            min_amount: pred.min_amount,
            max_amount: pred.max_amount,
            named_predicates: pred.named,
            temporal: Some(temporal_bounds),
            hop_template_stages: req.hop_template.filter(|s| !s.is_empty()).map(|stages| {
                stages
                    .into_iter()
                    .map(|s| rgraph_core::engine::HopStageSpec {
                        edge_types: s.edge_types.filter(|v| !v.is_empty()),
                        target_labels: s.target_labels.filter(|v| !v.is_empty()),
                    })
                    .collect()
            }),
            max_template_stages: Some(MAX_HOPS_LIMIT as usize),
            ..QuerySpec::default()
        };

        let t0 = Instant::now();
        let (paths, yen_stats) = if temporal_bounds.is_active() || hop_template.is_some() {
            let slot = acquire_client_slot(&state, audit.client_name())?;
            run_blocking_cancellable(&state, move |cancel, deadline| {
                let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
                let src = snap
                    .resolve_ref(&src_ref)
                    .ok_or_else(|| Failure::not_found("node_not_found", format!("source '{src_ref}' not found")))?;
                let dst = snap
                    .resolve_ref(&dst_ref)
                    .ok_or_else(|| Failure::not_found("node_not_found", format!("target '{dst_ref}' not found")))?;
                let engine = QueryEngine::new(&snap).with_delta(&delta);
                let mut sc = rgraph_core::search::Searcher::new(0);
                let (ranked, ystats) = engine
                    .yens(&mut sc, src, dst, k, &yens_spec, token)
                    .map_err(|e| Failure::bad_request(e.to_string()))?;
                let cancelled = ystats.cancelled || token.is_cancelled();
                let outs: Vec<PathOut> = if cancelled {
                    Vec::new()
                } else {
                    ranked
                        .iter()
                        .map(|r| PathOut::from_path_with_delta(&snap, Some(&delta), &r.path, include_attrs))
                        .collect()
                };
                drop(slot);
                Ok(((outs, ystats), cancelled))
            })
            .await?
        } else {
            let snap2 = Arc::clone(&snap);
            let delta2 = Arc::clone(&delta);
            let yens_spec2 = yens_spec.clone();
            run_with_sparse_or_dense(
                &state,
                audit.client_name(),
                node_count,
                move |mut lease, cancel, deadline| {
                    let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
                    let src = snap
                        .resolve_ref(&src_ref)
                        .ok_or_else(|| Failure::not_found("node_not_found", format!("source '{src_ref}' not found")))?;
                    let dst = snap
                        .resolve_ref(&dst_ref)
                        .ok_or_else(|| Failure::not_found("node_not_found", format!("target '{dst_ref}' not found")))?;

                    let engine = QueryEngine::new(&snap).with_delta(&delta);
                    let (ranked, ystats) = engine
                        .yens(&mut lease, src, dst, k, &yens_spec, token)
                        .map_err(|e| Failure::bad_request(e.to_string()))?;
                    let cancelled = ystats.cancelled || token.is_cancelled();
                    if !cancelled && ystats.spilled_blocked {
                        return Ok((SparseAttempt::NeedsDense((src, dst)), false));
                    }
                    let outs: Vec<PathOut> = if cancelled {
                        Vec::new()
                    } else {
                        ranked
                            .iter()
                            .map(|r| PathOut::from_path_with_delta(&snap, Some(&delta), &r.path, include_attrs))
                            .collect()
                    };
                    Ok((SparseAttempt::Done((outs, ystats)), cancelled))
                },
                move |mut lease, (src, dst), cancel, deadline| {
                    let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
                    let engine = QueryEngine::new(&snap2).with_delta(&delta2);
                    let (ranked, ystats) = engine
                        .yens(&mut lease, src, dst, k, &yens_spec2, token)
                        .map_err(|e| Failure::bad_request(e.to_string()))?;
                    let cancelled = ystats.cancelled || token.is_cancelled();
                    if !cancelled && ystats.spilled_blocked {
                        return Err(dense_budget_failure());
                    }
                    let outs: Vec<PathOut> = if cancelled {
                        Vec::new()
                    } else {
                        ranked
                            .iter()
                            .map(|r| PathOut::from_path_with_delta(&snap2, Some(&delta2), &r.path, include_attrs))
                            .collect()
                    };
                    Ok(((outs, ystats), cancelled))
                },
            )
            .await?
        };

        Ok(Json(YensResponse {
            paths,
            spur_searches: yen_stats.spur_searches,
            budget_exhausted: yen_stats.budget_exhausted,
            stats: StatsOut {
                settled: yen_stats.settled,
                relaxed: yen_stats.relaxed,
                elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
            },
        })
        .into_response())
    }
    .await;
    audit.finish(res)
}

async fn shortest(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<EnumerateRequest>, JsonRejection>,
) -> Response {
    enumerate_endpoint(state, headers, None, body, true, Endpoint::Shortest).await
}

async fn shortest_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<EnumerateRequest>, JsonRejection>,
) -> Response {
    enumerate_endpoint(state, headers, Some(dataset), body, true, Endpoint::Shortest).await
}

async fn pattern(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<EnumerateRequest>, JsonRejection>,
) -> Response {
    enumerate_endpoint(state, headers, None, body, false, Endpoint::Pattern).await
}

async fn pattern_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<EnumerateRequest>, JsonRejection>,
) -> Response {
    enumerate_endpoint(state, headers, Some(dataset), body, false, Endpoint::Pattern).await
}

async fn enumerate_endpoint(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<EnumerateRequest>, JsonRejection>,
    shortest_only: bool,
    endpoint: Endpoint,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, endpoint) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        let Json(req) = body.map_err(|r| Failure::from_json(&r))?;
        let limit = req.limit.unwrap_or(50);
        if limit == 0 || limit > MAX_ENUMERATE_PATHS {
            return Err(Failure::bad_request(format!("limit must be in 1..={MAX_ENUMERATE_PATHS}, got {limit}")));
        }

        let (loaded, delta) = graph_slot.loaded_with_delta();
        let snap = Arc::clone(&loaded.snapshot);
        let profile = resolve_profile(&graph_slot, &snap, req.profile.as_deref())?;
        let dir_override = parse_direction(req.direction.as_deref()).map_err(Failure::bad_request)?;
        let et_override = parse_edge_types(&snap.schema, req.edge_types.as_deref()).map_err(Failure::bad_request)?;
        let label_mask = parse_label_filter(&snap.schema, req.allowed_labels.as_deref(), req.exclude_labels.as_deref())
            .map_err(Failure::bad_request)?;
        let pred = parse_edge_predicate_with_named(
            req.min_ts,
            req.max_ts,
            req.min_amount,
            req.max_amount,
            req.named_predicates.as_deref(),
        )
        .map_err(Failure::bad_request)?;
        let min_hops = req.min_hops.unwrap_or(1);
        let max_hops = validate_hops(req.max_hops.unwrap_or(profile.max_hops.min(6)))?;
        if min_hops == 0 {
            return Err(Failure::bad_request("minHops must be >= 1"));
        }
        if min_hops > max_hops {
            return Err(Failure::bad_request(format!("minHops ({min_hops}) exceeds maxHops ({max_hops})")));
        }

        let budget = match req.budget {
            Some(b) if b > MAX_ENUMERATE_BUDGET => {
                return Err(Failure::bad_request(format!("budget must be <= {MAX_ENUMERATE_BUDGET}, got {b}")));
            }
            Some(b) => b,
            None => 0,
        };

        audit.set("profile", Value::String(profile.name.clone()));
        let slot = acquire_client_slot(&state, audit.client_name())?;
        let include_attrs = req.include_attrs;
        let hub_override = req.hub_degree;
        let src_ref = req.source;
        let dst_ref = req.target;

        let enum_spec = QuerySpec {
            profile: Some(profile.name.clone()),
            direction: dir_override,
            min_hops: Some(min_hops),
            max_hops: Some(max_hops),
            limit: Some(limit),
            budget: Some(budget),
            hub_threshold: hub_override,
            allowed_types: et_override,
            label_mask,
            min_ts: pred.min_ts,
            max_ts: pred.max_ts,
            min_amount: pred.min_amount,
            max_amount: pred.max_amount,
            named_predicates: pred.named,
            ..QuerySpec::default()
        };

        let t0 = Instant::now();
        let (paths, truncated, relaxed) = run_blocking_cancellable(&state, move |cancel, deadline| {
            let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
            let src = snap
                .resolve_ref(&src_ref)
                .ok_or_else(|| Failure::not_found("node_not_found", format!("source '{src_ref}' not found")))?;
            let dst = snap
                .resolve_ref(&dst_ref)
                .ok_or_else(|| Failure::not_found("node_not_found", format!("target '{dst_ref}' not found")))?;

            let engine = QueryEngine::new(&snap).with_delta(&delta);
            let out = engine
                .enumerate(src, dst, shortest_only, &enum_spec, token)
                .map_err(|e| Failure::bad_request(e.to_string()))?;
            let cancelled = out.cancelled || token.is_cancelled();
            let outs: Vec<PathOut> = if cancelled {
                Vec::new()
            } else {
                out.paths.iter().map(|p| PathOut::from_path_with_delta(&snap, Some(&delta), p, include_attrs)).collect()
            };
            drop(slot);
            Ok(((outs, out.truncated, out.relaxed), cancelled))
        })
        .await?;

        Ok(Json(EnumerateResponse {
            paths,
            truncated,
            stats: StatsOut { settled: 0, relaxed, elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0 },
        })
        .into_response())
    }
    .await;
    audit.finish(res)
}

async fn expand_handler(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<ExpandRequest>, JsonRejection>,
) -> Response {
    expand_handler_impl(state, headers, None, body).await
}

async fn expand_handler_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<ExpandRequest>, JsonRejection>,
) -> Response {
    expand_handler_impl(state, headers, Some(dataset), body).await
}

async fn expand_handler_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<ExpandRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Expand) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        let Json(req) = body.map_err(|r| Failure::from_json(&r))?;
        let depth = req.depth.unwrap_or(2);
        if depth == 0 || depth > 8 {
            return Err(Failure::bad_request(format!("depth must be in 1..=8, got {depth}")));
        }
        let limit = req.limit.unwrap_or(200);
        if limit == 0 || limit > MAX_EXPAND_NODES {
            return Err(Failure::bad_request(format!("limit must be in 1..={MAX_EXPAND_NODES}, got {limit}")));
        }

        let (loaded, delta) = graph_slot.loaded_with_delta();
        let snap = Arc::clone(&loaded.snapshot);
        let profile = resolve_profile(&graph_slot, &snap, req.profile.as_deref())?;
        let dir_override = parse_direction(req.direction.as_deref()).map_err(Failure::bad_request)?;
        let et_override = parse_edge_types(&snap.schema, req.edge_types.as_deref()).map_err(Failure::bad_request)?;
        let label_mask = parse_label_filter(&snap.schema, req.allowed_labels.as_deref(), req.exclude_labels.as_deref())
            .map_err(Failure::bad_request)?;
        let pred = parse_edge_predicate_with_named(
            req.min_ts,
            req.max_ts,
            req.min_amount,
            req.max_amount,
            req.named_predicates.as_deref(),
        )
        .map_err(Failure::bad_request)?;

        audit.set("profile", Value::String(profile.name.clone()));
        let slot = acquire_client_slot(&state, audit.client_name())?;
        let include_attrs = req.include_attrs;
        let hub_override = req.hub_degree;
        let node_ref = req.node;

        let expand_spec = QuerySpec {
            profile: Some(profile.name.clone()),
            direction: dir_override,
            limit: Some(limit),
            hub_threshold: hub_override,
            allowed_types: et_override,
            label_mask,
            min_ts: pred.min_ts,
            max_ts: pred.max_ts,
            min_amount: pred.min_amount,
            max_amount: pred.max_amount,
            named_predicates: pred.named,
            ..QuerySpec::default()
        };

        let t0 = Instant::now();
        let resp = run_blocking_cancellable(&state, move |cancel, deadline| {
            let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
            let node = snap
                .resolve_ref(&node_ref)
                .ok_or_else(|| Failure::not_found("node_not_found", format!("node '{node_ref}' not found")))?;
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            let n = engine.expand(node, depth, &expand_spec, token).map_err(|e| Failure::bad_request(e.to_string()))?;
            let cancelled = n.cancelled || token.is_cancelled();
            let out = ExpandResponse::from_neighbourhood_with_delta(
                &snap,
                Some(&delta),
                &n,
                include_attrs,
                t0.elapsed().as_secs_f64() * 1000.0,
            );
            drop(slot);
            Ok((out, cancelled))
        })
        .await?;

        Ok(Json(resp).into_response())
    }
    .await;
    audit.finish(res)
}

async fn reach_handler(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<ReachRequest>, JsonRejection>,
) -> Response {
    reach_handler_impl(state, headers, None, body).await
}

async fn reach_handler_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<ReachRequest>, JsonRejection>,
) -> Response {
    reach_handler_impl(state, headers, Some(dataset), body).await
}

#[allow(clippy::too_many_lines)]
async fn reach_handler_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<ReachRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Reach) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        let Json(req) = body.map_err(|r| Failure::from_json(&r))?;
        let limit = req.limit.unwrap_or(200);
        if limit == 0 || limit > MAX_REACH_ENTRIES {
            return Err(Failure::bad_request(format!("limit must be in 1..={MAX_REACH_ENTRIES}, got {limit}")));
        }

        let (loaded, delta) = graph_slot.loaded_with_delta();
        let snap = Arc::clone(&loaded.snapshot);
        let profile = resolve_profile(&graph_slot, &snap, req.profile.as_deref())?;
        let dir_override = parse_direction(req.direction.as_deref()).map_err(Failure::bad_request)?;
        let et_override = parse_edge_types(&snap.schema, req.edge_types.as_deref()).map_err(Failure::bad_request)?;
        let label_mask = parse_label_filter(&snap.schema, req.allowed_labels.as_deref(), req.exclude_labels.as_deref())
            .map_err(Failure::bad_request)?;
        let pred = parse_edge_predicate_with_named(
            req.min_ts,
            req.max_ts,
            req.min_amount,
            req.max_amount,
            req.named_predicates.as_deref(),
        )
        .map_err(Failure::bad_request)?;
        let max_hops = validate_hops(req.max_hops.unwrap_or(profile.max_hops))?;
        let cost_cap = validate_cost_cap(req.cost_cap.unwrap_or(profile.default_cost_cap))?;

        audit.set("profile", Value::String(profile.name.clone()));
        let node_count = snap.graph.node_count();
        let include_attrs = req.include_attrs;
        let hub_override = req.hub_degree;
        let seed_ref = req.seed;

        let t0 = Instant::now();
        let snap2 = Arc::clone(&snap);
        let delta2 = Arc::clone(&delta);
        let profile2 = profile.clone();
        let pred2 = pred.clone();
        let resp = run_with_sparse_or_dense(
            &state,
            audit.client_name(),
            node_count,
            move |mut lease, cancel, deadline| {
                let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
                let seed = snap
                    .resolve_ref(&seed_ref)
                    .ok_or_else(|| Failure::not_found("node_not_found", format!("seed '{seed_ref}' not found")))?;
                let rules = snap.profile_rules(&profile);
                let view = build_resolved_view(
                    &snap,
                    &delta,
                    &profile,
                    &rules,
                    dir_override,
                    hub_override,
                    et_override,
                    label_mask,
                );
                let out = if pred.is_empty() {
                    analytics::reach(&mut lease, view, seed, max_hops, cost_cap, limit, token)
                } else {
                    let named_b = pred.borrowed_named();
                    let ep = pred.as_edge_predicate(&named_b);
                    analytics::reach(&mut lease, view.with_filter(ep), seed, max_hops, cost_cap, limit, token)
                };
                let cancelled = out.stats.cancelled || token.is_cancelled();
                if !cancelled && out.stats.spilled_blocked {
                    return Ok((SparseAttempt::NeedsDense(seed), false));
                }
                let entries = if cancelled {
                    Vec::new()
                } else {
                    out.entries
                        .iter()
                        .map(|e| ReachEntryOut {
                            node: NodeOut::from_snapshot_with_delta(&snap, Some(&delta), e.node, include_attrs),
                            cost: e.cost,
                            hops: e.hops,
                        })
                        .collect()
                };
                Ok((
                    SparseAttempt::Done(ReachResponse {
                        entries,
                        total_reached: out.total_reached,
                        truncated: out.truncated,
                        stats: StatsOut {
                            settled: out.stats.settled,
                            relaxed: out.stats.relaxed,
                            elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
                        },
                    }),
                    cancelled,
                ))
            },
            move |mut lease, seed, cancel, deadline| {
                let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
                let rules = snap2.profile_rules(&profile2);
                let view = build_resolved_view(
                    &snap2,
                    &delta2,
                    &profile2,
                    &rules,
                    dir_override,
                    hub_override,
                    et_override,
                    label_mask,
                );
                let out = if pred2.is_empty() {
                    analytics::reach(&mut lease, view, seed, max_hops, cost_cap, limit, token)
                } else {
                    let named_b = pred2.borrowed_named();
                    let ep = pred2.as_edge_predicate(&named_b);
                    analytics::reach(&mut lease, view.with_filter(ep), seed, max_hops, cost_cap, limit, token)
                };
                let cancelled = out.stats.cancelled || token.is_cancelled();
                if !cancelled && out.stats.spilled_blocked {
                    return Err(dense_budget_failure());
                }
                let entries = if cancelled {
                    Vec::new()
                } else {
                    out.entries
                        .iter()
                        .map(|e| ReachEntryOut {
                            node: NodeOut::from_snapshot_with_delta(&snap2, Some(&delta2), e.node, include_attrs),
                            cost: e.cost,
                            hops: e.hops,
                        })
                        .collect()
                };
                Ok((
                    ReachResponse {
                        entries,
                        total_reached: out.total_reached,
                        truncated: out.truncated,
                        stats: StatsOut {
                            settled: out.stats.settled,
                            relaxed: out.stats.relaxed,
                            elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
                        },
                    },
                    cancelled,
                ))
            },
        )
        .await?;

        Ok(Json(resp).into_response())
    }
    .await;
    audit.finish(res)
}

async fn meet_handler(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<MeetRequest>, JsonRejection>,
) -> Response {
    meet_handler_impl(state, headers, None, body).await
}

async fn meet_handler_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<MeetRequest>, JsonRejection>,
) -> Response {
    meet_handler_impl(state, headers, Some(dataset), body).await
}

#[allow(clippy::too_many_lines)]
async fn meet_handler_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<MeetRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Meet) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        let Json(req) = body.map_err(|r| Failure::from_json(&r))?;
        if req.seeds.len() < 2 || req.seeds.len() > MAX_MEET_SEEDS {
            return Err(Failure::bad_request(format!(
                "seeds must contain 2..={MAX_MEET_SEEDS} entries, got {}",
                req.seeds.len()
            )));
        }
        let min_seeds = req.min_seeds.unwrap_or(2);
        if min_seeds < 2 || min_seeds > req.seeds.len() {
            return Err(Failure::bad_request(format!("minSeeds must be in 2..={}, got {min_seeds}", req.seeds.len())));
        }
        let limit = req.limit.unwrap_or(100);
        if limit == 0 || limit > MAX_REACH_ENTRIES {
            return Err(Failure::bad_request(format!("limit must be in 1..={MAX_REACH_ENTRIES}, got {limit}")));
        }

        let (loaded, delta) = graph_slot.loaded_with_delta();
        let snap = Arc::clone(&loaded.snapshot);
        let profile = resolve_profile(&graph_slot, &snap, req.profile.as_deref())?;
        let dir_override = parse_direction(req.direction.as_deref()).map_err(Failure::bad_request)?;
        let et_override = parse_edge_types(&snap.schema, req.edge_types.as_deref()).map_err(Failure::bad_request)?;
        let label_mask = parse_label_filter(&snap.schema, req.allowed_labels.as_deref(), req.exclude_labels.as_deref())
            .map_err(Failure::bad_request)?;
        let pred = parse_edge_predicate_with_named(
            req.min_ts,
            req.max_ts,
            req.min_amount,
            req.max_amount,
            req.named_predicates.as_deref(),
        )
        .map_err(Failure::bad_request)?;
        let max_hops = validate_hops(req.max_hops.unwrap_or(profile.max_hops))?;
        let cost_cap = validate_cost_cap(req.cost_cap.unwrap_or(profile.default_cost_cap))?;

        audit.set("profile", Value::String(profile.name.clone()));
        let node_count = snap.graph.node_count();
        let include_attrs = req.include_attrs;
        let hub_override = req.hub_degree;
        let seed_refs = req.seeds;

        let t0 = Instant::now();
        let snap2 = Arc::clone(&snap);
        let delta2 = Arc::clone(&delta);
        let profile2 = profile.clone();
        let pred2 = pred.clone();
        let resp = run_with_sparse_or_dense(
            &state,
            audit.client_name(),
            node_count,
            move |mut lease, cancel, deadline| {
                let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
                let mut seeds = Vec::with_capacity(seed_refs.len());
                for s in &seed_refs {
                    let id = snap
                        .resolve_ref(s)
                        .ok_or_else(|| Failure::not_found("node_not_found", format!("seed '{s}' not found")))?;
                    seeds.push(id);
                }
                let rules = snap.profile_rules(&profile);
                let view = build_resolved_view(
                    &snap,
                    &delta,
                    &profile,
                    &rules,
                    dir_override,
                    hub_override,
                    et_override,
                    label_mask,
                );
                let out = if pred.is_empty() {
                    analytics::meet(&mut lease, view, &seeds, max_hops, cost_cap, min_seeds, limit, token)
                } else {
                    let named_b = pred.borrowed_named();
                    let ep = pred.as_edge_predicate(&named_b);
                    analytics::meet(
                        &mut lease,
                        view.with_filter(ep),
                        &seeds,
                        max_hops,
                        cost_cap,
                        min_seeds,
                        limit,
                        token,
                    )
                };
                let cancelled = out.stats.cancelled || token.is_cancelled();
                if !cancelled && out.stats.spilled_blocked {
                    return Ok((SparseAttempt::NeedsDense(seeds), false));
                }
                let bridges = if cancelled {
                    Vec::new()
                } else {
                    out.bridges
                        .iter()
                        .map(|b| MeetBridgeOut {
                            node: NodeOut::from_snapshot_with_delta(&snap, Some(&delta), b.node, include_attrs),
                            seeds_reached: b.seeds_reached,
                            total_cost: b.total_cost,
                            max_cost: b.max_cost,
                            max_hops: b.max_hops,
                            legs: b
                                .legs
                                .iter()
                                .map(|&(seed_id, cost, hops)| MeetLegOut {
                                    seed: NodeOut::from_snapshot_with_delta(
                                        &snap,
                                        Some(&delta),
                                        seed_id,
                                        include_attrs,
                                    ),
                                    cost,
                                    hops,
                                })
                                .collect(),
                        })
                        .collect()
                };
                Ok((
                    SparseAttempt::Done(MeetResponse {
                        bridges,
                        stats: StatsOut {
                            settled: out.stats.settled,
                            relaxed: out.stats.relaxed,
                            elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
                        },
                    }),
                    cancelled,
                ))
            },
            move |mut lease, seeds, cancel, deadline| {
                let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
                let rules = snap2.profile_rules(&profile2);
                let view = build_resolved_view(
                    &snap2,
                    &delta2,
                    &profile2,
                    &rules,
                    dir_override,
                    hub_override,
                    et_override,
                    label_mask,
                );
                let out = if pred2.is_empty() {
                    analytics::meet(&mut lease, view, &seeds, max_hops, cost_cap, min_seeds, limit, token)
                } else {
                    let named_b = pred2.borrowed_named();
                    let ep = pred2.as_edge_predicate(&named_b);
                    analytics::meet(
                        &mut lease,
                        view.with_filter(ep),
                        &seeds,
                        max_hops,
                        cost_cap,
                        min_seeds,
                        limit,
                        token,
                    )
                };
                let cancelled = out.stats.cancelled || token.is_cancelled();
                if !cancelled && out.stats.spilled_blocked {
                    return Err(dense_budget_failure());
                }
                let bridges = if cancelled {
                    Vec::new()
                } else {
                    out.bridges
                        .iter()
                        .map(|b| MeetBridgeOut {
                            node: NodeOut::from_snapshot_with_delta(&snap2, Some(&delta2), b.node, include_attrs),
                            seeds_reached: b.seeds_reached,
                            total_cost: b.total_cost,
                            max_cost: b.max_cost,
                            max_hops: b.max_hops,
                            legs: b
                                .legs
                                .iter()
                                .map(|&(seed_id, cost, hops)| MeetLegOut {
                                    seed: NodeOut::from_snapshot_with_delta(
                                        &snap2,
                                        Some(&delta2),
                                        seed_id,
                                        include_attrs,
                                    ),
                                    cost,
                                    hops,
                                })
                                .collect(),
                        })
                        .collect()
                };
                Ok((
                    MeetResponse {
                        bridges,
                        stats: StatsOut {
                            settled: out.stats.settled,
                            relaxed: out.stats.relaxed,
                            elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
                        },
                    },
                    cancelled,
                ))
            },
        )
        .await?;

        Ok(Json(resp).into_response())
    }
    .await;
    audit.finish(res)
}

async fn cycles_handler(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<CyclesRequest>, JsonRejection>,
) -> Response {
    cycles_handler_impl(state, headers, None, body).await
}

async fn cycles_handler_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<CyclesRequest>, JsonRejection>,
) -> Response {
    cycles_handler_impl(state, headers, Some(dataset), body).await
}

#[allow(clippy::too_many_lines)]
async fn cycles_handler_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<CyclesRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Cycles) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        let Json(req) = body.map_err(|r| Failure::from_json(&r))?;
        let limit = req.limit.unwrap_or(50);
        if limit == 0 || limit > MAX_ENUMERATE_PATHS {
            return Err(Failure::bad_request(format!("limit must be in 1..={MAX_ENUMERATE_PATHS}, got {limit}")));
        }

        let (loaded, delta) = graph_slot.loaded_with_delta();
        let snap = Arc::clone(&loaded.snapshot);
        let profile = resolve_profile(&graph_slot, &snap, req.profile.as_deref())?;
        let dir_override = parse_direction(req.direction.as_deref()).map_err(Failure::bad_request)?;
        let et_override = parse_edge_types(&snap.schema, req.edge_types.as_deref()).map_err(Failure::bad_request)?;
        let label_mask = parse_label_filter(&snap.schema, req.allowed_labels.as_deref(), req.exclude_labels.as_deref())
            .map_err(Failure::bad_request)?;
        let pred = parse_edge_predicate_with_named(
            req.min_ts,
            req.max_ts,
            req.min_amount,
            req.max_amount,
            req.named_predicates.as_deref(),
        )
        .map_err(Failure::bad_request)?;
        let min_hops = req.min_hops.unwrap_or(2);
        let max_hops = validate_hops(req.max_hops.unwrap_or(profile.max_hops.min(6)))?;
        if min_hops < 2 {
            return Err(Failure::bad_request("minHops for cycles must be >= 2"));
        }
        if min_hops > max_hops {
            return Err(Failure::bad_request(format!("minHops ({min_hops}) exceeds maxHops ({max_hops})")));
        }
        let cost_cap = validate_cost_cap(req.cost_cap.unwrap_or(profile.default_cost_cap))?;
        let budget = match req.budget {
            Some(b) if b > MAX_ENUMERATE_BUDGET => {
                return Err(Failure::bad_request(format!("budget must be <= {MAX_ENUMERATE_BUDGET}, got {b}")));
            }
            Some(b) => b,
            None => 0,
        };

        audit.set("profile", Value::String(profile.name.clone()));
        let slot = acquire_client_slot(&state, audit.client_name())?;
        let include_attrs = req.include_attrs;
        let hub_override = req.hub_degree;
        let seed_ref = req.seed;

        let cycles_spec = QuerySpec {
            profile: Some(profile.name.clone()),
            direction: dir_override,
            min_hops: Some(min_hops),
            max_hops: Some(max_hops),
            cost_cap: Some(cost_cap),
            limit: Some(limit),
            budget: Some(budget),
            hub_threshold: hub_override,
            allowed_types: et_override,
            label_mask,
            min_ts: pred.min_ts,
            max_ts: pred.max_ts,
            min_amount: pred.min_amount,
            max_amount: pred.max_amount,
            named_predicates: pred.named,
            ..QuerySpec::default()
        };

        let t0 = Instant::now();
        let resp = run_blocking_cancellable(&state, move |cancel, deadline| {
            let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
            let seed = snap
                .resolve_ref(&seed_ref)
                .ok_or_else(|| Failure::not_found("node_not_found", format!("seed '{seed_ref}' not found")))?;
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            let out = engine.cycles(seed, &cycles_spec, token).map_err(|e| Failure::bad_request(e.to_string()))?;
            let cancelled = out.cancelled || token.is_cancelled();
            let cycles = if cancelled {
                Vec::new()
            } else {
                out.cycles
                    .iter()
                    .map(|p| PathOut::from_path_with_delta(&snap, Some(&delta), p, include_attrs))
                    .collect()
            };
            drop(slot);
            Ok((
                CyclesResponse {
                    cycles,
                    truncated: out.truncated,
                    stats: StatsOut {
                        settled: 0,
                        relaxed: out.relaxed,
                        elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
                    },
                },
                cancelled,
            ))
        })
        .await?;

        Ok(Json(resp).into_response())
    }
    .await;
    audit.finish(res)
}

async fn ppr_handler(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<PprRequest>, JsonRejection>,
) -> Response {
    ppr_handler_impl(state, headers, None, body).await
}

async fn ppr_handler_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<PprRequest>, JsonRejection>,
) -> Response {
    ppr_handler_impl(state, headers, Some(dataset), body).await
}

#[allow(clippy::too_many_lines)]
async fn ppr_handler_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<PprRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Ppr) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        let graph_slot = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        audit.set("dataset", Value::String(graph_slot.name.clone()));
        let Json(req) = body.map_err(|r| Failure::from_json(&r))?;
        if req.seeds.is_empty() || req.seeds.len() > MAX_MEET_SEEDS {
            return Err(Failure::bad_request(format!(
                "seeds must contain 1..={MAX_MEET_SEEDS} entries, got {}",
                req.seeds.len()
            )));
        }
        let alpha = req.alpha.unwrap_or(0.15);
        if !(alpha > 0.0 && alpha < 1.0) {
            return Err(Failure::bad_request(format!("alpha must be in (0.0, 1.0), got {alpha}")));
        }
        let eps = req.eps.unwrap_or(1e-4);
        if !eps.is_finite() || eps <= 0.0 {
            return Err(Failure::bad_request(format!("eps must be finite and > 0.0, got {eps}")));
        }
        let max_pushes = req.max_pushes.unwrap_or(200_000);
        if max_pushes == 0 || max_pushes > MAX_PPR_PUSHES {
            return Err(Failure::bad_request(format!("maxPushes must be in 1..={MAX_PPR_PUSHES}, got {max_pushes}")));
        }
        let limit = req.limit.unwrap_or(50);
        if limit == 0 || limit > MAX_PPR_LIMIT {
            return Err(Failure::bad_request(format!("limit must be in 1..={MAX_PPR_LIMIT}, got {limit}")));
        }

        let (loaded, delta) = graph_slot.loaded_with_delta();
        let snap = Arc::clone(&loaded.snapshot);
        let profile = resolve_profile(&graph_slot, &snap, req.profile.as_deref())?;
        let dir_override = parse_direction(req.direction.as_deref()).map_err(Failure::bad_request)?;
        let et_override = parse_edge_types(&snap.schema, req.edge_types.as_deref()).map_err(Failure::bad_request)?;
        let label_mask = parse_label_filter(&snap.schema, req.allowed_labels.as_deref(), req.exclude_labels.as_deref())
            .map_err(Failure::bad_request)?;
        let pred = parse_edge_predicate_with_named(
            req.min_ts,
            req.max_ts,
            req.min_amount,
            req.max_amount,
            req.named_predicates.as_deref(),
        )
        .map_err(Failure::bad_request)?;

        audit.set("profile", Value::String(profile.name.clone()));
        let slot = acquire_client_slot(&state, audit.client_name())?;
        let include_attrs = req.include_attrs;
        let hub_override = req.hub_degree;
        let seed_refs = req.seeds;

        let ppr_spec = QuerySpec {
            profile: Some(profile.name.clone()),
            direction: dir_override,
            alpha: Some(alpha),
            eps: Some(eps),
            max_pushes: Some(max_pushes),
            limit: Some(limit),
            hub_threshold: hub_override,
            allowed_types: et_override,
            label_mask,
            min_ts: pred.min_ts,
            max_ts: pred.max_ts,
            min_amount: pred.min_amount,
            max_amount: pred.max_amount,
            named_predicates: pred.named,
            ..QuerySpec::default()
        };

        let t0 = Instant::now();
        let resp = run_blocking_cancellable(&state, move |cancel, deadline| {
            let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
            let mut seeds = Vec::with_capacity(seed_refs.len());
            for s in &seed_refs {
                let id = snap
                    .resolve_ref(s)
                    .ok_or_else(|| Failure::not_found("node_not_found", format!("seed '{s}' not found")))?;
                seeds.push(id);
            }
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            let out = engine.ppr(&seeds, &ppr_spec, token).map_err(|e| Failure::bad_request(e.to_string()))?;
            let cancelled = out.cancelled || token.is_cancelled();
            let scores = if cancelled {
                Vec::new()
            } else {
                out.scores
                    .iter()
                    .map(|&(id, score)| PprScoreOut {
                        node: NodeOut::from_snapshot_with_delta(&snap, Some(&delta), id, include_attrs),
                        score,
                    })
                    .collect()
            };
            drop(slot);
            Ok((
                PprResponse {
                    scores,
                    pushes: out.pushes,
                    residual_sum: out.residual_sum,
                    elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
                },
                cancelled,
            ))
        })
        .await?;

        Ok(Json(resp).into_response())
    }
    .await;
    audit.finish(res)
}

struct OwnedReloadGuard(Arc<GraphSlot>);

impl Drop for OwnedReloadGuard {
    fn drop(&mut self) {
        self.0.finish_reload();
    }
}

async fn reload(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<ReloadRequest>, JsonRejection>,
) -> Response {
    reload_impl(state, headers, None, body).await
}

async fn reload_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<ReloadRequest>, JsonRejection>,
) -> Response {
    reload_impl(state, headers, Some(dataset), body).await
}

#[allow(clippy::too_many_lines)]
async fn reload_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<ReloadRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Reload) {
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

async fn delta_get(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> Response {
    delta_get_impl(state, headers, None).await
}

async fn delta_get_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
) -> Response {
    delta_get_impl(state, headers, Some(dataset)).await
}

async fn delta_get_impl(state: Arc<State>, headers: HeaderMap, dataset: Option<String>) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Delta) {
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

async fn delta_apply(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<DeltaApplyRequest>, JsonRejection>,
) -> Response {
    delta_apply_impl(state, headers, None, body).await
}

async fn delta_apply_graph(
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
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Delta) {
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

async fn delta_clear(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> Response {
    delta_clear_impl(state, headers, None).await
}

async fn delta_clear_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
) -> Response {
    delta_clear_impl(state, headers, Some(dataset)).await
}

async fn delta_clear_impl(state: Arc<State>, headers: HeaderMap, dataset: Option<String>) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Delta) {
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

async fn sync_get(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> Response {
    sync_get_impl(state, headers, None).await
}

async fn sync_get_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
) -> Response {
    sync_get_impl(state, headers, Some(dataset)).await
}

async fn sync_get_impl(state: Arc<State>, headers: HeaderMap, dataset: Option<String>) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Sync) {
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

async fn sync_trigger(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    sync_trigger_impl(state, headers, None, body).await
}

async fn sync_trigger_graph(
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
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Sync) {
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
