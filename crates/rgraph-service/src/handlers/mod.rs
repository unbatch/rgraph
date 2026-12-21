//! Axum HTTP router, request handlers, structured audit logging, and cooperative timeouts.

mod admin;
mod jobs;
mod query;
#[cfg(test)]
mod tests;
mod ui;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use axum::Json;
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::rejection::{BytesRejection, JsonRejection};
use axum::extract::{DefaultBodyLimit, Request, State as AxumState};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde_json::{Map, Value, json};

use crate::dto::ErrorResponse;
use crate::mcp::{self, McpContext, McpLimits};
use crate::metrics::{Endpoint, Reject};
use crate::pool::{AcquireError, ClientSlot, Lease, SlotRefusal};
use crate::{GraphSlot, State};
use rgraph_core::engine::QueryEngine;
use rgraph_core::schema::Profile;
use rgraph_core::snapshot::Snapshot;

const MAX_HOPS_LIMIT: u8 = 16;
const MAX_MCP_BODY_BYTES: usize = 1 << 20;

/// Construct the Axum [`Router`] for `rgraphd`.
pub fn router(state: Arc<State>) -> Router {
    let max_body = state.config.max_body_bytes;
    let cors_origin = state.config.cors_allow_origin.clone();
    #[cfg(feature = "auth")]
    let auth_runtime = state.auth.clone();
    let app = Router::new()
        .route("/", get(ui::explorer_ui))
        .route("/paths/pair", post(query::pair))
        .route("/paths/yens", post(query::yens))
        .route("/paths/shortest", post(query::shortest))
        .route("/paths/pattern", post(query::pattern))
        .route("/paths/expand", post(query::expand_handler))
        .route("/paths/reach", post(query::reach_handler))
        .route("/paths/meet", post(query::meet_handler))
        .route("/paths/cycles", post(query::cycles_handler))
        .route("/paths/ppr", post(query::ppr_handler))
        .route("/nodes", get(query::node_get_query))
        .route("/nodes/search", get(query::nodes_search))
        .route("/nodes/{ref}", get(query::node_get))
        .route("/components", get(query::components_handler))
        .route("/jobs/cross", post(jobs::submit_cross))
        .route("/jobs", get(jobs::list_jobs))
        .route("/jobs/{id}", get(jobs::get_job).delete(jobs::delete_job))
        .route("/schema", get(query::schema_handler))
        .route("/openapi.json", get(admin::openapi_handler))
        .route("/healthz", get(admin::healthz))
        .route("/readyz", get(admin::readyz))
        .route("/metrics", get(admin::metrics_handler))
        .route("/admin/reload", post(admin::reload))
        .route("/admin/delta", get(admin::delta_get).post(admin::delta_apply).delete(admin::delta_clear))
        .route("/admin/sync", get(admin::sync_get).post(admin::sync_trigger))
        .route("/mcp", post(mcp_handler).layer(DefaultBodyLimit::max(MAX_MCP_BODY_BYTES.min(max_body))))
        // Multi-snapshot v1 API
        .route("/v1/graphs", get(admin::graphs_catalog))
        .route("/v1/graphs/{dataset}/schema", get(query::schema_handler_graph))
        .route("/v1/graphs/{dataset}/nodes", get(query::node_get_query_graph))
        .route("/v1/graphs/{dataset}/nodes/search", get(query::nodes_search_graph))
        .route("/v1/graphs/{dataset}/nodes/{ref}", get(query::node_get_graph))
        .route("/v1/graphs/{dataset}/components", get(query::components_handler_graph))
        .route("/v1/graphs/{dataset}/paths/pair", post(query::pair_graph))
        .route("/v1/graphs/{dataset}/paths/yens", post(query::yens_graph))
        .route("/v1/graphs/{dataset}/paths/shortest", post(query::shortest_graph))
        .route("/v1/graphs/{dataset}/paths/pattern", post(query::pattern_graph))
        .route("/v1/graphs/{dataset}/paths/expand", post(query::expand_handler_graph))
        .route("/v1/graphs/{dataset}/paths/reach", post(query::reach_handler_graph))
        .route("/v1/graphs/{dataset}/paths/meet", post(query::meet_handler_graph))
        .route("/v1/graphs/{dataset}/paths/cycles", post(query::cycles_handler_graph))
        .route("/v1/graphs/{dataset}/paths/ppr", post(query::ppr_handler_graph))
        .route("/v1/graphs/{dataset}/jobs/cross", post(jobs::submit_cross_graph))
        .route("/v1/graphs/{dataset}/admin/reload", post(admin::reload_graph))
        .route(
            "/v1/graphs/{dataset}/admin/delta",
            get(admin::delta_get_graph).post(admin::delta_apply_graph).delete(admin::delta_clear_graph),
        )
        .route("/v1/graphs/{dataset}/admin/sync", get(admin::sync_get_graph).post(admin::sync_trigger_graph))
        .layer(DefaultBodyLimit::max(max_body))
        .with_state(state);

    #[cfg(feature = "auth")]
    let app = if let Some(ref auth_rt) = auth_runtime { auth_rt.mount_routes(app) } else { app };
    #[cfg(feature = "auth")]
    let auth_enabled = auth_runtime.is_some();
    #[cfg(not(feature = "auth"))]
    let auth_enabled = false;

    if let Some(origin) = cors_origin {
        app.layer(middleware::from_fn(move |req: Request<Body>, next: Next| {
            let origin = origin.clone();
            async move { cors_middleware(req, next, &origin, auth_enabled).await }
        }))
    } else {
        app
    }
}

async fn cors_middleware(req: Request<Body>, next: Next, origin: &str, auth_enabled: bool) -> Response {
    let mut resp =
        if req.method() == Method::OPTIONS { StatusCode::NO_CONTENT.into_response() } else { next.run(req).await };
    let h = resp.headers_mut();
    if let Ok(val) = HeaderValue::from_str(origin) {
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, val);
        if origin != "*" {
            h.append(header::VARY, HeaderValue::from_static("Origin"));
            if auth_enabled {
                h.insert(header::ACCESS_CONTROL_ALLOW_CREDENTIALS, HeaderValue::from_static("true"));
            }
        }
    }
    h.insert(header::ACCESS_CONTROL_ALLOW_METHODS, HeaderValue::from_static("GET, POST, DELETE, OPTIONS"));
    h.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static(
            "Authorization, Content-Type, X-Requested-With, X-CSRF-Token, Mcp-Session-Id, Mcp-Protocol-Version",
        ),
    );
    h.insert(header::ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static("86400"));
    resp
}

/// Structured HTTP error carrying status code, error code, and metric rejection category.
#[derive(Debug)]
pub(crate) struct Failure {
    status: StatusCode,
    error: &'static str,
    detail: String,
    reason: Reject,
    retry_after: bool,
}

impl Failure {
    pub(crate) fn new(status: StatusCode, error: &'static str, reason: Reject, detail: impl Into<String>) -> Self {
        Self { status, error, detail: detail.into(), reason, retry_after: false }
    }

    pub(crate) fn bad_request(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "bad_request", Reject::BadRequest, detail)
    }

    pub(crate) fn not_found(error: &'static str, detail: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, error, Reject::NotFound, detail)
    }

    pub(crate) fn internal(error: &'static str, detail: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, error, Reject::Internal, detail)
    }

    pub(crate) fn busy(error: &'static str, reason: Reject, detail: impl Into<String>) -> Self {
        Self { retry_after: true, ..Self::new(StatusCode::SERVICE_UNAVAILABLE, error, reason, detail) }
    }

    pub(crate) fn shutting_down() -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, "shutting_down", Reject::QueueTimeout, "service is shutting down")
    }

    pub(crate) fn from_json(rejection: &JsonRejection) -> Self {
        let status = rejection.status();
        if status == StatusCode::PAYLOAD_TOO_LARGE {
            Self::new(status, "payload_too_large", Reject::PayloadTooLarge, rejection.body_text())
        } else {
            Self::new(status, "bad_request", Reject::BadRequest, rejection.body_text())
        }
    }

    pub(crate) fn from_bytes(rejection: &BytesRejection) -> Self {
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
pub(crate) struct Audit<'s> {
    state: &'s State,
    client_name: String,
    admin: bool,
    allowed_graphs: Option<Vec<String>>,
    endpoint: Endpoint,
    started: Instant,
    fields: Map<String, Value>,
}

impl<'s> Audit<'s> {
    pub(crate) async fn begin(state: &'s State, headers: &HeaderMap, endpoint: Endpoint) -> Result<Self, Response> {
        let method = default_method_for_endpoint(endpoint);
        Self::begin_with_method(state, headers, &method, endpoint).await
    }

    pub(crate) async fn begin_with_method(
        state: &'s State,
        headers: &HeaderMap,
        method: &Method,
        endpoint: Endpoint,
    ) -> Result<Self, Response> {
        let (client_name, admin, allowed_graphs) = authorize(state, headers, method, endpoint).await?;
        Ok(Self { state, client_name, admin, allowed_graphs, endpoint, started: Instant::now(), fields: Map::new() })
    }

    pub(crate) fn client_name(&self) -> &str {
        &self.client_name
    }

    pub(crate) fn is_admin(&self) -> bool {
        self.admin
    }

    pub(crate) fn can_access_graph(&self, dataset: &str) -> bool {
        match self.allowed_graphs.as_deref() {
            None => true,
            Some(list) => list.iter().any(|g| g == dataset),
        }
    }

    pub(crate) fn allowed_graphs(&self) -> Option<&[String]> {
        self.allowed_graphs.as_deref()
    }

    pub(crate) fn set(&mut self, key: &str, val: Value) {
        self.fields.insert(key.to_string(), val);
    }

    pub(crate) fn finish(self, result: Result<Response, Failure>) -> Response {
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

fn default_method_for_endpoint(endpoint: Endpoint) -> Method {
    match endpoint {
        Endpoint::Schema
        | Endpoint::NodeGet
        | Endpoint::NodeSearch
        | Endpoint::Components
        | Endpoint::Graphs
        | Endpoint::JobsList
        | Endpoint::JobsGet => Method::GET,
        Endpoint::JobsDelete => Method::DELETE,
        Endpoint::Pair
        | Endpoint::Yens
        | Endpoint::Shortest
        | Endpoint::Pattern
        | Endpoint::Expand
        | Endpoint::Reach
        | Endpoint::Meet
        | Endpoint::Cycles
        | Endpoint::Ppr
        | Endpoint::JobsSubmit
        | Endpoint::Reload
        | Endpoint::Delta
        | Endpoint::Sync
        | Endpoint::Mcp => Method::POST,
    }
}

#[cfg_attr(
    not(feature = "auth"),
    expect(
        clippy::unused_async,
        reason = "awaits RgraphAuthRuntime::authenticate_request when feature = auth is enabled"
    )
)]
async fn authorize(
    state: &State,
    headers: &HeaderMap,
    method: &Method,
    endpoint: Endpoint,
) -> Result<(String, bool, Option<Vec<String>>), Response> {
    #[cfg(feature = "auth")]
    if let Some(ref auth_rt) = state.auth {
        let require_admin = matches!(endpoint, Endpoint::Reload | Endpoint::Delta | Endpoint::Sync);
        match auth_rt.authenticate_request(headers, method, require_admin, None).await {
            Ok(Some(id)) => return Ok((id.client_name, id.admin, id.allowed_graphs)),
            Ok(None) => {}
            Err(rej) => {
                let reject_kind =
                    if rej.status == StatusCode::FORBIDDEN { Reject::Forbidden } else { Reject::Unauthorized };
                state.metrics.record_err(endpoint, reject_kind, std::time::Duration::ZERO);
                return Err(rej.into_response());
            }
        }
    }
    #[cfg(not(feature = "auth"))]
    let _ = method;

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

pub(crate) fn resolve_graph_slot(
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

pub(crate) fn validate_hops(hops: u8) -> Result<u8, Failure> {
    if hops == 0 || hops > MAX_HOPS_LIMIT {
        return Err(Failure::bad_request(format!("maxHops must be in 1..={MAX_HOPS_LIMIT}, got {hops}")));
    }
    Ok(hops)
}

pub(crate) fn validate_cost_cap(cap: f64) -> Result<f64, Failure> {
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

/// RAII guard that sets a cooperative cancellation flag when dropped (e.g. if an HTTP client
/// disconnects and Axum/Hyper drops the handler future before timeout).
pub(crate) struct CancelOnDrop(pub(crate) Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Run a blocking search with both an atomic flag and an exact [`Instant`] deadline passed into
/// [`rgraph_core::graph::CancelToken`]. Guarantees cooperative cancellation inside the hot loop
/// even when OS timer granularity exceeds `request_timeout` or the HTTP client disconnects early.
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
    let _cancel_guard = CancelOnDrop(Arc::clone(&cancel));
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
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Mcp).await {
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
    // responsive; search tool handlers inside `mcp` acquire `ClientSlot` when `slot_held == false`.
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
