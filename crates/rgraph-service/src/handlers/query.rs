//! Graph schema, node lookup/search, weakly connected components, and path/analytics HTTP handlers.

use std::sync::Arc;
use std::time::Instant;

use axum::Json;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path as AxumPath, RawQuery, State as AxumState};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde_json::Value;

use crate::dto::{
    ComponentOut, ComponentsResponse, CyclesRequest, CyclesResponse, EnumerateRequest, EnumerateResponse,
    ExpandRequest, ExpandResponse, MeetBridgeOut, MeetLegOut, MeetRequest, MeetResponse, NodeOut, NodeSearchResponse,
    PairRequest, PairResponse, PathOut, PprRequest, PprResponse, PprScoreOut, ReachEntryOut, ReachRequest,
    ReachResponse, SchemaResponse, StatsOut, YensRequest, YensResponse, parse_direction,
    parse_edge_predicate_with_named, parse_edge_types, parse_hop_template, parse_label_filter, parse_temporal,
};
use crate::metrics::{Endpoint, Reject};
use crate::pool::Lease;
use crate::{ComponentsCacheEntry, State, build_resolved_view, select_accelerator};
use rgraph_core::analytics;
use rgraph_core::components;
use rgraph_core::engine::{QueryEngine, QuerySpec};
use rgraph_core::graph::{CancelToken, HopFilter, View};
use rgraph_core::search::{Mask, Path, Potential};

use super::{
    Audit, Failure, MAX_HOPS_LIMIT, SparseAttempt, acquire_client_slot, dense_budget_failure, resolve_graph_slot,
    resolve_profile, run_blocking_cancellable, run_blocking_cancellable_with_timeout, run_with_sparse_or_dense,
    timeout_failure, validate_cost_cap, validate_hops,
};

const MAX_EXPAND_NODES: usize = 20_000;
const MAX_ENUMERATE_PATHS: usize = 200;
const MAX_ENUMERATE_BUDGET: u64 = 20_000_000;
const MAX_YENS_K: usize = 100;
const MAX_YENS_CANDIDATES: usize = 500;
const MAX_REACH_ENTRIES: usize = 10_000;
const MAX_MEET_SEEDS: usize = 64;
const MAX_PPR_PUSHES: usize = 2_000_000;
const MAX_PPR_LIMIT: usize = 1_000;

pub(super) async fn schema_handler(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> Response {
    schema_handler_impl(state, headers, None).await
}

pub(super) async fn schema_handler_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
) -> Response {
    schema_handler_impl(state, headers, Some(dataset)).await
}

async fn schema_handler_impl(state: Arc<State>, headers: HeaderMap, dataset: Option<String>) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Schema).await {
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

pub(super) fn percent_decode(input: &str) -> String {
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

pub(super) fn query_param(raw: Option<&str>, key: &str) -> Option<String> {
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

pub(super) async fn node_get_query(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Response {
    node_get_query_impl(state, headers, None, raw_query).await
}

pub(super) async fn node_get_query_graph(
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
    let mut audit = match Audit::begin(&state, &headers, Endpoint::NodeGet).await {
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

pub(super) async fn nodes_search(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Response {
    nodes_search_impl(state, headers, None, raw_query).await
}

pub(super) async fn nodes_search_graph(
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
    let mut audit = match Audit::begin(&state, &headers, Endpoint::NodeSearch).await {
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

pub(super) async fn node_get(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(node_ref): AxumPath<String>,
    RawQuery(raw_query): RawQuery,
) -> Response {
    node_get_impl(state, headers, None, node_ref, raw_query).await
}

pub(super) async fn node_get_graph(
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
    let mut audit = match Audit::begin(&state, &headers, Endpoint::NodeGet).await {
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

pub(super) async fn components_handler(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Response {
    components_handler_impl(state, headers, None, raw_query).await
}

pub(super) async fn components_handler_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    RawQuery(raw_query): RawQuery,
) -> Response {
    components_handler_impl(state, headers, Some(dataset), raw_query).await
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn components_handler_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    raw_query: Option<String>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Components).await {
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

pub(super) async fn pair(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<PairRequest>, JsonRejection>,
) -> Response {
    pair_impl(state, headers, None, body).await
}

pub(super) async fn pair_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<PairRequest>, JsonRejection>,
) -> Response {
    pair_impl(state, headers, Some(dataset), body).await
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn pair_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<PairRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Pair).await {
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

pub(super) async fn yens(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<YensRequest>, JsonRejection>,
) -> Response {
    yens_impl(state, headers, None, body).await
}

pub(super) async fn yens_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<YensRequest>, JsonRejection>,
) -> Response {
    yens_impl(state, headers, Some(dataset), body).await
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn yens_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<YensRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Yens).await {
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

pub(super) async fn shortest(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<EnumerateRequest>, JsonRejection>,
) -> Response {
    enumerate_endpoint(state, headers, None, body, true, Endpoint::Shortest).await
}

pub(super) async fn shortest_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<EnumerateRequest>, JsonRejection>,
) -> Response {
    enumerate_endpoint(state, headers, Some(dataset), body, true, Endpoint::Shortest).await
}

pub(super) async fn pattern(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<EnumerateRequest>, JsonRejection>,
) -> Response {
    enumerate_endpoint(state, headers, None, body, false, Endpoint::Pattern).await
}

pub(super) async fn pattern_graph(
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
    let mut audit = match Audit::begin(&state, &headers, endpoint).await {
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

pub(super) async fn expand_handler(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<ExpandRequest>, JsonRejection>,
) -> Response {
    expand_handler_impl(state, headers, None, body).await
}

pub(super) async fn expand_handler_graph(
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
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Expand).await {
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

pub(super) async fn reach_handler(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<ReachRequest>, JsonRejection>,
) -> Response {
    reach_handler_impl(state, headers, None, body).await
}

pub(super) async fn reach_handler_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<ReachRequest>, JsonRejection>,
) -> Response {
    reach_handler_impl(state, headers, Some(dataset), body).await
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn reach_handler_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<ReachRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Reach).await {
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

pub(super) async fn meet_handler(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<MeetRequest>, JsonRejection>,
) -> Response {
    meet_handler_impl(state, headers, None, body).await
}

pub(super) async fn meet_handler_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<MeetRequest>, JsonRejection>,
) -> Response {
    meet_handler_impl(state, headers, Some(dataset), body).await
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn meet_handler_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<MeetRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Meet).await {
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

pub(super) async fn cycles_handler(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<CyclesRequest>, JsonRejection>,
) -> Response {
    cycles_handler_impl(state, headers, None, body).await
}

pub(super) async fn cycles_handler_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<CyclesRequest>, JsonRejection>,
) -> Response {
    cycles_handler_impl(state, headers, Some(dataset), body).await
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn cycles_handler_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<CyclesRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Cycles).await {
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
        let temporal = parse_temporal(req.temporal.as_ref()).map_err(Failure::bad_request)?;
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
            temporal: Some(temporal),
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

pub(super) async fn ppr_handler(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<PprRequest>, JsonRejection>,
) -> Response {
    ppr_handler_impl(state, headers, None, body).await
}

pub(super) async fn ppr_handler_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<PprRequest>, JsonRejection>,
) -> Response {
    ppr_handler_impl(state, headers, Some(dataset), body).await
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn ppr_handler_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<PprRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::Ppr).await {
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
