//! Native Model Context Protocol (MCP) JSON-RPC 2.0 server for `GraphRAG` and investigation agents.
//!
//! Shared between two transports:
//! - **Streamable HTTP**: `POST /mcp` in `rgraphd` (enforcing Bearer auth and per-client `allowed_graphs` ACLs);
//! - **stdio**: the standalone `rgraph-mcp` binary reading newline-delimited JSON-RPC from stdin.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{Value, json};

use rgraph_core::analytics;
use rgraph_core::engine::{HopStageSpec, QueryEngine, QuerySpec};
use rgraph_core::graph::CancelToken;
use rgraph_core::report::{neighbourhood_to_mermaid, paths_to_mermaid};
use rgraph_core::schema::Profile;
use rgraph_core::search::{Mask, Path, Potential};
use rgraph_core::snapshot::Snapshot;

use super::dto::{
    ExpandResponse, HopStageRequest, MAX_NAMED_PREDICATES, MeetBridgeOut, MeetLegOut, NamedPredicateRequest, NodeOut,
    PathOut, PprScoreOut, SchemaResponse, StatsOut, TemporalRequest, parse_direction, parse_edge_predicate_with_named,
    parse_edge_types, parse_hop_template, parse_label_filter, parse_temporal,
};
use super::pool::{AcquireError, ClientSlot, SlotRefusal};
use super::{GraphSlot, State, build_resolved_view, select_accelerator};

/// Default MCP protocol version advertised during `initialize`.
pub const PROTOCOL_VERSION: &str = "2025-03-26";
const SUPPORTED_PROTOCOL_VERSIONS: [&str; 2] = ["2025-03-26", "2024-11-05"];

const ERR_PARSE: i64 = -32700;
const ERR_INVALID_REQUEST: i64 = -32600;
const ERR_METHOD_NOT_FOUND: i64 = -32601;
const ERR_INVALID_PARAMS: i64 = -32602;
const ERR_INTERNAL: i64 = -32603;
const ERR_FORBIDDEN: i64 = -32003;
const ERR_NOT_FOUND: i64 = -32004;
const ERR_BUSY: i64 = -32029;

const MAX_HOPS_LIMIT: u8 = 16;
const MAX_EXPAND_DEPTH: u8 = 6;
const MAX_MEET_SEEDS: usize = 64;
const MAX_PPR_PUSHES: usize = 500_000;
/// Maximum byte length accepted for a JSON-RPC 2.0 string `id`.
pub const MAX_JSONRPC_ID_LEN: usize = 256;

/// Hard output budgets enforced across all MCP tools to keep LLM agent context bounded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct McpLimits {
    /// Maximum nodes / entities / bridges / scores returned by a single tool invocation.
    pub max_nodes: usize,
    /// Maximum paths / cycles returned by a single tool invocation.
    pub max_paths: usize,
}

impl Default for McpLimits {
    fn default() -> Self {
        Self { max_nodes: 50, max_paths: 10 }
    }
}

/// Caller identity and dataset ACL context for one MCP invocation.
#[derive(Debug, Clone)]
pub struct McpContext {
    pub client_name: String,
    pub allowed_graphs: Option<Vec<String>>,
    pub limits: McpLimits,
    /// Set to `true` when the transport layer (`POST /mcp`) already holds a [`ClientSlot`]
    /// for this request so tool handlers do not double-acquire.
    pub slot_held: bool,
}

impl McpContext {
    /// Unrestricted context suitable for local `rgraph-mcp` stdio usage.
    #[must_use]
    pub fn unrestricted(limits: McpLimits) -> Self {
        Self { client_name: "stdio".to_string(), allowed_graphs: None, limits, slot_held: false }
    }

    #[must_use]
    pub fn can_access_graph(&self, dataset: &str) -> bool {
        match self.allowed_graphs.as_deref() {
            None => true,
            Some(list) => list.iter().any(|g| g == dataset),
        }
    }
}

fn rpc_ok(id: &Value, result: &Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    })
}

fn rpc_err(id: &Value, code: i64, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message.into(),
        },
    })
}

fn tool_ok(payload: &Value, mermaid: Option<&str>) -> Value {
    let json_text = serde_json::to_string(payload).unwrap_or_else(|_| "{}".to_string());
    let mut content = vec![json!({ "type": "text", "text": json_text })];
    if let Some(mmd) = mermaid
        && !mmd.trim().is_empty()
    {
        content.push(json!({ "type": "text", "text": format!("```mermaid\n{mmd}```") }));
    }
    json!({
        "content": content,
        "structuredContent": payload,
        "isError": false,
    })
}

fn tool_err(message: impl Into<String>) -> Value {
    let msg = message.into();
    json!({
        "content": [{ "type": "text", "text": msg }],
        "isError": true,
    })
}

enum DispatchErr {
    Rpc(i64, String),
    Tool(String),
}

impl DispatchErr {
    fn invalid_params(msg: impl Into<String>) -> Self {
        Self::Rpc(ERR_INVALID_PARAMS, msg.into())
    }

    fn internal(msg: impl Into<String>) -> Self {
        Self::Rpc(ERR_INTERNAL, msg.into())
    }
}

/// Audit metadata extracted from an MCP JSON-RPC 2.0 invocation for HTTP logging & metrics.
#[derive(Debug, Default, Clone)]
pub(crate) struct McpAuditMeta {
    pub method: Option<String>,
    pub tool: Option<String>,
    pub dataset: Option<String>,
    pub rpc_error_code: Option<i64>,
    pub tool_error: bool,
}

/// Process a single raw JSON-RPC 2.0 payload and return both response and audit metadata.
pub(crate) async fn handle_jsonrpc_bytes_with_meta(
    state: &Arc<State>,
    ctx: &McpContext,
    raw: &[u8],
) -> (Option<Value>, McpAuditMeta) {
    let value: Value = match serde_json::from_slice(raw) {
        Ok(v) => v,
        Err(e) => {
            let meta = McpAuditMeta { rpc_error_code: Some(ERR_PARSE), ..McpAuditMeta::default() };
            return (Some(rpc_err(&Value::Null, ERR_PARSE, format!("parse error: {e}"))), meta);
        }
    };
    let mut meta = McpAuditMeta::default();
    if let Some(obj) = value.as_object() {
        meta.method = obj.get("method").and_then(Value::as_str).map(ToString::to_string);
        if meta.method.as_deref() == Some("tools/call")
            && let Some(params) = obj.get("params").and_then(Value::as_object)
        {
            meta.tool = params.get("name").and_then(Value::as_str).map(ToString::to_string);
            meta.dataset = params
                .get("arguments")
                .and_then(Value::as_object)
                .and_then(|a| a.get("dataset"))
                .and_then(Value::as_str)
                .map(ToString::to_string);
        }
    }
    let resp = handle_jsonrpc_value(state, ctx, value).await;
    if let Some(ref payload) = resp {
        if let Some(code) = payload.get("error").and_then(|e| e.get("code")).and_then(Value::as_i64) {
            meta.rpc_error_code = Some(code);
        }
        if let Some(res) = payload.get("result") {
            if res.get("isError").and_then(Value::as_bool) == Some(true) {
                meta.tool_error = true;
            }
            if meta.dataset.is_none()
                && let Some(ds) = res.get("structuredContent").and_then(|sc| sc.get("dataset")).and_then(Value::as_str)
            {
                meta.dataset = Some(ds.to_string());
            }
        }
    }
    (resp, meta)
}

/// Process a single raw JSON-RPC 2.0 payload.
///
/// Returns `Some(response)` for requests, `None` for JSON-RPC notifications (no `id`),
/// and `Some(error_response)` for JSON-RPC parse/protocol errors.
pub async fn handle_jsonrpc_bytes(state: &Arc<State>, ctx: &McpContext, raw: &[u8]) -> Option<Value> {
    handle_jsonrpc_bytes_with_meta(state, ctx, raw).await.0
}

/// Process a parsed JSON-RPC 2.0 request/notification value.
pub async fn handle_jsonrpc_value(state: &Arc<State>, ctx: &McpContext, req: Value) -> Option<Value> {
    let Some(obj) = req.as_object() else {
        return Some(rpc_err(&Value::Null, ERR_INVALID_REQUEST, "JSON-RPC request must be a JSON object"));
    };

    let has_id = obj.contains_key("id");
    let id = obj.get("id").cloned().unwrap_or(Value::Null);
    if has_id && !(id.is_string() || id.is_number() || id.is_null()) {
        return Some(rpc_err(&Value::Null, ERR_INVALID_REQUEST, "JSON-RPC 'id' must be string, number, or null"));
    }
    if let Some(s) = id.as_str()
        && s.len() > MAX_JSONRPC_ID_LEN
    {
        return Some(rpc_err(
            &Value::Null,
            ERR_INVALID_REQUEST,
            format!("JSON-RPC string 'id' exceeds {MAX_JSONRPC_ID_LEN} byte limit"),
        ));
    }

    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Some(rpc_err(&id, ERR_INVALID_REQUEST, "jsonrpc field must be \"2.0\""));
    }

    let Some(method) = obj.get("method").and_then(Value::as_str) else {
        return Some(rpc_err(&id, ERR_INVALID_REQUEST, "missing or non-string 'method' field"));
    };

    let params = obj.get("params").cloned().unwrap_or(Value::Null);

    // JSON-RPC notifications omit `id` and MUST NOT receive a response body.
    if !has_id {
        return None;
    }

    let result = match method {
        "initialize" => Ok(handle_initialize(&params)),
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({ "tools": tool_definitions(ctx.limits) })),
        "tools/call" => handle_tools_call(state, ctx, params).await,
        other if other.starts_with("notifications/") => Ok(json!({})),
        other => Err((ERR_METHOD_NOT_FOUND, format!("method '{other}' not found"))),
    };

    Some(match result {
        Ok(v) => rpc_ok(&id, &v),
        Err((code, msg)) => rpc_err(&id, code, msg),
    })
}

fn handle_initialize(params: &Value) -> Value {
    let negotiated = params
        .get("protocolVersion")
        .and_then(Value::as_str)
        .filter(|v| SUPPORTED_PROTOCOL_VERSIONS.contains(v))
        .unwrap_or(PROTOCOL_VERSION);
    json!({
        "protocolVersion": negotiated,
        "capabilities": {
            "tools": { "listChanged": false }
        },
        "serverInfo": {
            "name": "rgraph-mcp",
            "version": rgraph_core::VERSION,
        },
        "instructions": "Query zero-copy RGRAPH01 graph snapshots for entity search, shortest/k-shortest paths, common bridges, cycles, induced neighbourhoods, and Personalized PageRank proximity. Call graph_schema first to inspect available datasets, labels, edge types, and profiles."
    })
}

/// Return the MCP `tools/list` schema definitions for all 8 `GraphRAG` investigation tools.
#[must_use]
#[allow(clippy::too_many_lines)]
pub fn tool_definitions(limits: McpLimits) -> Vec<Value> {
    let max_nodes = limits.max_nodes.max(1);
    let max_paths = limits.max_paths.max(1);
    let common_filter_props = json!({
        "dataset": { "type": "string", "description": "Optional dataset name (defaults to server default dataset)." },
        "profile": { "type": "string", "description": "Optional query profile defined in the dataset schema." },
        "direction": { "type": "string", "enum": ["undirected", "outgoing", "incoming", "schema", "schema_reverse"] },
        "hubDegree": { "type": "integer", "minimum": 0, "description": "Optional hub degree threshold override (0 disables hub pruning)." },
        "edgeTypes": { "type": "array", "items": { "type": "string" }, "description": "Restrict traversal to these edge type names." },
        "allowedLabels": { "type": "array", "items": { "type": "string" }, "description": "Restrict intermediate nodes to these labels." },
        "excludeLabels": { "type": "array", "items": { "type": "string" }, "description": "Exclude intermediate nodes with these labels." },
        "minTs": { "type": "integer", "description": "Minimum edge timestamp (hot column predicate)." },
        "maxTs": { "type": "integer", "description": "Maximum edge timestamp (hot column predicate)." },
        "minAmount": { "type": "number", "description": "Minimum edge amount (hot column predicate)." },
        "maxAmount": { "type": "number", "description": "Maximum edge amount (hot column predicate)." },
        "namedPredicates": {
            "type": "array",
            "maxItems": MAX_NAMED_PREDICATES,
            "description": "Extensible RGRAPH01 named hot-column predicates (node or arc scope).",
            "items": {
                "type": "object",
                "additionalProperties": false,
                "required": ["name", "scope"],
                "properties": {
                    "name": { "type": "string" },
                    "scope": { "type": "string", "enum": ["node", "arc", "edge"] },
                    "type": { "type": "string", "enum": ["i64", "u32", "f32", "f64"] },
                    "min": { "type": "number" },
                    "max": { "type": "number" },
                    "in": { "type": "array", "items": { "type": "integer", "minimum": 0 } }
                }
            }
        },
        "includeAttrs": { "type": "boolean", "default": false, "description": "Include node and edge attributes in the output." }
    });

    let merge_props = |extra: Value| -> Value {
        let mut out = common_filter_props.as_object().cloned().unwrap_or_default();
        if let Some(m) = extra.as_object() {
            for (k, v) in m {
                out.insert(k.clone(), v.clone());
            }
        }
        Value::Object(out)
    };

    vec![
        json!({
            "name": "graph_schema",
            "description": "List accessible graph datasets and inspect labels, edge types, query profiles, and node/edge counts for a dataset.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "dataset": { "type": "string", "description": "Optional dataset name to inspect (defaults to default dataset)." }
                }
            }
        }),
        json!({
            "name": "find_entities",
            "description": "Search entities by case-insensitive key/name substring or list highest-degree hubs when query is omitted.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "dataset": { "type": "string", "description": "Optional dataset name." },
                    "query": { "type": "string", "description": "Case-insensitive substring over node keys/names (omit for top-degree hubs)." },
                    "label": { "type": "string", "description": "Optional node label filter." },
                    "sort": { "type": "string", "enum": ["relevance", "degree"], "default": "relevance" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": max_nodes, "default": 20.min(max_nodes) },
                    "includeAttrs": { "type": "boolean", "default": false }
                }
            }
        }),
        json!({
            "name": "shortest_path",
            "description": "Find the cheapest hop-constrained weighted path (optionally chronological temporal or hop-typed template) between two entities, returning deterministic JSON and a Mermaid diagram.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["source", "target"],
                "properties": merge_props(json!({
                    "source": { "type": "string", "description": "Source node reference ('Label:key', 'key', or '#id')." },
                    "target": { "type": "string", "description": "Target node reference ('Label:key', 'key', or '#id')." },
                    "maxHops": { "type": "integer", "minimum": 1, "maximum": MAX_HOPS_LIMIT },
                    "costCap": { "type": "number", "exclusiveMinimum": 0 },
                    "temporal": {
                        "type": "object",
                        "additionalProperties": false,
                        "properties": {
                            "monotonic": { "type": "boolean" },
                            "minTs": { "type": "integer" },
                            "maxTs": { "type": "integer" },
                            "minGap": { "type": "integer" },
                            "maxGap": { "type": "integer" }
                        }
                    },
                    "hopTemplate": {
                        "type": "array",
                        "maxItems": MAX_HOPS_LIMIT,
                        "items": {
                            "type": "object",
                            "additionalProperties": false,
                            "properties": {
                                "edgeTypes": { "type": "array", "items": { "type": "string" } },
                                "targetLabels": { "type": "array", "items": { "type": "string" } }
                            }
                        }
                    }
                }))
            }
        }),
        json!({
            "name": "k_shortest_paths",
            "description": "Find Yen's top-k loopless hop-constrained weighted paths between two entities with deterministic JSON and Mermaid output.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["source", "target"],
                "properties": merge_props(json!({
                    "source": { "type": "string", "description": "Source node reference." },
                    "target": { "type": "string", "description": "Target node reference." },
                    "k": { "type": "integer", "minimum": 1, "maximum": max_paths, "default": 5.min(max_paths) },
                    "maxHops": { "type": "integer", "minimum": 1, "maximum": MAX_HOPS_LIMIT },
                    "costCap": { "type": "number", "exclusiveMinimum": 0 },
                    "temporal": {
                        "type": "object",
                        "additionalProperties": false,
                        "properties": {
                            "monotonic": { "type": "boolean" },
                            "minTs": { "type": "integer" },
                            "maxTs": { "type": "integer" },
                            "minGap": { "type": "integer" },
                            "maxGap": { "type": "integer" }
                        }
                    },
                    "hopTemplate": {
                        "type": "array",
                        "maxItems": MAX_HOPS_LIMIT,
                        "items": {
                            "type": "object",
                            "additionalProperties": false,
                            "properties": {
                                "edgeTypes": { "type": "array", "items": { "type": "string" } },
                                "targetLabels": { "type": "array", "items": { "type": "string" } }
                            }
                        }
                    }
                }))
            }
        }),
        json!({
            "name": "common_bridges",
            "description": "Discover common bridge entities reachable from multiple seed entities within hop and cost bounds, including per-seed cost/hop legs.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["seeds"],
                "properties": merge_props(json!({
                    "seeds": { "type": "array", "items": { "type": "string" }, "minItems": 2, "maxItems": MAX_MEET_SEEDS },
                    "minSeeds": { "type": "integer", "minimum": 2 },
                    "maxHops": { "type": "integer", "minimum": 1, "maximum": MAX_HOPS_LIMIT },
                    "costCap": { "type": "number", "exclusiveMinimum": 0 },
                    "limit": { "type": "integer", "minimum": 1, "maximum": max_nodes, "default": 20.min(max_nodes) }
                }))
            }
        }),
        json!({
            "name": "find_cycles",
            "description": "Detect bounded simple cycles (e.g. round-tripping or circular ownership loops) returning to a seed entity, with deterministic JSON and Mermaid output.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["seed"],
                "properties": merge_props(json!({
                    "seed": { "type": "string", "description": "Seed node reference." },
                    "minHops": { "type": "integer", "minimum": 2, "maximum": MAX_HOPS_LIMIT, "default": 2 },
                    "maxHops": { "type": "integer", "minimum": 2, "maximum": MAX_HOPS_LIMIT, "description": "Maximum cycle length (defaults to min(profile.max_hops, 6))." },
                    "costCap": { "type": "number", "exclusiveMinimum": 0 },
                    "limit": { "type": "integer", "minimum": 1, "maximum": max_paths, "default": 5.min(max_paths) }
                }))
            }
        }),
        json!({
            "name": "expand_neighbourhood",
            "description": "Extract a deterministic k-hop induced subgraph around an entity with hub pruning, JSON nodes/edges, and a Mermaid diagram.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["node"],
                "properties": merge_props(json!({
                    "node": { "type": "string", "description": "Center node reference." },
                    "depth": { "type": "integer", "minimum": 1, "maximum": MAX_EXPAND_DEPTH, "default": 2 },
                    "limit": { "type": "integer", "minimum": 1, "maximum": max_nodes, "default": 25.min(max_nodes) }
                }))
            }
        }),
        json!({
            "name": "ppr_neighborhood",
            "description": "Score nearby entities using Local Push Personalized PageRank seeded at one or more entities.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["seeds"],
                "properties": merge_props(json!({
                    "seeds": { "type": "array", "items": { "type": "string" }, "minItems": 1, "maxItems": MAX_MEET_SEEDS },
                    "alpha": { "type": "number", "exclusiveMinimum": 0, "exclusiveMaximum": 1, "default": 0.15 },
                    "eps": { "type": "number", "exclusiveMinimum": 0, "default": 0.0001 },
                    "maxPushes": { "type": "integer", "minimum": 1, "maximum": MAX_PPR_PUSHES, "default": 200_000 },
                    "limit": { "type": "integer", "minimum": 1, "maximum": max_nodes, "default": 20.min(max_nodes) }
                }))
            }
        }),
    ]
}

async fn handle_tools_call(state: &Arc<State>, ctx: &McpContext, params: Value) -> Result<Value, (i64, String)> {
    let Some(obj) = params.as_object() else {
        return Err((ERR_INVALID_PARAMS, "tools/call params must be an object".to_string()));
    };
    let Some(name) = obj.get("name").and_then(Value::as_str) else {
        return Err((ERR_INVALID_PARAMS, "tools/call missing required string field 'name'".to_string()));
    };
    let args = match obj.get("arguments") {
        None | Some(Value::Null) => Value::Object(serde_json::Map::new()),
        Some(v) if v.is_object() => v.clone(),
        Some(_) => return Err((ERR_INVALID_PARAMS, "tools/call 'arguments' must be an object".to_string())),
    };

    let outcome = match name {
        "graph_schema" => tool_graph_schema(state, ctx, args),
        "find_entities" => tool_find_entities(state, ctx, args).await,
        "shortest_path" => tool_shortest_path(state, ctx, args).await,
        "k_shortest_paths" => tool_k_shortest_paths(state, ctx, args).await,
        "common_bridges" => tool_common_bridges(state, ctx, args).await,
        "find_cycles" => tool_find_cycles(state, ctx, args).await,
        "expand_neighbourhood" | "expand_neighborhood" => tool_expand_neighbourhood(state, ctx, args).await,
        "ppr_neighborhood" => tool_ppr_neighborhood(state, ctx, args).await,
        other => Err(DispatchErr::invalid_params(format!("unknown tool '{other}'"))),
    };

    match outcome {
        Ok(val) => Ok(val),
        Err(DispatchErr::Rpc(code, msg)) => Err((code, msg)),
        Err(DispatchErr::Tool(msg)) => Ok(tool_err(msg)),
    }
}

fn resolve_slot(state: &State, ctx: &McpContext, dataset: Option<&str>) -> Result<Arc<GraphSlot>, DispatchErr> {
    if let Some(name) = dataset {
        if !ctx.can_access_graph(name) {
            return Err(DispatchErr::Rpc(
                ERR_FORBIDDEN,
                format!("forbidden: client '{}' is not permitted to access dataset '{name}'", ctx.client_name),
            ));
        }
        return state
            .graph(name)
            .cloned()
            .ok_or_else(|| DispatchErr::Rpc(ERR_NOT_FOUND, format!("dataset '{name}' not found")));
    }

    if ctx.can_access_graph(&state.default_graph) {
        return Ok(Arc::clone(state.default_slot()));
    }
    if let Some((_, slot)) = state.graphs().iter().find(|(k, _)| ctx.can_access_graph(k)) {
        return Ok(Arc::clone(slot));
    }
    Err(DispatchErr::Rpc(ERR_FORBIDDEN, format!("forbidden: client '{}' has no accessible datasets", ctx.client_name)))
}

fn acquire_client_slot(state: &State, ctx: &McpContext) -> Result<Option<Arc<ClientSlot>>, DispatchErr> {
    if state.is_shutting_down() {
        return Err(DispatchErr::Rpc(ERR_BUSY, "service is shutting down".to_string()));
    }
    if ctx.slot_held {
        return Ok(None);
    }
    state.client_limits.try_acquire(&ctx.client_name).map(|s| Some(Arc::new(s))).map_err(|refusal| match refusal {
        SlotRefusal::ClientLimit => DispatchErr::Rpc(ERR_BUSY, "client concurrency limit reached".to_string()),
        SlotRefusal::BatchLimit => DispatchErr::Rpc(ERR_BUSY, "shared batch concurrency limit reached".to_string()),
    })
}

fn resolve_profile(slot: &GraphSlot, snap: &Snapshot, requested: Option<&str>) -> Result<Profile, DispatchErr> {
    QueryEngine::new(snap)
        .with_default_profile(&slot.config.default_profile)
        .resolve_profile(requested)
        .map_err(|e| DispatchErr::invalid_params(e.to_string()))
}

fn parse_args<T: for<'de> Deserialize<'de>>(args: Value) -> Result<T, DispatchErr> {
    serde_json::from_value(args).map_err(|e| DispatchErr::invalid_params(format!("invalid tool arguments: {e}")))
}

fn validate_hops(hops: u8) -> Result<u8, DispatchErr> {
    if hops == 0 || hops > MAX_HOPS_LIMIT {
        return Err(DispatchErr::invalid_params(format!("maxHops must be in 1..={MAX_HOPS_LIMIT}, got {hops}")));
    }
    Ok(hops)
}

fn validate_cost_cap(cap: f64) -> Result<f64, DispatchErr> {
    if !cap.is_finite() || cap <= 0.0 {
        return Err(DispatchErr::invalid_params(format!("costCap must be finite and > 0.0, got {cap}")));
    }
    Ok(cap)
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CommonFilterArgs {
    #[serde(default)]
    dataset: Option<String>,
    #[serde(default)]
    profile: Option<String>,
    #[serde(default)]
    direction: Option<String>,
    #[serde(default, alias = "hubThreshold")]
    hub_degree: Option<u32>,
    #[serde(default)]
    edge_types: Option<Vec<String>>,
    #[serde(default)]
    allowed_labels: Option<Vec<String>>,
    #[serde(default)]
    exclude_labels: Option<Vec<String>>,
    #[serde(default)]
    min_ts: Option<i64>,
    #[serde(default)]
    max_ts: Option<i64>,
    #[serde(default)]
    min_amount: Option<f64>,
    #[serde(default)]
    max_amount: Option<f64>,
    #[serde(default)]
    named_predicates: Option<Vec<NamedPredicateRequest>>,
    #[serde(default)]
    include_attrs: bool,
}

async fn acquire_sparse(
    state: &State,
    timeout: Duration,
    node_count: usize,
) -> Result<super::pool::Lease, DispatchErr> {
    state.arenas.acquire_sparse(timeout, node_count).await.map_err(|err| match err {
        AcquireError::Timeout => DispatchErr::Tool("timed out waiting for a free search arena".to_string()),
        AcquireError::Closed => DispatchErr::Tool("service is shutting down".to_string()),
        AcquireError::DenseDisabled => DispatchErr::Tool(
            "query exceeded sparse arena capacity and dense arenas are disabled (dense_permits = 0); narrow max_hops/cost_cap or increase sparse_max_cap/dense_permits"
                .to_string(),
        ),
    })
}

async fn acquire_dense(state: &State, timeout: Duration, node_count: usize) -> Result<super::pool::Lease, DispatchErr> {
    state.arenas.acquire_dense(timeout, node_count).await.map_err(|err| match err {
        AcquireError::Timeout => DispatchErr::Tool("timed out waiting for a dense search arena".to_string()),
        AcquireError::Closed => DispatchErr::Tool("service is shutting down".to_string()),
        AcquireError::DenseDisabled => DispatchErr::Tool(
            "query exceeded sparse arena capacity and dense arenas are disabled (dense_permits = 0); narrow max_hops/cost_cap or increase sparse_max_cap/dense_permits"
                .to_string(),
        ),
    })
}

fn remaining_budget(deadline: Instant) -> Result<Duration, DispatchErr> {
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
        Err(DispatchErr::Tool("query exceeded request_timeout and was cancelled".to_string()))
    } else {
        Ok(rem)
    }
}

async fn run_blocking<T, F>(state: &State, timeout: Duration, f: F) -> Result<T, DispatchErr>
where
    T: Send + 'static,
    F: FnOnce(Arc<AtomicBool>, Instant) -> Result<(T, bool), DispatchErr> + Send + 'static,
{
    let cancel = Arc::new(AtomicBool::new(false));
    let deadline = Instant::now() + timeout;
    let c2 = Arc::clone(&cancel);
    let handle = tokio::task::spawn_blocking(move || f(c2, deadline));
    match tokio::time::timeout(timeout, handle).await {
        Ok(Ok(Ok((val, cancelled)))) => {
            if cancelled || cancel.load(Ordering::Relaxed) {
                state.metrics.record_cancelled();
                Err(DispatchErr::Tool("query exceeded request_timeout and was cancelled".to_string()))
            } else {
                Ok(val)
            }
        }
        Ok(Ok(Err(e))) => Err(e),
        Ok(Err(e)) => Err(DispatchErr::internal(format!("worker failed: {e}"))),
        Err(_) => {
            cancel.store(true, Ordering::Relaxed);
            state.metrics.record_cancelled();
            Err(DispatchErr::Tool("query exceeded request_timeout and was cancelled".to_string()))
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct GraphSchemaArgs {
    #[serde(default)]
    dataset: Option<String>,
}

fn tool_graph_schema(state: &State, ctx: &McpContext, args: Value) -> Result<Value, DispatchErr> {
    let req: GraphSchemaArgs = parse_args(args)?;
    let mut accessible: Vec<Value> = Vec::new();
    for (name, slot) in state.graphs() {
        if !ctx.can_access_graph(name) {
            continue;
        }
        let loaded = slot.loaded();
        accessible.push(json!({
            "name": name,
            "default": name == &state.default_graph,
            "snapshotDataset": loaded.snapshot.provenance.dataset,
            "nodeCount": loaded.snapshot.provenance.node_count,
            "edgeCount": loaded.snapshot.provenance.edge_count,
            "defaultProfile": slot.config.default_profile,
        }));
    }

    let selected_slot = resolve_slot(state, ctx, req.dataset.as_deref())?;

    let snap = selected_slot.loaded().snapshot.clone();
    let schema = SchemaResponse::from_schema(&snap.schema);
    let payload = json!({
        "dataset": selected_slot.name,
        "defaultDataset": if ctx.can_access_graph(&state.default_graph) { state.default_graph.clone() } else { selected_slot.name.clone() },
        "datasets": accessible,
        "nodeCount": snap.provenance.node_count,
        "edgeCount": snap.provenance.edge_count,
        "budget": {
            "maxNodes": ctx.limits.max_nodes,
            "maxPaths": ctx.limits.max_paths,
        },
        "schema": schema,
    });
    Ok(tool_ok(&payload, None))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FindEntitiesArgs {
    #[serde(default)]
    dataset: Option<String>,
    #[serde(default)]
    query: Option<String>,
    #[serde(default)]
    label: Option<String>,
    #[serde(default)]
    sort: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    include_attrs: bool,
}

async fn tool_find_entities(state: &Arc<State>, ctx: &McpContext, args: Value) -> Result<Value, DispatchErr> {
    let req: FindEntitiesArgs = parse_args(args)?;
    let slot = resolve_slot(state, ctx, req.dataset.as_deref())?;
    let ds_name = slot.name.clone();
    let (loaded, delta) = slot.loaded_with_delta();
    let snap = Arc::clone(&loaded.snapshot);

    let max_nodes = ctx.limits.max_nodes.max(1);
    let limit = req.limit.unwrap_or_else(|| 20.min(max_nodes));
    if limit == 0 {
        return Err(DispatchErr::invalid_params("limit must be >= 1"));
    }
    let effective_limit = limit.min(max_nodes);
    let sort_degree = match req.sort.as_deref() {
        None | Some("" | "relevance") => false,
        Some("degree") => true,
        Some(other) => {
            return Err(DispatchErr::invalid_params(format!(
                "invalid sort '{other}' (expected 'relevance' or 'degree')"
            )));
        }
    };
    let label_filter = match req.label.as_deref().filter(|s| !s.trim().is_empty()) {
        Some(name) => Some(
            snap.schema
                .label_by_name(name)
                .ok_or_else(|| DispatchErr::invalid_params(format!("unknown label '{name}'")))?,
        ),
        None => None,
    };
    let q = req.query.unwrap_or_default();
    let include_attrs = req.include_attrs;
    let client_slot = acquire_client_slot(state, ctx)?;
    let t0 = Instant::now();

    let payload = run_blocking(state, state.config.request_timeout, move |cancel, deadline| {
        let _ = &client_slot;
        let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
        let ids = if q.trim().is_empty() {
            snap.top_degree_nodes_with_cancel(label_filter, effective_limit, token)
        } else if sort_degree {
            snap.search_nodes_by_degree(&q, label_filter, effective_limit, token)
        } else {
            snap.search_nodes(&q, label_filter, effective_limit, token)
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
        Ok((
            json!({
                "dataset": ds_name,
                "nodes": nodes,
                "count": count,
                "limitApplied": effective_limit,
                "elapsedMs": t0.elapsed().as_secs_f64() * 1000.0,
            }),
            cancelled,
        ))
    })
    .await?;

    Ok(tool_ok(&payload, None))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ShortestPathArgs {
    source: String,
    target: String,
    #[serde(default)]
    max_hops: Option<u8>,
    #[serde(default)]
    cost_cap: Option<f64>,
    #[serde(default)]
    temporal: Option<TemporalRequest>,
    #[serde(default)]
    hop_template: Option<Vec<HopStageRequest>>,
    #[serde(flatten)]
    common: CommonFilterArgs,
}

#[allow(clippy::too_many_lines)]
async fn tool_shortest_path(state: &Arc<State>, ctx: &McpContext, args: Value) -> Result<Value, DispatchErr> {
    let req: ShortestPathArgs = parse_args(args)?;
    let slot = resolve_slot(state, ctx, req.common.dataset.as_deref())?;
    let ds_name = slot.name.clone();
    let (loaded, delta) = slot.loaded_with_delta();
    let snap = Arc::clone(&loaded.snapshot);

    let profile = resolve_profile(&slot, &snap, req.common.profile.as_deref())?;
    let dir_override = parse_direction(req.common.direction.as_deref()).map_err(DispatchErr::invalid_params)?;
    let et_override =
        parse_edge_types(&snap.schema, req.common.edge_types.as_deref()).map_err(DispatchErr::invalid_params)?;
    let label_mask =
        parse_label_filter(&snap.schema, req.common.allowed_labels.as_deref(), req.common.exclude_labels.as_deref())
            .map_err(DispatchErr::invalid_params)?;
    let pred = parse_edge_predicate_with_named(
        req.common.min_ts,
        req.common.max_ts,
        req.common.min_amount,
        req.common.max_amount,
        req.common.named_predicates.as_deref(),
    )
    .map_err(DispatchErr::invalid_params)?;
    let temporal_bounds = parse_temporal(req.temporal.as_ref()).map_err(DispatchErr::invalid_params)?;
    let hop_template = parse_hop_template(&snap.schema, req.hop_template.as_deref(), MAX_HOPS_LIMIT as usize)
        .map_err(DispatchErr::invalid_params)?;
    let max_hops = validate_hops(req.max_hops.unwrap_or(profile.max_hops))?;
    let cost_cap = validate_cost_cap(req.cost_cap.unwrap_or(profile.default_cost_cap))?;
    let hub_override = req.common.hub_degree;
    let include_attrs = req.common.include_attrs;
    let src_ref = req.source;
    let dst_ref = req.target;
    let node_count = snap.graph.node_count();
    let client_slot = acquire_client_slot(state, ctx)?;
    let t0 = Instant::now();
    let overall_deadline = t0 + state.config.request_timeout;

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

    let (payload, mermaid) = if let Some(accel) = accel {
        let mut scratch = state.lease_accel_scratch();
        run_blocking(state, remaining_budget(overall_deadline)?, move |cancel, deadline| {
            let _ = &client_slot;
            let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
            let src = snap
                .resolve_ref(&src_ref)
                .ok_or_else(|| DispatchErr::Tool(format!("source node '{src_ref}' not found")))?;
            let dst = snap
                .resolve_ref(&dst_ref)
                .ok_or_else(|| DispatchErr::Tool(format!("target node '{dst_ref}' not found")))?;
            let (path, st) = accel.pair_with_cancel(&snap.graph, &mut scratch, src, dst, cost_cap, max_hops, token);
            let cancelled = st.cancelled || token.is_cancelled();
            let mermaid = if cancelled {
                String::new()
            } else {
                path.as_ref().map_or_default(|p| paths_to_mermaid(&snap, std::slice::from_ref(p)))
            };
            let path_out = if cancelled {
                None
            } else {
                path.as_ref().map(|p| PathOut::from_path_with_delta(&snap, Some(&delta), p, include_attrs))
            };
            let payload = json!({
                "dataset": ds_name,
                "found": path_out.is_some(),
                "path": path_out,
                "mermaid": mermaid,
                "stats": StatsOut {
                    settled: st.settled,
                    relaxed: st.relaxed,
                    elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
                },
            });
            drop(scratch);
            Ok(((payload, mermaid), cancelled))
        })
        .await?
    } else if temporal_bounds.is_active() || hop_template.is_some() {
        let pair_spec = QuerySpec {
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
                    .map(|s| HopStageSpec {
                        edge_types: s.edge_types.filter(|v| !v.is_empty()),
                        target_labels: s.target_labels.filter(|v| !v.is_empty()),
                    })
                    .collect()
            }),
            max_template_stages: Some(MAX_HOPS_LIMIT as usize),
            ..QuerySpec::default()
        };
        run_blocking(state, remaining_budget(overall_deadline)?, move |cancel, deadline| {
            let _ = &client_slot;
            let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
            let src = snap
                .resolve_ref(&src_ref)
                .ok_or_else(|| DispatchErr::Tool(format!("source node '{src_ref}' not found")))?;
            let dst = snap
                .resolve_ref(&dst_ref)
                .ok_or_else(|| DispatchErr::Tool(format!("target node '{dst_ref}' not found")))?;
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            let mut sc = rgraph_core::search::Searcher::new(0);
            let (path, st) = engine
                .pair(&mut sc, src, dst, &pair_spec, token)
                .map_err(|e| DispatchErr::invalid_params(e.to_string()))?;
            let cancelled = st.cancelled || token.is_cancelled();
            let mermaid = path.as_ref().map_or_default(|p| paths_to_mermaid(&snap, std::slice::from_ref(p)));
            let path_out = path.as_ref().map(|p| PathOut::from_path_with_delta(&snap, Some(&delta), p, include_attrs));
            let payload = json!({
                "dataset": ds_name,
                "found": path_out.is_some(),
                "path": path_out,
                "mermaid": mermaid,
                "stats": StatsOut { settled: st.settled, relaxed: st.relaxed, elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0 },
            });
            Ok(((payload, mermaid), cancelled))
        })
        .await?
    } else {
        enum Phase1 {
            Done(Value, String),
            Spilled(rgraph_core::graph::NodeId, rgraph_core::graph::NodeId, bool, Option<Potential>),
        }
        let rem0 = remaining_budget(overall_deadline)?;
        let mut lease = acquire_sparse(state, state.config.queue_timeout.min(rem0), node_count).await?;
        let rem1 = remaining_budget(overall_deadline)?;
        let snap1 = Arc::clone(&snap);
        let delta1 = Arc::clone(&delta);
        let profile1 = profile.clone();
        let pred1 = pred.clone();
        let dataset_phase1 = ds_name.clone();
        let slot_p1 = client_slot.clone();
        let p1 = run_blocking(state, rem1, move |cancel, deadline| {
            let _ = &slot_p1;
            let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
            let src = snap1
                .resolve_ref(&src_ref)
                .ok_or_else(|| DispatchErr::Tool(format!("source node '{src_ref}' not found")))?;
            let dst = snap1
                .resolve_ref(&dst_ref)
                .ok_or_else(|| DispatchErr::Tool(format!("target node '{dst_ref}' not found")))?;
            if src == dst {
                let p = Path { nodes: vec![src], hops: Vec::new(), cost: 0.0 };
                let mermaid = paths_to_mermaid(&snap1, std::slice::from_ref(&p));
                let out = PathOut::from_path_with_delta(&snap1, Some(&delta1), &p, include_attrs);
                let payload = json!({
                    "dataset": dataset_phase1,
                    "found": true,
                    "path": out,
                    "mermaid": mermaid,
                    "stats": StatsOut { settled: 1, relaxed: 0, elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0 },
                });
                return Ok((Phase1::Done(payload, mermaid), false));
            }
            let rules = snap1.profile_rules(&profile1);
            let view = build_resolved_view(
                &snap1,
                &delta1,
                &profile1,
                &rules,
                dir_override,
                hub_override,
                et_override,
                label_mask,
            );
            let flipped = pred1.is_empty() && view.is_reversible() && view.degree(src) > view.degree(dst);
            let (s_node, t_node) = if flipped { (dst, src) } else { (src, dst) };
            let pot = if max_hops > 1 {
                Potential::build_with_cancel(view, &[t_node], cost_cap * 0.5, 65_536, 500_000, token)
            } else {
                None
            };
            let pot_s = pot.as_ref().map_or(0, |p| p.settled);
            let pot_r = pot.as_ref().map_or(0, |p| p.relaxed);
            let (st, raw_path) = if pred1.is_empty() {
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
                let p = if st.cancelled || st.spilled_blocked || token.is_cancelled() {
                    None
                } else {
                    lease.path(view, t_node)
                };
                (st, p)
            } else {
                let named_b = pred1.borrowed_named();
                let ep = pred1.as_edge_predicate(&named_b);
                let fv = view.with_filter(ep);
                let st = lease.run_to_with_cancel(
                    fv,
                    s_node,
                    t_node,
                    cost_cap,
                    max_hops,
                    Mask::default(),
                    pot.as_ref(),
                    token,
                );
                let p = if st.cancelled || st.spilled_blocked || token.is_cancelled() {
                    None
                } else {
                    lease.path(fv, t_node)
                };
                (st, p)
            };
            let cancelled = st.cancelled || token.is_cancelled();
            if !cancelled && st.spilled_blocked {
                return Ok((Phase1::Spilled(s_node, t_node, flipped, pot), false));
            }
            let oriented = raw_path.map(|p| if flipped { p.reversed() } else { p });
            let mermaid = oriented.as_ref().map_or_default(|p| paths_to_mermaid(&snap1, std::slice::from_ref(p)));
            let path_out =
                oriented.as_ref().map(|p| PathOut::from_path_with_delta(&snap1, Some(&delta1), p, include_attrs));
            let payload = json!({
                "dataset": dataset_phase1,
                "found": path_out.is_some(),
                "path": path_out,
                "mermaid": mermaid,
                "stats": StatsOut {
                    settled: st.settled + pot_s,
                    relaxed: st.relaxed + pot_r,
                    elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
                },
            });
            Ok((Phase1::Done(payload, mermaid), cancelled))
        })
        .await?;

        match p1 {
            Phase1::Done(payload, mermaid) => (payload, mermaid),
            Phase1::Spilled(s_node, t_node, flipped, pot) => {
                state.metrics.record_dense_spill();
                let rem2 = remaining_budget(overall_deadline)?;
                let mut dlease = acquire_dense(state, state.config.queue_timeout.min(rem2), node_count).await?;
                let rem3 = remaining_budget(overall_deadline)?;
                let slot_p2 = client_slot.clone();
                run_blocking(state, rem3, move |cancel, deadline| {
                    let _ = &slot_p2;
                    let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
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
                    let pot_s = pot.as_ref().map_or(0, |p| p.settled);
                    let pot_r = pot.as_ref().map_or(0, |p| p.relaxed);
                    let (st, raw_path) = if pred.is_empty() {
                        let st = dlease.run_to_with_cancel(
                            view,
                            s_node,
                            t_node,
                            cost_cap,
                            max_hops,
                            Mask::default(),
                            pot.as_ref(),
                            token,
                        );
                        let p = if st.cancelled || token.is_cancelled() { None } else { dlease.path(view, t_node) };
                        (st, p)
                    } else {
                        let named_b = pred.borrowed_named();
                        let ep = pred.as_edge_predicate(&named_b);
                        let fv = view.with_filter(ep);
                        let st = dlease.run_to_with_cancel(
                            fv,
                            s_node,
                            t_node,
                            cost_cap,
                            max_hops,
                            Mask::default(),
                            pot.as_ref(),
                            token,
                        );
                        let p = if st.cancelled || token.is_cancelled() { None } else { dlease.path(fv, t_node) };
                        (st, p)
                    };
                    let cancelled = st.cancelled || token.is_cancelled();
                    if !cancelled && st.spilled_blocked {
                        return Err(DispatchErr::Tool(
                            "query exceeded dense_arena_max_mb limit; narrow max_hops/cost_cap or increase dense_arena_max_mb"
                                .to_string(),
                        ));
                    }
                    let oriented = raw_path.map(|p| if flipped { p.reversed() } else { p });
                    let mermaid =
                        oriented.as_ref().map_or_default(|p| paths_to_mermaid(&snap, std::slice::from_ref(p)));
                    let path_out =
                        oriented.as_ref().map(|p| PathOut::from_path_with_delta(&snap, Some(&delta), p, include_attrs));
                    let payload = json!({
                        "dataset": ds_name,
                        "found": path_out.is_some(),
                        "path": path_out,
                        "mermaid": mermaid,
                        "stats": StatsOut {
                            settled: st.settled + pot_s,
                            relaxed: st.relaxed + pot_r,
                            elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
                        },
                    });
                    Ok(((payload, mermaid), cancelled))
                })
                .await?
            }
        }
    };

    Ok(tool_ok(&payload, (!mermaid.is_empty()).then_some(mermaid.as_str())))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct KShortestPathsArgs {
    source: String,
    target: String,
    #[serde(default)]
    k: Option<usize>,
    #[serde(default)]
    max_hops: Option<u8>,
    #[serde(default)]
    cost_cap: Option<f64>,
    #[serde(default)]
    temporal: Option<TemporalRequest>,
    #[serde(default)]
    hop_template: Option<Vec<HopStageRequest>>,
    #[serde(flatten)]
    common: CommonFilterArgs,
}

#[allow(clippy::too_many_lines)]
async fn tool_k_shortest_paths(state: &Arc<State>, ctx: &McpContext, args: Value) -> Result<Value, DispatchErr> {
    let req: KShortestPathsArgs = parse_args(args)?;
    let slot = resolve_slot(state, ctx, req.common.dataset.as_deref())?;
    let ds_name = slot.name.clone();
    let (loaded, delta) = slot.loaded_with_delta();
    let snap = Arc::clone(&loaded.snapshot);

    let max_paths = ctx.limits.max_paths.max(1);
    let requested_k = req.k.unwrap_or_else(|| 5.min(max_paths));
    if requested_k == 0 {
        return Err(DispatchErr::invalid_params("k must be >= 1"));
    }
    let k = requested_k.min(max_paths);
    let max_candidates = (k * 10).clamp(30, 500);

    let profile = resolve_profile(&slot, &snap, req.common.profile.as_deref())?;
    let dir_override = parse_direction(req.common.direction.as_deref()).map_err(DispatchErr::invalid_params)?;
    let et_override =
        parse_edge_types(&snap.schema, req.common.edge_types.as_deref()).map_err(DispatchErr::invalid_params)?;
    let label_mask =
        parse_label_filter(&snap.schema, req.common.allowed_labels.as_deref(), req.common.exclude_labels.as_deref())
            .map_err(DispatchErr::invalid_params)?;
    let pred = parse_edge_predicate_with_named(
        req.common.min_ts,
        req.common.max_ts,
        req.common.min_amount,
        req.common.max_amount,
        req.common.named_predicates.as_deref(),
    )
    .map_err(DispatchErr::invalid_params)?;
    let temporal_bounds = parse_temporal(req.temporal.as_ref()).map_err(DispatchErr::invalid_params)?;
    let hop_template = parse_hop_template(&snap.schema, req.hop_template.as_deref(), MAX_HOPS_LIMIT as usize)
        .map_err(DispatchErr::invalid_params)?;
    let max_hops = validate_hops(req.max_hops.unwrap_or(profile.max_hops))?;
    let cost_cap = validate_cost_cap(req.cost_cap.unwrap_or(profile.default_cost_cap))?;
    let hub_override = req.common.hub_degree;
    let include_attrs = req.common.include_attrs;
    let src_ref = req.source;
    let dst_ref = req.target;
    let node_count = snap.graph.node_count();
    let client_slot = acquire_client_slot(state, ctx)?;
    let t0 = Instant::now();
    let overall_deadline = t0 + state.config.request_timeout;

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
                .map(|s| HopStageSpec {
                    edge_types: s.edge_types.filter(|v| !v.is_empty()),
                    target_labels: s.target_labels.filter(|v| !v.is_empty()),
                })
                .collect()
        }),
        max_template_stages: Some(MAX_HOPS_LIMIT as usize),
        ..QuerySpec::default()
    };

    let (payload, mermaid) = if temporal_bounds.is_active() || hop_template.is_some() {
        run_blocking(state, remaining_budget(overall_deadline)?, move |cancel, deadline| {
            let _ = &client_slot;
            let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
            let src = snap
                .resolve_ref(&src_ref)
                .ok_or_else(|| DispatchErr::Tool(format!("source node '{src_ref}' not found")))?;
            let dst = snap
                .resolve_ref(&dst_ref)
                .ok_or_else(|| DispatchErr::Tool(format!("target node '{dst_ref}' not found")))?;
            let engine = QueryEngine::new(&snap).with_delta(&delta);
            let mut sc = rgraph_core::search::Searcher::new(0);
            let (ranked, ystats) = engine
                .yens(&mut sc, src, dst, k, &yens_spec, token)
                .map_err(|e| DispatchErr::invalid_params(e.to_string()))?;
            let cancelled = ystats.cancelled || token.is_cancelled();
            let raw_paths: Vec<Path> =
                if cancelled { Vec::new() } else { ranked.into_iter().map(|r| r.path).collect() };
            let mermaid = if raw_paths.is_empty() { String::new() } else { paths_to_mermaid(&snap, &raw_paths) };
            let paths: Vec<PathOut> = raw_paths
                .iter()
                .map(|p| PathOut::from_path_with_delta(&snap, Some(&delta), p, include_attrs))
                .collect();
            let payload = json!({
                "dataset": ds_name,
                "kApplied": k,
                "paths": paths,
                "mermaid": mermaid,
                "spurSearches": ystats.spur_searches,
                "budgetExhausted": ystats.budget_exhausted,
                "stats": StatsOut {
                    settled: ystats.settled,
                    relaxed: ystats.relaxed,
                    elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
                },
            });
            Ok(((payload, mermaid), cancelled))
        })
        .await?
    } else {
        enum YenPhase1 {
            Done(Value, String),
            Spilled(rgraph_core::graph::NodeId, rgraph_core::graph::NodeId),
        }
        let rem0 = remaining_budget(overall_deadline)?;
        let mut lease = acquire_sparse(state, state.config.queue_timeout.min(rem0), node_count).await?;
        let rem1 = remaining_budget(overall_deadline)?;
        let snap1 = Arc::clone(&snap);
        let delta1 = Arc::clone(&delta);
        let yens_spec1 = yens_spec.clone();
        let dataset_phase1 = ds_name.clone();
        let slot_p1 = client_slot.clone();
        let p1 = run_blocking(state, rem1, move |cancel, deadline| {
            let _ = &slot_p1;
            let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
            let src = snap1
                .resolve_ref(&src_ref)
                .ok_or_else(|| DispatchErr::Tool(format!("source node '{src_ref}' not found")))?;
            let dst = snap1
                .resolve_ref(&dst_ref)
                .ok_or_else(|| DispatchErr::Tool(format!("target node '{dst_ref}' not found")))?;
            let engine = QueryEngine::new(&snap1).with_delta(&delta1);
            let (ranked, ystats) = engine
                .yens(&mut lease, src, dst, k, &yens_spec1, token)
                .map_err(|e| DispatchErr::invalid_params(e.to_string()))?;
            let cancelled = ystats.cancelled || token.is_cancelled();
            if !cancelled && ystats.spilled_blocked {
                return Ok((YenPhase1::Spilled(src, dst), false));
            }
            let raw_paths: Vec<Path> =
                if cancelled { Vec::new() } else { ranked.into_iter().map(|r| r.path).collect() };
            let mermaid = if raw_paths.is_empty() { String::new() } else { paths_to_mermaid(&snap1, &raw_paths) };
            let paths: Vec<PathOut> = raw_paths
                .iter()
                .map(|p| PathOut::from_path_with_delta(&snap1, Some(&delta1), p, include_attrs))
                .collect();
            let payload = json!({
                "dataset": dataset_phase1,
                "kApplied": k,
                "paths": paths,
                "mermaid": mermaid,
                "spurSearches": ystats.spur_searches,
                "budgetExhausted": ystats.budget_exhausted,
                "stats": StatsOut {
                    settled: ystats.settled,
                    relaxed: ystats.relaxed,
                    elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
                },
            });
            Ok((YenPhase1::Done(payload, mermaid), cancelled))
        })
        .await?;

        match p1 {
            YenPhase1::Done(payload, mermaid) => (payload, mermaid),
            YenPhase1::Spilled(src, dst) => {
                state.metrics.record_dense_spill();
                let rem2 = remaining_budget(overall_deadline)?;
                let mut dlease = acquire_dense(state, state.config.queue_timeout.min(rem2), node_count).await?;
                let rem3 = remaining_budget(overall_deadline)?;
                let slot_p2 = client_slot.clone();
                run_blocking(state, rem3, move |cancel, deadline| {
                    let _ = &slot_p2;
                    let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
                    let engine = QueryEngine::new(&snap).with_delta(&delta);
                    let (ranked, ystats) = engine
                        .yens(&mut dlease, src, dst, k, &yens_spec, token)
                        .map_err(|e| DispatchErr::invalid_params(e.to_string()))?;
                    let cancelled = ystats.cancelled || token.is_cancelled();
                    if !cancelled && ystats.spilled_blocked {
                        return Err(DispatchErr::Tool(
                            "query exceeded dense_arena_max_mb limit; narrow max_hops/cost_cap or increase dense_arena_max_mb"
                                .to_string(),
                        ));
                    }
                    let raw_paths: Vec<Path> =
                        if cancelled { Vec::new() } else { ranked.into_iter().map(|r| r.path).collect() };
                    let mermaid =
                        if raw_paths.is_empty() { String::new() } else { paths_to_mermaid(&snap, &raw_paths) };
                    let paths: Vec<PathOut> = raw_paths
                        .iter()
                        .map(|p| PathOut::from_path_with_delta(&snap, Some(&delta), p, include_attrs))
                        .collect();
                    let payload = json!({
                        "dataset": ds_name,
                        "kApplied": k,
                        "paths": paths,
                        "mermaid": mermaid,
                        "spurSearches": ystats.spur_searches,
                        "budgetExhausted": ystats.budget_exhausted,
                        "stats": StatsOut {
                            settled: ystats.settled,
                            relaxed: ystats.relaxed,
                            elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
                        },
                    });
                    Ok(((payload, mermaid), cancelled))
                })
                .await?
            }
        }
    };

    Ok(tool_ok(&payload, (!mermaid.is_empty()).then_some(mermaid.as_str())))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CommonBridgesArgs {
    seeds: Vec<String>,
    #[serde(default)]
    min_seeds: Option<usize>,
    #[serde(default)]
    max_hops: Option<u8>,
    #[serde(default)]
    cost_cap: Option<f64>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(flatten)]
    common: CommonFilterArgs,
}

enum MeetPhase1 {
    Done(Value),
    Spilled(Vec<rgraph_core::graph::NodeId>),
}

#[allow(clippy::too_many_lines)]
async fn tool_common_bridges(state: &Arc<State>, ctx: &McpContext, args: Value) -> Result<Value, DispatchErr> {
    let req: CommonBridgesArgs = parse_args(args)?;
    let slot = resolve_slot(state, ctx, req.common.dataset.as_deref())?;
    let ds_name = slot.name.clone();
    if req.seeds.len() < 2 || req.seeds.len() > MAX_MEET_SEEDS {
        return Err(DispatchErr::invalid_params(format!(
            "seeds must contain 2..={MAX_MEET_SEEDS} entries, got {}",
            req.seeds.len()
        )));
    }
    let min_seeds = req.min_seeds.unwrap_or(2);
    if min_seeds < 2 || min_seeds > req.seeds.len() {
        return Err(DispatchErr::invalid_params(format!(
            "minSeeds must be in 2..={}, got {min_seeds}",
            req.seeds.len()
        )));
    }
    let max_nodes = ctx.limits.max_nodes.max(1);
    let requested_limit = req.limit.unwrap_or_else(|| 20.min(max_nodes));
    if requested_limit == 0 {
        return Err(DispatchErr::invalid_params("limit must be >= 1"));
    }
    let limit = requested_limit.min(max_nodes);

    let (loaded, delta) = slot.loaded_with_delta();
    let snap = Arc::clone(&loaded.snapshot);
    let profile = resolve_profile(&slot, &snap, req.common.profile.as_deref())?;
    let dir_override = parse_direction(req.common.direction.as_deref()).map_err(DispatchErr::invalid_params)?;
    let et_override =
        parse_edge_types(&snap.schema, req.common.edge_types.as_deref()).map_err(DispatchErr::invalid_params)?;
    let label_mask =
        parse_label_filter(&snap.schema, req.common.allowed_labels.as_deref(), req.common.exclude_labels.as_deref())
            .map_err(DispatchErr::invalid_params)?;
    let pred = parse_edge_predicate_with_named(
        req.common.min_ts,
        req.common.max_ts,
        req.common.min_amount,
        req.common.max_amount,
        req.common.named_predicates.as_deref(),
    )
    .map_err(DispatchErr::invalid_params)?;
    let max_hops = validate_hops(req.max_hops.unwrap_or(profile.max_hops))?;
    let cost_cap = validate_cost_cap(req.cost_cap.unwrap_or(profile.default_cost_cap))?;
    let hub_override = req.common.hub_degree;
    let include_attrs = req.common.include_attrs;
    let seed_refs = req.seeds;
    let node_count = snap.graph.node_count();
    let client_slot = acquire_client_slot(state, ctx)?;
    let t0 = Instant::now();
    let overall_deadline = t0 + state.config.request_timeout;

    let rem0 = remaining_budget(overall_deadline)?;
    let mut lease = acquire_sparse(state, state.config.queue_timeout.min(rem0), node_count).await?;
    let rem1 = remaining_budget(overall_deadline)?;
    let snap1 = Arc::clone(&snap);
    let delta1 = Arc::clone(&delta);
    let profile1 = profile.clone();
    let pred1 = pred.clone();
    let dataset_phase1 = ds_name.clone();
    let slot_p1 = client_slot.clone();
    let p1 = run_blocking(state, rem1, move |cancel, deadline| {
        let _ = &slot_p1;
        let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
        let mut seeds = Vec::with_capacity(seed_refs.len());
        for s in &seed_refs {
            let id = snap1.resolve_ref(s).ok_or_else(|| DispatchErr::Tool(format!("seed node '{s}' not found")))?;
            seeds.push(id);
        }
        let rules = snap1.profile_rules(&profile1);
        let view = build_resolved_view(
            &snap1,
            &delta1,
            &profile1,
            &rules,
            dir_override,
            hub_override,
            et_override,
            label_mask,
        );
        let out = if pred1.is_empty() {
            analytics::meet(&mut lease, view, &seeds, max_hops, cost_cap, min_seeds, limit, token)
        } else {
            let named_b = pred1.borrowed_named();
            let ep = pred1.as_edge_predicate(&named_b);
            analytics::meet(&mut lease, view.with_filter(ep), &seeds, max_hops, cost_cap, min_seeds, limit, token)
        };
        let cancelled = out.stats.cancelled || token.is_cancelled();
        if !cancelled && out.stats.spilled_blocked {
            return Ok((MeetPhase1::Spilled(seeds), false));
        }
        let bridges: Vec<MeetBridgeOut> = if cancelled {
            Vec::new()
        } else {
            out.bridges
                .iter()
                .map(|b| MeetBridgeOut {
                    node: NodeOut::from_snapshot_with_delta(&snap1, Some(&delta1), b.node, include_attrs),
                    seeds_reached: b.seeds_reached,
                    total_cost: b.total_cost,
                    max_cost: b.max_cost,
                    max_hops: b.max_hops,
                    legs: b
                        .legs
                        .iter()
                        .map(|&(seed_id, cost, hops)| MeetLegOut {
                            seed: NodeOut::from_snapshot_with_delta(&snap1, Some(&delta1), seed_id, include_attrs),
                            cost,
                            hops,
                        })
                        .collect(),
                })
                .collect()
        };
        Ok((
            MeetPhase1::Done(json!({
                "dataset": dataset_phase1,
                "limitApplied": limit,
                "bridges": bridges,
                "stats": StatsOut {
                    settled: out.stats.settled,
                    relaxed: out.stats.relaxed,
                    elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
                },
            })),
            cancelled,
        ))
    })
    .await?;

    let payload = match p1 {
        MeetPhase1::Done(v) => v,
        MeetPhase1::Spilled(seeds) => {
            state.metrics.record_dense_spill();
            let rem2 = remaining_budget(overall_deadline)?;
            let mut dlease = acquire_dense(state, state.config.queue_timeout.min(rem2), node_count).await?;
            let rem3 = remaining_budget(overall_deadline)?;
            let slot_p2 = client_slot.clone();
            run_blocking(state, rem3, move |cancel, deadline| {
                let _ = &slot_p2;
                let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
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
                    analytics::meet(&mut dlease, view, &seeds, max_hops, cost_cap, min_seeds, limit, token)
                } else {
                    let named_b = pred.borrowed_named();
                    let ep = pred.as_edge_predicate(&named_b);
                    analytics::meet(
                        &mut dlease,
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
                    return Err(DispatchErr::Tool(
                        "query exceeded dense_arena_max_mb limit; narrow max_hops/cost_cap or increase dense_arena_max_mb"
                            .to_string(),
                    ));
                }
                let bridges: Vec<MeetBridgeOut> = if cancelled {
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
                    json!({
                        "dataset": ds_name,
                        "limitApplied": limit,
                        "bridges": bridges,
                        "stats": StatsOut {
                            settled: out.stats.settled,
                            relaxed: out.stats.relaxed,
                            elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
                        },
                    }),
                    cancelled,
                ))
            })
            .await?
        }
    };

    Ok(tool_ok(&payload, None))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FindCyclesArgs {
    seed: String,
    #[serde(default)]
    min_hops: Option<u8>,
    #[serde(default)]
    max_hops: Option<u8>,
    #[serde(default)]
    cost_cap: Option<f64>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(flatten)]
    common: CommonFilterArgs,
}

async fn tool_find_cycles(state: &Arc<State>, ctx: &McpContext, args: Value) -> Result<Value, DispatchErr> {
    let req: FindCyclesArgs = parse_args(args)?;
    let slot = resolve_slot(state, ctx, req.common.dataset.as_deref())?;
    let ds_name = slot.name.clone();
    let max_paths = ctx.limits.max_paths.max(1);
    let requested_limit = req.limit.unwrap_or_else(|| 5.min(max_paths));
    if requested_limit == 0 {
        return Err(DispatchErr::invalid_params("limit must be >= 1"));
    }
    let limit = requested_limit.min(max_paths);

    let (loaded, delta) = slot.loaded_with_delta();
    let snap = Arc::clone(&loaded.snapshot);
    let profile = resolve_profile(&slot, &snap, req.common.profile.as_deref())?;
    let dir_override = parse_direction(req.common.direction.as_deref()).map_err(DispatchErr::invalid_params)?;
    let et_override =
        parse_edge_types(&snap.schema, req.common.edge_types.as_deref()).map_err(DispatchErr::invalid_params)?;
    let label_mask =
        parse_label_filter(&snap.schema, req.common.allowed_labels.as_deref(), req.common.exclude_labels.as_deref())
            .map_err(DispatchErr::invalid_params)?;
    let pred = parse_edge_predicate_with_named(
        req.common.min_ts,
        req.common.max_ts,
        req.common.min_amount,
        req.common.max_amount,
        req.common.named_predicates.as_deref(),
    )
    .map_err(DispatchErr::invalid_params)?;
    let min_hops = req.min_hops.unwrap_or(2);
    let max_hops = validate_hops(req.max_hops.unwrap_or(profile.max_hops.min(6)))?;
    if min_hops < 2 {
        return Err(DispatchErr::invalid_params("minHops for cycles must be >= 2"));
    }
    if min_hops > max_hops {
        return Err(DispatchErr::invalid_params(format!("minHops ({min_hops}) exceeds maxHops ({max_hops})")));
    }
    let cost_cap = validate_cost_cap(req.cost_cap.unwrap_or(profile.default_cost_cap))?;
    let hub_override = req.common.hub_degree;
    let include_attrs = req.common.include_attrs;
    let seed_ref = req.seed;
    let client_slot = acquire_client_slot(state, ctx)?;
    let t0 = Instant::now();

    let cycles_spec = QuerySpec {
        profile: Some(profile.name.clone()),
        direction: dir_override,
        min_hops: Some(min_hops),
        max_hops: Some(max_hops),
        cost_cap: Some(cost_cap),
        limit: Some(limit),
        budget: Some(0),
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

    let (payload, mermaid) = run_blocking(state, state.config.request_timeout, move |cancel, deadline| {
        let _ = &client_slot;
        let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
        let seed = snap
            .resolve_ref(&seed_ref)
            .ok_or_else(|| DispatchErr::Tool(format!("seed node '{seed_ref}' not found")))?;
        let engine = QueryEngine::new(&snap).with_delta(&delta);
        let out = engine.cycles(seed, &cycles_spec, token).map_err(|e| DispatchErr::invalid_params(e.to_string()))?;
        let cancelled = out.cancelled || token.is_cancelled();
        let mermaid =
            if cancelled || out.cycles.is_empty() { String::new() } else { paths_to_mermaid(&snap, &out.cycles) };
        let cycles: Vec<PathOut> = if cancelled {
            Vec::new()
        } else {
            out.cycles.iter().map(|p| PathOut::from_path_with_delta(&snap, Some(&delta), p, include_attrs)).collect()
        };
        let payload = json!({
            "dataset": ds_name,
            "limitApplied": limit,
            "cycles": cycles,
            "mermaid": mermaid,
            "truncated": out.truncated,
            "stats": StatsOut { settled: 0, relaxed: out.relaxed, elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0 },
        });
        Ok(((payload, mermaid), cancelled))
    })
    .await?;

    Ok(tool_ok(&payload, (!mermaid.is_empty()).then_some(mermaid.as_str())))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ExpandNeighbourhoodArgs {
    node: String,
    #[serde(default)]
    depth: Option<u8>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(flatten)]
    common: CommonFilterArgs,
}

async fn tool_expand_neighbourhood(state: &Arc<State>, ctx: &McpContext, args: Value) -> Result<Value, DispatchErr> {
    let req: ExpandNeighbourhoodArgs = parse_args(args)?;
    let slot = resolve_slot(state, ctx, req.common.dataset.as_deref())?;
    let ds_name = slot.name.clone();
    let depth = req.depth.unwrap_or(2);
    if depth == 0 || depth > MAX_EXPAND_DEPTH {
        return Err(DispatchErr::invalid_params(format!("depth must be in 1..={MAX_EXPAND_DEPTH}, got {depth}")));
    }
    let max_nodes = ctx.limits.max_nodes.max(1);
    let requested_limit = req.limit.unwrap_or_else(|| 25.min(max_nodes));
    if requested_limit == 0 {
        return Err(DispatchErr::invalid_params("limit must be >= 1"));
    }
    let limit = requested_limit.min(max_nodes);

    let (loaded, delta) = slot.loaded_with_delta();
    let snap = Arc::clone(&loaded.snapshot);
    let profile = resolve_profile(&slot, &snap, req.common.profile.as_deref())?;
    let dir_override = parse_direction(req.common.direction.as_deref()).map_err(DispatchErr::invalid_params)?;
    let et_override =
        parse_edge_types(&snap.schema, req.common.edge_types.as_deref()).map_err(DispatchErr::invalid_params)?;
    let label_mask =
        parse_label_filter(&snap.schema, req.common.allowed_labels.as_deref(), req.common.exclude_labels.as_deref())
            .map_err(DispatchErr::invalid_params)?;
    let pred = parse_edge_predicate_with_named(
        req.common.min_ts,
        req.common.max_ts,
        req.common.min_amount,
        req.common.max_amount,
        req.common.named_predicates.as_deref(),
    )
    .map_err(DispatchErr::invalid_params)?;
    let hub_override = req.common.hub_degree;
    let include_attrs = req.common.include_attrs;
    let node_ref = req.node;
    let client_slot = acquire_client_slot(state, ctx)?;
    let t0 = Instant::now();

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

    let (payload, mermaid) = run_blocking(state, state.config.request_timeout, move |cancel, deadline| {
        let _ = &client_slot;
        let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
        let node =
            snap.resolve_ref(&node_ref).ok_or_else(|| DispatchErr::Tool(format!("node '{node_ref}' not found")))?;
        let engine = QueryEngine::new(&snap).with_delta(&delta);
        let n =
            engine.expand(node, depth, &expand_spec, token).map_err(|e| DispatchErr::invalid_params(e.to_string()))?;
        let cancelled = n.cancelled || token.is_cancelled();
        let mermaid = if cancelled { String::new() } else { neighbourhood_to_mermaid(&snap, &n) };
        let exp = ExpandResponse::from_neighbourhood_with_delta(
            &snap,
            Some(&delta),
            &n,
            include_attrs,
            t0.elapsed().as_secs_f64() * 1000.0,
        );
        let payload = json!({
            "dataset": ds_name,
            "limitApplied": limit,
            "nodes": exp.nodes,
            "edges": exp.edges,
            "mermaid": mermaid,
            "truncated": exp.truncated,
            "hubsHeld": exp.hubs_held,
            "elapsedMs": exp.elapsed_ms,
        });
        Ok(((payload, mermaid), cancelled))
    })
    .await?;

    Ok(tool_ok(&payload, (!mermaid.is_empty()).then_some(mermaid.as_str())))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PprNeighborhoodArgs {
    seeds: Vec<String>,
    #[serde(default)]
    alpha: Option<f64>,
    #[serde(default)]
    eps: Option<f64>,
    #[serde(default)]
    max_pushes: Option<usize>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(flatten)]
    common: CommonFilterArgs,
}

#[allow(clippy::too_many_lines)]
async fn tool_ppr_neighborhood(state: &Arc<State>, ctx: &McpContext, args: Value) -> Result<Value, DispatchErr> {
    let req: PprNeighborhoodArgs = parse_args(args)?;
    let slot = resolve_slot(state, ctx, req.common.dataset.as_deref())?;
    let ds_name = slot.name.clone();
    if req.seeds.is_empty() || req.seeds.len() > MAX_MEET_SEEDS {
        return Err(DispatchErr::invalid_params(format!(
            "seeds must contain 1..={MAX_MEET_SEEDS} entries, got {}",
            req.seeds.len()
        )));
    }
    let alpha = req.alpha.unwrap_or(0.15);
    if !(alpha > 0.0 && alpha < 1.0) {
        return Err(DispatchErr::invalid_params(format!("alpha must be in (0.0, 1.0), got {alpha}")));
    }
    let eps = req.eps.unwrap_or(1e-4);
    if !eps.is_finite() || eps <= 0.0 {
        return Err(DispatchErr::invalid_params(format!("eps must be finite and > 0.0, got {eps}")));
    }
    let max_pushes = req.max_pushes.unwrap_or(200_000);
    if max_pushes == 0 || max_pushes > MAX_PPR_PUSHES {
        return Err(DispatchErr::invalid_params(format!(
            "maxPushes must be in 1..={MAX_PPR_PUSHES}, got {max_pushes}"
        )));
    }
    let max_nodes = ctx.limits.max_nodes.max(1);
    let requested_limit = req.limit.unwrap_or_else(|| 20.min(max_nodes));
    if requested_limit == 0 {
        return Err(DispatchErr::invalid_params("limit must be >= 1"));
    }
    let limit = requested_limit.min(max_nodes);

    let (loaded, delta) = slot.loaded_with_delta();
    let snap = Arc::clone(&loaded.snapshot);
    let profile = resolve_profile(&slot, &snap, req.common.profile.as_deref())?;
    let dir_override = parse_direction(req.common.direction.as_deref()).map_err(DispatchErr::invalid_params)?;
    let et_override =
        parse_edge_types(&snap.schema, req.common.edge_types.as_deref()).map_err(DispatchErr::invalid_params)?;
    let label_mask =
        parse_label_filter(&snap.schema, req.common.allowed_labels.as_deref(), req.common.exclude_labels.as_deref())
            .map_err(DispatchErr::invalid_params)?;
    let pred = parse_edge_predicate_with_named(
        req.common.min_ts,
        req.common.max_ts,
        req.common.min_amount,
        req.common.max_amount,
        req.common.named_predicates.as_deref(),
    )
    .map_err(DispatchErr::invalid_params)?;
    let hub_override = req.common.hub_degree;
    let include_attrs = req.common.include_attrs;
    let seed_refs = req.seeds;
    let client_slot = acquire_client_slot(state, ctx)?;
    let t0 = Instant::now();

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

    let payload = run_blocking(state, state.config.request_timeout, move |cancel, deadline| {
        let _ = &client_slot;
        let token = CancelToken::from_flag(&cancel).with_deadline(deadline);
        let mut seeds = Vec::with_capacity(seed_refs.len());
        for s in &seed_refs {
            let id = snap.resolve_ref(s).ok_or_else(|| DispatchErr::Tool(format!("seed node '{s}' not found")))?;
            seeds.push(id);
        }
        let engine = QueryEngine::new(&snap).with_delta(&delta);
        let out = engine.ppr(&seeds, &ppr_spec, token).map_err(|e| DispatchErr::invalid_params(e.to_string()))?;
        let cancelled = out.cancelled || token.is_cancelled();
        let scores: Vec<PprScoreOut> = if cancelled {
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
        Ok((
            json!({
                "dataset": ds_name,
                "limitApplied": limit,
                "scores": scores,
                "pushes": out.pushes,
                "residualSum": out.residual_sum,
                "elapsedMs": t0.elapsed().as_secs_f64() * 1000.0,
            }),
            cancelled,
        ))
    })
    .await?;

    Ok(tool_ok(&payload, None))
}
