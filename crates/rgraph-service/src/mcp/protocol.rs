//! JSON-RPC 2.0 framing, error codes, `initialize`, `ping`, `tools/list`, and `tools/call` dispatch.

use std::sync::Arc;

use serde_json::{Value, json};

use crate::State;

use super::tools::{dispatch_tool, tool_definitions};
use super::{MAX_JSONRPC_ID_LEN, McpAuditMeta, McpContext, PROTOCOL_VERSION};

const SUPPORTED_PROTOCOL_VERSIONS: [&str; 2] = ["2025-03-26", "2024-11-05"];

pub(super) const ERR_PARSE: i64 = -32700;
pub(super) const ERR_INVALID_REQUEST: i64 = -32600;
pub(super) const ERR_METHOD_NOT_FOUND: i64 = -32601;
pub(super) const ERR_INVALID_PARAMS: i64 = -32602;
pub(super) const ERR_INTERNAL: i64 = -32603;
pub(super) const ERR_FORBIDDEN: i64 = -32003;
pub(super) const ERR_NOT_FOUND: i64 = -32004;
pub(super) const ERR_BUSY: i64 = -32029;

pub(super) fn rpc_ok(id: &Value, result: &Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    })
}

pub(super) fn rpc_err(id: &Value, code: i64, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message.into(),
        },
    })
}

pub(super) fn tool_ok(payload: &Value, mermaid: Option<&str>) -> Value {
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

pub(super) fn tool_err(message: impl Into<String>) -> Value {
    let msg = message.into();
    json!({
        "content": [{ "type": "text", "text": msg }],
        "isError": true,
    })
}

pub(super) enum DispatchErr {
    Rpc(i64, String),
    Tool(String),
}

impl DispatchErr {
    pub(super) fn invalid_params(msg: impl Into<String>) -> Self {
        Self::Rpc(ERR_INVALID_PARAMS, msg.into())
    }

    pub(super) fn internal(msg: impl Into<String>) -> Self {
        Self::Rpc(ERR_INTERNAL, msg.into())
    }
}

pub(super) async fn handle_jsonrpc_bytes_with_meta(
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

pub(super) async fn handle_jsonrpc_value(state: &Arc<State>, ctx: &McpContext, req: Value) -> Option<Value> {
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

    match dispatch_tool(state, ctx, name, args).await {
        Ok(val) => Ok(val),
        Err(DispatchErr::Rpc(code, msg)) => Err((code, msg)),
        Err(DispatchErr::Tool(msg)) => Ok(tool_err(msg)),
    }
}
