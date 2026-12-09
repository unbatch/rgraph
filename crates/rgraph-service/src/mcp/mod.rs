//! Native Model Context Protocol (MCP) JSON-RPC 2.0 server for `GraphRAG` and investigation agents.
//!
//! Shared between two transports:
//! - **Streamable HTTP**: `POST /mcp` in `rgraphd` (enforcing Bearer auth and per-client `allowed_graphs` ACLs);
//! - **stdio**: the standalone `rgraph-mcp` binary reading newline-delimited JSON-RPC from stdin.

mod protocol;
#[cfg(test)]
mod tests;
mod tools;

use std::sync::Arc;

use serde_json::Value;

use crate::State;

pub use tools::tool_definitions;

/// Default MCP protocol version advertised during `initialize`.
pub const PROTOCOL_VERSION: &str = "2025-03-26";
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
    /// Set to `true` when the transport layer (`POST /mcp`) already holds a [`crate::pool::ClientSlot`]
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
    protocol::handle_jsonrpc_bytes_with_meta(state, ctx, raw).await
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
    protocol::handle_jsonrpc_value(state, ctx, req).await
}
