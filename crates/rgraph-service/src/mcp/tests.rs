//! Unit tests for MCP JSON-RPC 2.0 protocol framing, tool schemas, and cooperative cancellation.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use rgraph_core::ingest::{SynthConfig, generate_synthetic};
use serde_json::json;

use crate::{AuditSink, Config, State};

use super::protocol::DispatchErr;
use super::tools::run_blocking;
use super::{
    MAX_JSONRPC_ID_LEN, McpContext, McpLimits, PROTOCOL_VERSION, handle_jsonrpc_bytes_with_meta, handle_jsonrpc_value,
    tool_definitions,
};

fn test_state() -> Arc<State> {
    let snap = generate_synthetic(&SynthConfig {
        node_count: 16,
        avg_degree: 2.0,
        hub_count: 0,
        seed: 11,
        include_attrs: false,
        dataset: "mcp-unit".into(),
        schema: None,
    });
    let mut cfg = Config::new("127.0.0.1:0".parse().unwrap(), PathBuf::from("mcp-unit.rgraph"), Vec::new());
    cfg.allow_anonymous = true;
    cfg.audit = AuditSink::Discard;
    State::from_snapshot(cfg, snap, None).expect("test state")
}

#[test]
fn tool_definitions_clamps_zero_limits_and_exposes_eight_tools() {
    let defs = tool_definitions(McpLimits { max_nodes: 0, max_paths: 0 });
    assert_eq!(defs.len(), 8);
    let names: Vec<&str> = defs.iter().filter_map(|v| v["name"].as_str()).collect();
    assert_eq!(
        names,
        vec![
            "graph_schema",
            "find_entities",
            "shortest_path",
            "k_shortest_paths",
            "common_bridges",
            "find_cycles",
            "expand_neighbourhood",
            "ppr_neighborhood",
        ]
    );
    assert_eq!(defs[1]["inputSchema"]["properties"]["limit"]["maximum"], 1);
    assert_eq!(defs[3]["inputSchema"]["properties"]["k"]["maximum"], 1);
}

#[tokio::test]
async fn protocol_handles_parse_errors_invalid_ids_notifications_and_initialize() {
    let state = test_state();
    let ctx = McpContext::unrestricted(McpLimits::default());

    let (parse_resp, parse_meta) = handle_jsonrpc_bytes_with_meta(&state, &ctx, b"{bad json").await;
    assert_eq!(parse_meta.rpc_error_code, Some(-32700));
    assert_eq!(parse_resp.unwrap()["error"]["code"], -32700);

    let big_id = "x".repeat(MAX_JSONRPC_ID_LEN + 1);
    let oversized = handle_jsonrpc_value(&state, &ctx, json!({"jsonrpc": "2.0", "id": big_id, "method": "ping"}))
        .await
        .expect("oversized id response");
    assert_eq!(oversized["error"]["code"], -32600);

    let notif =
        handle_jsonrpc_value(&state, &ctx, json!({"jsonrpc": "2.0", "method": "notifications/initialized"})).await;
    assert!(notif.is_none(), "notifications without id must return None");

    let init = handle_jsonrpc_value(
        &state,
        &ctx,
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05"}}),
    )
    .await
    .expect("initialize response");
    assert_eq!(init["result"]["protocolVersion"], "2024-11-05");

    let init_fallback = handle_jsonrpc_value(
        &state,
        &ctx,
        json!({"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {"protocolVersion": "1999-01-01"}}),
    )
    .await
    .expect("initialize fallback");
    assert_eq!(init_fallback["result"]["protocolVersion"], PROTOCOL_VERSION);
}

#[tokio::test]
async fn mcp_run_blocking_cancels_worker_on_future_drop() {
    let state = test_state();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (exited_tx, exited_rx) = tokio::sync::oneshot::channel();

    let mut fut = Box::pin(run_blocking(&state, Duration::from_secs(30), move |cancel, _dl| {
        let _ = started_tx.send(Arc::clone(&cancel));
        let t0 = Instant::now();
        while !cancel.load(Ordering::Relaxed) && t0.elapsed() < Duration::from_secs(10) {
            std::thread::sleep(Duration::from_millis(2));
        }
        let saw_cancel = cancel.load(Ordering::Relaxed);
        let _ = exited_tx.send(saw_cancel);
        Ok(((), saw_cancel))
    }));

    let cancel_flag = tokio::select! {
        _ = &mut fut => panic!("worker should still be waiting before drop"),
        started = started_rx => started.expect("started signal"),
    };
    assert!(!cancel_flag.load(Ordering::Relaxed));

    drop(fut);
    assert!(cancel_flag.load(Ordering::Relaxed), "CancelOnDrop must set cancel=true immediately");
    let saw_cancel = tokio::time::timeout(Duration::from_secs(2), exited_rx)
        .await
        .expect("worker must exit promptly on drop")
        .expect("exit signal");
    assert!(saw_cancel);
}

#[tokio::test]
async fn mcp_run_blocking_normal_completion_and_timeout() {
    let state = test_state();

    let ok_val = run_blocking(&state, Duration::from_secs(5), |cancel, _dl| {
        assert!(!cancel.load(Ordering::Relaxed));
        Ok((99usize, false))
    })
    .await;
    assert!(matches!(ok_val, Ok(99)));

    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let timed_out = run_blocking(&state, Duration::from_millis(40), move |cancel, _dl| {
        let t0 = Instant::now();
        while !cancel.load(Ordering::Relaxed) && t0.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(2));
        }
        let saw = cancel.load(Ordering::Relaxed);
        let _ = done_tx.send(saw);
        Ok(((), saw))
    })
    .await;
    match timed_out {
        Err(DispatchErr::Tool(msg)) => assert!(msg.contains("request_timeout"), "unexpected error: {msg}"),
        other => panic!("expected DispatchErr::Tool timeout, got {}", if other.is_ok() { "Ok" } else { "Rpc" }),
    }
    let saw_cancel =
        tokio::time::timeout(Duration::from_secs(2), done_rx).await.expect("worker exit on timeout").expect("done");
    assert!(saw_cancel);
}
