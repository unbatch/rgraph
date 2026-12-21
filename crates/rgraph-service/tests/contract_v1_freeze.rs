//! Contract freeze tests for the `v1.0` HTTP `/v1/` `OpenAPI` specification and MCP tools.
//!
//! Any accidental removal or rename of a frozen `/v1/` endpoint, core schema, or MCP tool name
//! will immediately fail these tests before release.

use std::collections::{BTreeMap, BTreeSet};

use rgraph_service::mcp::{McpLimits, PROTOCOL_VERSION, tool_definitions};
use rgraph_service::openapi::spec as openapi_spec;

#[test]
fn frozen_v1_http_endpoints_and_methods_remain_stable() {
    let doc = openapi_spec();
    assert_eq!(doc["openapi"].as_str(), Some("3.1.0"), "OpenAPI version must remain 3.1.0");

    let paths = doc["paths"].as_object().expect("OpenAPI paths must be an object");

    let expected_v1: BTreeMap<&str, Vec<&str>> = BTreeMap::from([
        ("/v1/graphs", vec!["get"]),
        ("/v1/graphs/{dataset}/schema", vec!["get"]),
        ("/v1/graphs/{dataset}/nodes", vec!["get"]),
        ("/v1/graphs/{dataset}/nodes/search", vec!["get"]),
        ("/v1/graphs/{dataset}/nodes/{ref}", vec!["get"]),
        ("/v1/graphs/{dataset}/components", vec!["get"]),
        ("/v1/graphs/{dataset}/paths/pair", vec!["post"]),
        ("/v1/graphs/{dataset}/paths/yens", vec!["post"]),
        ("/v1/graphs/{dataset}/paths/shortest", vec!["post"]),
        ("/v1/graphs/{dataset}/paths/pattern", vec!["post"]),
        ("/v1/graphs/{dataset}/paths/expand", vec!["post"]),
        ("/v1/graphs/{dataset}/paths/reach", vec!["post"]),
        ("/v1/graphs/{dataset}/paths/meet", vec!["post"]),
        ("/v1/graphs/{dataset}/paths/cycles", vec!["post"]),
        ("/v1/graphs/{dataset}/paths/ppr", vec!["post"]),
        ("/v1/graphs/{dataset}/jobs/cross", vec!["post"]),
        ("/v1/graphs/{dataset}/admin/reload", vec!["post"]),
        ("/v1/graphs/{dataset}/admin/delta", vec!["delete", "get", "post"]),
        ("/v1/graphs/{dataset}/admin/sync", vec!["get", "post"]),
    ]);

    let actual_v1: BTreeSet<&str> = paths.keys().map(String::as_str).filter(|p| p.starts_with("/v1/")).collect();
    let expected_keys: BTreeSet<&str> = expected_v1.keys().copied().collect();
    assert_eq!(actual_v1, expected_keys, "frozen /v1/ path set changed");

    for (path, expected_methods) in &expected_v1 {
        let item = paths[*path].as_object().expect("path item object");
        let mut actual_methods: Vec<&str> = item.keys().map(String::as_str).collect();
        actual_methods.sort_unstable();
        assert_eq!(&actual_methods, expected_methods, "HTTP methods changed for frozen path {path}");

        if path.contains("{dataset}") {
            for method in expected_methods {
                let op = item[*method].as_object().expect("operation object");
                let params = op.get("parameters").and_then(|v| v.as_array()).expect("parameters array");
                assert!(
                    params.iter().any(|p| p["name"] == "dataset" && p["in"] == "path" && p["required"] == true),
                    "{method} {path} must declare required path parameter 'dataset'"
                );
                let resps = op.get("responses").and_then(|v| v.as_object()).expect("responses object");
                for status in ["401", "403", "404"] {
                    assert!(resps.contains_key(status), "{method} {path} must document HTTP {status} response");
                }
            }
        }
    }

    // Core operational, job management, and MCP routes must also remain present.
    for core_path in ["/healthz", "/readyz", "/metrics", "/openapi.json", "/mcp", "/jobs", "/jobs/{id}"] {
        assert!(paths.contains_key(core_path), "missing core operational path {core_path}");
    }
}

#[test]
fn frozen_v1_openapi_component_schemas_remain_stable() {
    let doc = openapi_spec();
    let schemas = doc["components"]["schemas"].as_object().expect("components.schemas object");

    let required_schemas = [
        "ErrorResponse",
        "HealthResponse",
        "ReadyResponse",
        "SnapshotOut",
        "NodeOut",
        "HopOut",
        "PathOut",
        "StatsOut",
        "Direction",
        "AttrValue",
        "AttrMap",
        "ScalarAttrValue",
        "ScalarAttrMap",
        "PairRequest",
        "PairResponse",
        "YensRequest",
        "YensResponse",
        "EnumerateRequest",
        "EnumerateResponse",
        "ExpandRequest",
        "ExpandNodeOut",
        "ExpandEdgeOut",
        "ExpandResponse",
        "ReachRequest",
        "ReachEntryOut",
        "ReachResponse",
        "MeetRequest",
        "MeetLegOut",
        "MeetBridgeOut",
        "MeetResponse",
        "CyclesRequest",
        "CyclesResponse",
        "PprRequest",
        "PprScoreOut",
        "PprResponse",
        "NamedPredicateRequest",
        "TemporalRequest",
        "HopStageRequest",
        "CrossRequest",
        "CrossMatchOut",
        "JobSummaryOut",
        "JobRecord",
        "ReloadRequest",
        "DeltaEdgeIn",
        "DeltaDeleteEdgeIn",
        "DeltaNodePatchIn",
        "DeltaApplyRequest",
        "DeltaStatsOut",
        "GraphInfoOut",
        "GraphsCatalogResponse",
        "SyncRequest",
        "SyncStatus",
        "SyncResultOut",
        "LabelOut",
        "EdgeTypeOut",
        "ProfileOut",
        "SchemaResponse",
        "ComponentOut",
        "ComponentsResponse",
        "NodeSearchResponse",
        "JsonRpcError",
        "JsonRpcRequest",
        "JsonRpcResponse",
    ];

    for name in required_schemas {
        assert!(schemas.contains_key(name), "frozen OpenAPI schema '{name}' was removed or renamed");
    }

    assert_eq!(
        doc["components"]["securitySchemes"]["bearerAuth"]["scheme"].as_str(),
        Some("bearer"),
        "bearerAuth security scheme must remain stable"
    );
}

#[test]
fn frozen_v1_mcp_tool_names_and_required_inputs_remain_stable() {
    assert_eq!(PROTOCOL_VERSION, "2025-03-26", "MCP protocol version changed unexpectedly");

    let defs = tool_definitions(McpLimits::default());
    let expected_tools: [(&str, &[&str]); 8] = [
        ("graph_schema", &[]),
        ("find_entities", &[]),
        ("shortest_path", &["source", "target"]),
        ("k_shortest_paths", &["source", "target"]),
        ("common_bridges", &["seeds"]),
        ("find_cycles", &["seed"]),
        ("expand_neighbourhood", &["node"]),
        ("ppr_neighborhood", &["seeds"]),
    ];

    let actual_names: Vec<&str> = defs.iter().map(|d| d["name"].as_str().expect("tool name string")).collect();
    let expected_names: Vec<&str> = expected_tools.iter().map(|(n, _)| *n).collect();
    assert_eq!(actual_names, expected_names, "frozen v1.0 MCP tool set changed");

    for (def, (expected_name, expected_required)) in defs.iter().zip(expected_tools.iter()) {
        assert_eq!(def["name"].as_str(), Some(*expected_name));
        assert!(
            def["description"].as_str().is_some_and(|s| !s.trim().is_empty()),
            "tool '{expected_name}' must have a non-empty description"
        );
        let schema = def["inputSchema"].as_object().expect("inputSchema object");
        assert_eq!(schema.get("type").and_then(|v| v.as_str()), Some("object"));
        assert_eq!(schema.get("additionalProperties").and_then(serde_json::Value::as_bool), Some(false));

        let props = schema.get("properties").and_then(|v| v.as_object()).expect("inputSchema.properties");
        assert!(props.contains_key("dataset"), "tool '{expected_name}' must accept optional 'dataset' parameter");

        let actual_required: Vec<&str> = schema
            .get("required")
            .and_then(|v| v.as_array())
            .map_or_default(|arr| arr.iter().map(|v| v.as_str().expect("required field name")).collect());
        assert_eq!(actual_required.as_slice(), *expected_required, "tool '{expected_name}' required arguments changed");
    }
}
