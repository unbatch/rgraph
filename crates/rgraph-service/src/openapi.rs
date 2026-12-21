//! Complete built-in `OpenAPI` 3.1 JSON specification served at `GET /openapi.json`.

use serde_json::{Value, json};

/// Return the complete `OpenAPI` 3.1 specification document for `rgraphd`.
#[must_use]
pub fn spec() -> Value {
    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "rgraphd Graph Pathfinding API",
            "version": rgraph_core::VERSION,
            "description": "High-throughput memory-mapped CSR graph engine supporting multi-snapshot serving (/v1/graphs/{dataset}/...), hop-constrained weighted shortest paths, Yen's k-shortest simple paths, chronological temporal & hop-template paths, bidirectional path enumeration, induced neighbourhood expansion, reachability, common bridges, cycle detection, Personalized PageRank, weakly connected components, async cross-product jobs, live CDC DeltaOverlay mutations, R2/S3 manifest.json zero-downtime sync, native MCP JSON-RPC 2.0 (POST /mcp), and an embedded Web Graph Explorer."
        },
        "components": {
            "securitySchemes": {
                "bearerAuth": {
                    "type": "http",
                    "scheme": "bearer"
                }
            },
            "schemas": schemas()
        },
        "paths": paths()
    })
}

fn json_content(schema_ref: &str) -> Value {
    json!({
        "application/json": {
            "schema": { "$ref": schema_ref }
        }
    })
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn schemas() -> Value {
    let mut map = serde_json::Map::new();
    let entries: [(&str, Value); 21] = [
        (
            "ErrorResponse",
            json!({
                "type": "object",
                "required": ["error", "detail"],
                "properties": {
                    "error": { "type": "string" },
                    "detail": { "type": "string" }
                }
            }),
        ),
        (
            "HealthResponse",
            json!({
                "type": "object",
                "required": ["status", "version", "gitSha"],
                "properties": {
                    "status": { "type": "string" },
                    "version": { "type": "string" },
                    "gitSha": { "type": "string" }
                }
            }),
        ),
        (
            "SnapshotOut",
            json!({
                "type": "object",
                "required": [
                    "dataset",
                    "nodeCount",
                    "edgeCount",
                    "createdAt",
                    "mappedBytes",
                    "hotBytes",
                    "acceleratedProfiles",
                    "acceleratorBytes"
                ],
                "properties": {
                    "dataset": { "type": "string" },
                    "nodeCount": { "type": "integer" },
                    "edgeCount": { "type": "integer" },
                    "createdAt": { "type": "integer" },
                    "mappedBytes": { "type": "integer" },
                    "hotBytes": { "type": "integer" },
                    "acceleratedProfiles": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Pre-materialized ProfileAccelerator profile names loaded for this snapshot."
                    },
                    "acceleratorBytes": {
                        "type": "integer",
                        "description": "Total resident RAM bytes occupied by pre-materialized ProfileAccelerators for this snapshot."
                    }
                }
            }),
        ),
        (
            "ReadyResponse",
            json!({
                "type": "object",
                "required": ["ready", "version"],
                "properties": {
                    "ready": { "type": "boolean" },
                    "version": { "type": "string" },
                    "snapshot": { "$ref": "#/components/schemas/SnapshotOut", "description": "Included when authenticated or when allow_anonymous is enabled." }
                }
            }),
        ),
        (
            "NodeOut",
            json!({
                "type": "object",
                "required": ["id", "label", "key", "name", "degree"],
                "properties": {
                    "id": { "type": "integer" },
                    "label": { "type": "string" },
                    "key": { "type": "string" },
                    "name": { "type": "string" },
                    "degree": { "type": "integer" },
                    "attrs": { "$ref": "#/components/schemas/AttrMap" }
                }
            }),
        ),
        (
            "HopOut",
            json!({
                "type": "object",
                "required": ["from", "to", "type", "forward"],
                "properties": {
                    "from": { "type": "integer" },
                    "to": { "type": "integer" },
                    "type": { "type": "string" },
                    "forward": { "type": "boolean" },
                    "attrs": { "$ref": "#/components/schemas/AttrMap" }
                }
            }),
        ),
        (
            "PathOut",
            json!({
                "type": "object",
                "required": ["cost", "hops", "nodes", "edges"],
                "properties": {
                    "cost": { "type": "number" },
                    "hops": { "type": "integer" },
                    "nodes": { "type": "array", "items": { "$ref": "#/components/schemas/NodeOut" } },
                    "edges": { "type": "array", "items": { "$ref": "#/components/schemas/HopOut" } }
                }
            }),
        ),
        (
            "StatsOut",
            json!({
                "type": "object",
                "required": ["settled", "relaxed", "elapsedMs"],
                "properties": {
                    "settled": { "type": "integer" },
                    "relaxed": { "type": "integer" },
                    "elapsedMs": { "type": "number" }
                }
            }),
        ),
        (
            "Direction",
            json!({
                "type": "string",
                "enum": ["undirected", "outgoing", "incoming", "schema", "schema_reverse"]
            }),
        ),
        (
            "PairRequest",
            json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["source", "target"],
                "properties": {
                    "source": { "type": "string" },
                    "target": { "type": "string" },
                    "profile": { "type": "string" },
                    "maxHops": { "type": "integer", "minimum": 1, "maximum": 16 },
                    "costCap": { "type": "number", "exclusiveMinimum": 0 },
                    "direction": { "$ref": "#/components/schemas/Direction" },
                    "hubDegree": { "type": "integer", "minimum": 0 },
                    "hubThreshold": { "type": "integer", "minimum": 0, "description": "Alias for hubDegree" },
                    "edgeTypes": { "type": "array", "items": { "type": "string" } },
                    "allowedLabels": { "type": "array", "items": { "type": "string" } },
                    "excludeLabels": { "type": "array", "items": { "type": "string" } },
                    "minTs": { "type": "integer", "format": "int64" },
                    "maxTs": { "type": "integer", "format": "int64" },
                    "minAmount": { "type": "number" },
                    "maxAmount": { "type": "number" },
                    "namedPredicates": { "type": "array", "maxItems": 32, "items": { "$ref": "#/components/schemas/NamedPredicateRequest" } },
                    "temporal": { "$ref": "#/components/schemas/TemporalRequest" },
                    "hopTemplate": { "type": "array", "maxItems": 16, "items": { "$ref": "#/components/schemas/HopStageRequest" } },
                    "includeAttrs": { "type": "boolean" }
                }
            }),
        ),
        (
            "PairResponse",
            json!({
                "type": "object",
                "required": ["found", "path", "stats"],
                "properties": {
                    "found": { "type": "boolean" },
                    "path": { "oneOf": [{ "$ref": "#/components/schemas/PathOut" }, { "type": "null" }] },
                    "stats": { "$ref": "#/components/schemas/StatsOut" }
                }
            }),
        ),
        (
            "YensRequest",
            json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["source", "target"],
                "properties": {
                    "source": { "type": "string" },
                    "target": { "type": "string" },
                    "k": { "type": "integer", "minimum": 1, "maximum": 100 },
                    "maxCandidates": { "type": "integer", "minimum": 1, "maximum": 500 },
                    "profile": { "type": "string" },
                    "maxHops": { "type": "integer", "minimum": 1, "maximum": 16 },
                    "costCap": { "type": "number", "exclusiveMinimum": 0 },
                    "direction": { "$ref": "#/components/schemas/Direction" },
                    "hubDegree": { "type": "integer", "minimum": 0 },
                    "hubThreshold": { "type": "integer", "minimum": 0, "description": "Alias for hubDegree" },
                    "edgeTypes": { "type": "array", "items": { "type": "string" } },
                    "allowedLabels": { "type": "array", "items": { "type": "string" } },
                    "excludeLabels": { "type": "array", "items": { "type": "string" } },
                    "minTs": { "type": "integer", "format": "int64" },
                    "maxTs": { "type": "integer", "format": "int64" },
                    "minAmount": { "type": "number" },
                    "maxAmount": { "type": "number" },
                    "namedPredicates": { "type": "array", "maxItems": 32, "items": { "$ref": "#/components/schemas/NamedPredicateRequest" } },
                    "temporal": { "$ref": "#/components/schemas/TemporalRequest" },
                    "hopTemplate": { "type": "array", "maxItems": 16, "items": { "$ref": "#/components/schemas/HopStageRequest" } },
                    "includeAttrs": { "type": "boolean" }
                }
            }),
        ),
        (
            "YensResponse",
            json!({
                "type": "object",
                "required": ["paths", "spurSearches", "budgetExhausted", "stats"],
                "properties": {
                    "paths": { "type": "array", "items": { "$ref": "#/components/schemas/PathOut" } },
                    "spurSearches": { "type": "integer" },
                    "budgetExhausted": { "type": "boolean" },
                    "stats": { "$ref": "#/components/schemas/StatsOut" }
                }
            }),
        ),
        (
            "EnumerateRequest",
            json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["source", "target"],
                "properties": {
                    "source": { "type": "string" },
                    "target": { "type": "string" },
                    "minHops": { "type": "integer", "minimum": 1, "maximum": 16 },
                    "maxHops": { "type": "integer", "minimum": 1, "maximum": 16 },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 200 },
                    "budget": { "type": "integer", "minimum": 0, "maximum": 20_000_000 },
                    "profile": { "type": "string" },
                    "direction": { "$ref": "#/components/schemas/Direction" },
                    "hubDegree": { "type": "integer", "minimum": 0 },
                    "hubThreshold": { "type": "integer", "minimum": 0, "description": "Alias for hubDegree" },
                    "edgeTypes": { "type": "array", "items": { "type": "string" } },
                    "allowedLabels": { "type": "array", "items": { "type": "string" } },
                    "excludeLabels": { "type": "array", "items": { "type": "string" } },
                    "minTs": { "type": "integer", "format": "int64" },
                    "maxTs": { "type": "integer", "format": "int64" },
                    "minAmount": { "type": "number" },
                    "maxAmount": { "type": "number" },
                    "namedPredicates": { "type": "array", "maxItems": 32, "items": { "$ref": "#/components/schemas/NamedPredicateRequest" } },
                    "includeAttrs": { "type": "boolean" }
                }
            }),
        ),
        (
            "EnumerateResponse",
            json!({
                "type": "object",
                "required": ["paths", "truncated", "stats"],
                "properties": {
                    "paths": { "type": "array", "items": { "$ref": "#/components/schemas/PathOut" } },
                    "truncated": { "type": "boolean" },
                    "stats": { "$ref": "#/components/schemas/StatsOut" }
                }
            }),
        ),
        (
            "ExpandRequest",
            json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["node"],
                "properties": {
                    "node": { "type": "string" },
                    "depth": { "type": "integer", "minimum": 1, "maximum": 8 },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 20000 },
                    "profile": { "type": "string" },
                    "direction": { "$ref": "#/components/schemas/Direction" },
                    "hubDegree": { "type": "integer", "minimum": 0 },
                    "hubThreshold": { "type": "integer", "minimum": 0, "description": "Alias for hubDegree" },
                    "edgeTypes": { "type": "array", "items": { "type": "string" } },
                    "allowedLabels": { "type": "array", "items": { "type": "string" } },
                    "excludeLabels": { "type": "array", "items": { "type": "string" } },
                    "minTs": { "type": "integer", "format": "int64" },
                    "maxTs": { "type": "integer", "format": "int64" },
                    "minAmount": { "type": "number" },
                    "maxAmount": { "type": "number" },
                    "namedPredicates": { "type": "array", "maxItems": 32, "items": { "$ref": "#/components/schemas/NamedPredicateRequest" } },
                    "includeAttrs": { "type": "boolean" }
                }
            }),
        ),
        (
            "ExpandNodeOut",
            json!({
                "allOf": [
                    { "$ref": "#/components/schemas/NodeOut" },
                    {
                        "type": "object",
                        "required": ["hop"],
                        "properties": {
                            "hop": { "type": "integer", "minimum": 0 }
                        }
                    }
                ]
            }),
        ),
        (
            "ExpandResponse",
            json!({
                "type": "object",
                "required": ["nodes", "edges", "truncated", "hubsHeld", "elapsedMs"],
                "properties": {
                    "nodes": { "type": "array", "items": { "$ref": "#/components/schemas/ExpandNodeOut" } },
                    "edges": { "type": "array", "items": { "$ref": "#/components/schemas/ExpandEdgeOut" } },
                    "truncated": { "type": "boolean" },
                    "hubsHeld": { "type": "integer" },
                    "elapsedMs": { "type": "number" }
                }
            }),
        ),
        (
            "CrossRequest",
            json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["left", "right"],
                "properties": {
                    "left": { "type": "array", "items": { "type": "string" }, "minItems": 1 },
                    "right": { "type": "array", "items": { "type": "string" }, "minItems": 1 },
                    "profile": { "type": "string" },
                    "maxHops": { "type": "integer", "minimum": 1, "maximum": 16 },
                    "costCap": { "type": "number", "exclusiveMinimum": 0 },
                    "direction": { "$ref": "#/components/schemas/Direction" },
                    "hubDegree": { "type": "integer", "minimum": 0 },
                    "hubThreshold": { "type": "integer", "minimum": 0, "description": "Alias for hubDegree" },
                    "edgeTypes": { "type": "array", "items": { "type": "string" } },
                    "allowedLabels": { "type": "array", "items": { "type": "string" } },
                    "excludeLabels": { "type": "array", "items": { "type": "string" } },
                    "minTs": { "type": "integer", "format": "int64" },
                    "maxTs": { "type": "integer", "format": "int64" },
                    "minAmount": { "type": "number" },
                    "maxAmount": { "type": "number" },
                    "namedPredicates": { "type": "array", "maxItems": 32, "items": { "$ref": "#/components/schemas/NamedPredicateRequest" } },
                    "includeAttrs": { "type": "boolean" }
                }
            }),
        ),
        (
            "JobSummaryOut",
            json!({
                "type": "object",
                "required": ["id", "client", "status", "createdAt", "pairsTotal", "matchesCount", "resultBytes"],
                "properties": {
                    "id": { "type": "string" },
                    "client": { "type": "string" },
                    "dataset": { "type": "string" },
                    "status": { "type": "string", "enum": ["queued", "running", "completed", "failed", "cancelled"] },
                    "createdAt": { "type": "integer" },
                    "finishedAt": { "type": "integer" },
                    "pairsTotal": { "type": "integer" },
                    "matchesCount": { "type": "integer" },
                    "resultBytes": { "type": "integer" },
                    "error": { "type": "string" }
                }
            }),
        ),
        (
            "JobRecord",
            json!({
                "type": "object",
                "required": ["id", "client", "status", "createdAt", "pairsTotal", "settled", "relaxed", "resultBytes"],
                "properties": {
                    "id": { "type": "string" },
                    "client": { "type": "string" },
                    "dataset": { "type": "string" },
                    "status": { "type": "string", "enum": ["queued", "running", "completed", "failed", "cancelled"] },
                    "createdAt": { "type": "integer" },
                    "finishedAt": { "type": "integer" },
                    "pairsTotal": { "type": "integer" },
                    "settled": { "type": "integer" },
                    "relaxed": { "type": "integer" },
                    "resultBytes": { "type": "integer" },
                    "error": { "type": "string" },
                    "matches": { "type": "array", "items": { "$ref": "#/components/schemas/CrossMatchOut" } }
                }
            }),
        ),
    ];
    for (k, v) in entries {
        map.insert(k.to_string(), v);
    }
    map.insert(
        "AttrValue".to_string(),
        json!({
            "type": ["string", "number", "boolean", "null"],
            "description": "Hydrated node or edge attribute value (non-finite floats serialize as null)."
        }),
    );
    map.insert(
        "AttrMap".to_string(),
        json!({
            "type": "object",
            "additionalProperties": { "$ref": "#/components/schemas/AttrValue" }
        }),
    );
    map.insert(
        "ScalarAttrValue".to_string(),
        json!({
            "type": ["string", "number", "boolean"],
            "description": "Scalar node attribute value accepted in CDC delta patches."
        }),
    );
    map.insert(
        "ScalarAttrMap".to_string(),
        json!({
            "type": "object",
            "additionalProperties": { "$ref": "#/components/schemas/ScalarAttrValue" }
        }),
    );
    map.insert(
        "JsonRpcError".to_string(),
        json!({
            "type": "object",
            "required": ["code", "message"],
            "properties": {
                "code": { "type": "integer" },
                "message": { "type": "string" },
                "data": {}
            }
        }),
    );
    map.insert(
        "JsonRpcRequest".to_string(),
        json!({
            "type": "object",
            "required": ["jsonrpc", "method"],
            "properties": {
                "jsonrpc": { "type": "string", "const": "2.0" },
                "id": {
                    "type": ["string", "number", "null"],
                    "description": "Request identifier; omit for JSON-RPC notifications (string ids must be <= 256 bytes)."
                },
                "method": {
                    "type": "string",
                    "description": "JSON-RPC method name (e.g. initialize, ping, tools/list, tools/call, notifications/*)."
                },
                "params": {
                    "type": ["object", "array", "null"],
                    "description": "Optional method parameters."
                }
            }
        }),
    );
    map.insert(
        "JsonRpcResponse".to_string(),
        json!({
            "type": "object",
            "required": ["jsonrpc", "id"],
            "properties": {
                "jsonrpc": { "type": "string", "const": "2.0" },
                "id": { "type": ["string", "number", "null"] },
                "result": { "description": "Present on successful RPC execution (mutually exclusive with error)." },
                "error": {
                    "$ref": "#/components/schemas/JsonRpcError",
                    "description": "Present on RPC error (mutually exclusive with result)."
                }
            }
        }),
    );
    map.insert(
        "NodeSearchResponse".to_string(),
        json!({
            "type": "object",
            "required": ["nodes", "count", "elapsedMs"],
            "properties": {
                "nodes": { "type": "array", "items": { "$ref": "#/components/schemas/NodeOut" } },
                "count": { "type": "integer" },
                "elapsedMs": { "type": "number" }
            }
        }),
    );
    map.insert(
        "ExpandEdgeOut".to_string(),
        json!({
            "type": "object",
            "required": ["from", "to", "type"],
            "properties": {
                "from": { "type": "integer" },
                "to": { "type": "integer" },
                "type": { "type": "string" },
                "attrs": { "$ref": "#/components/schemas/AttrMap" }
            }
        }),
    );
    map.insert(
        "CrossMatchOut".to_string(),
        json!({
            "type": "object",
            "required": ["source", "target", "path"],
            "properties": {
                "source": { "type": "string" },
                "target": { "type": "string" },
                "path": { "$ref": "#/components/schemas/PathOut" }
            }
        }),
    );
    map.insert(
        "ReloadRequest".to_string(),
        json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "path": { "type": "string" },
                "verifyChecksums": { "type": "boolean", "default": true }
            }
        }),
    );
    map.insert(
        "LabelOut".to_string(),
        json!({
            "type": "object",
            "required": ["id", "name", "penalized"],
            "properties": {
                "id": { "type": "integer" },
                "name": { "type": "string" },
                "penalized": { "type": "boolean" }
            }
        }),
    );
    map.insert(
        "EdgeTypeOut".to_string(),
        json!({
            "type": "object",
            "required": ["id", "name", "baseWeight", "directed"],
            "properties": {
                "id": { "type": "integer" },
                "name": { "type": "string" },
                "baseWeight": { "type": "number" },
                "reverseWeight": { "type": "number" },
                "directed": { "type": "boolean" }
            }
        }),
    );
    map.insert(
        "ProfileOut".to_string(),
        json!({
            "type": "object",
            "required": ["name", "direction", "hubThreshold", "maxHops", "defaultCostCap", "exemptEndpoints", "allowedTypes", "massLimits"],
            "properties": {
                "name": { "type": "string" },
                "direction": { "$ref": "#/components/schemas/Direction" },
                "hubThreshold": { "type": "integer" },
                "maxHops": { "type": "integer" },
                "defaultCostCap": { "type": "number" },
                "exemptEndpoints": { "type": "boolean" },
                "allowedTypes": { "type": "array", "items": { "type": "string" } },
                "massLimits": { "type": "object", "additionalProperties": { "type": "integer" } }
            }
        }),
    );
    map.insert(
        "SchemaResponse".to_string(),
        json!({
            "type": "object",
            "required": ["degreePenaltyAlpha", "tieBreakEps", "symmetric", "labels", "edgeTypes", "profiles"],
            "properties": {
                "degreePenaltyAlpha": { "type": "number" },
                "tieBreakEps": { "type": "number" },
                "symmetric": { "type": "boolean" },
                "labels": { "type": "array", "items": { "$ref": "#/components/schemas/LabelOut" } },
                "edgeTypes": { "type": "array", "items": { "$ref": "#/components/schemas/EdgeTypeOut" } },
                "profiles": { "type": "array", "items": { "$ref": "#/components/schemas/ProfileOut" } }
            }
        }),
    );
    map.insert(
        "ComponentOut".to_string(),
        json!({
            "type": "object",
            "required": ["root", "size"],
            "properties": {
                "root": { "$ref": "#/components/schemas/NodeOut" },
                "size": { "type": "integer" }
            }
        }),
    );
    map.insert(
        "ComponentsResponse".to_string(),
        json!({
            "type": "object",
            "required": ["componentCount", "isolated", "largest", "elapsedMs"],
            "properties": {
                "componentCount": { "type": "integer" },
                "isolated": { "type": "integer" },
                "largest": { "type": "array", "items": { "$ref": "#/components/schemas/ComponentOut" } },
                "elapsedMs": { "type": "number" }
            }
        }),
    );
    map.insert(
        "ReachRequest".to_string(),
        json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["seed"],
            "properties": {
                "seed": { "type": "string" },
                "profile": { "type": "string" },
                "maxHops": { "type": "integer", "minimum": 1, "maximum": 16 },
                "costCap": { "type": "number", "exclusiveMinimum": 0 },
                "limit": { "type": "integer", "minimum": 1, "maximum": 10000 },
                "direction": { "$ref": "#/components/schemas/Direction" },
                "hubDegree": { "type": "integer", "minimum": 0 },
                "hubThreshold": { "type": "integer", "minimum": 0, "description": "Alias for hubDegree" },
                "edgeTypes": { "type": "array", "items": { "type": "string" } },
                "allowedLabels": { "type": "array", "items": { "type": "string" } },
                "excludeLabels": { "type": "array", "items": { "type": "string" } },
                "minTs": { "type": "integer", "format": "int64" },
                "maxTs": { "type": "integer", "format": "int64" },
                "minAmount": { "type": "number" },
                "maxAmount": { "type": "number" },
                "namedPredicates": { "type": "array", "maxItems": 32, "items": { "$ref": "#/components/schemas/NamedPredicateRequest" } },
                "includeAttrs": { "type": "boolean" }
            }
        }),
    );
    map.insert(
        "ReachEntryOut".to_string(),
        json!({
            "type": "object",
            "required": ["node", "cost", "hops"],
            "properties": {
                "node": { "$ref": "#/components/schemas/NodeOut" },
                "cost": { "type": "number" },
                "hops": { "type": "integer" }
            }
        }),
    );
    map.insert(
        "ReachResponse".to_string(),
        json!({
            "type": "object",
            "required": ["entries", "totalReached", "truncated", "stats"],
            "properties": {
                "entries": { "type": "array", "items": { "$ref": "#/components/schemas/ReachEntryOut" } },
                "totalReached": { "type": "integer" },
                "truncated": { "type": "boolean" },
                "stats": { "$ref": "#/components/schemas/StatsOut" }
            }
        }),
    );
    map.insert(
        "MeetRequest".to_string(),
        json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["seeds"],
            "properties": {
                "seeds": { "type": "array", "items": { "type": "string" }, "minItems": 2, "maxItems": 64 },
                "minSeeds": { "type": "integer", "minimum": 2, "maximum": 64 },
                "limit": { "type": "integer", "minimum": 1, "maximum": 10000 },
                "profile": { "type": "string" },
                "maxHops": { "type": "integer", "minimum": 1, "maximum": 16 },
                "costCap": { "type": "number", "exclusiveMinimum": 0 },
                "direction": { "$ref": "#/components/schemas/Direction" },
                "hubDegree": { "type": "integer", "minimum": 0 },
                "hubThreshold": { "type": "integer", "minimum": 0, "description": "Alias for hubDegree" },
                "edgeTypes": { "type": "array", "items": { "type": "string" } },
                "allowedLabels": { "type": "array", "items": { "type": "string" } },
                "excludeLabels": { "type": "array", "items": { "type": "string" } },
                "minTs": { "type": "integer", "format": "int64" },
                "maxTs": { "type": "integer", "format": "int64" },
                "minAmount": { "type": "number" },
                "maxAmount": { "type": "number" },
                "namedPredicates": { "type": "array", "maxItems": 32, "items": { "$ref": "#/components/schemas/NamedPredicateRequest" } },
                "includeAttrs": { "type": "boolean" }
            }
        }),
    );
    map.insert(
        "MeetLegOut".to_string(),
        json!({
            "type": "object",
            "required": ["seed", "cost", "hops"],
            "properties": {
                "seed": { "$ref": "#/components/schemas/NodeOut" },
                "cost": { "type": "number" },
                "hops": { "type": "integer" }
            }
        }),
    );
    map.insert(
        "MeetBridgeOut".to_string(),
        json!({
            "type": "object",
            "required": ["node", "seedsReached", "totalCost", "maxCost", "maxHops", "legs"],
            "properties": {
                "node": { "$ref": "#/components/schemas/NodeOut" },
                "seedsReached": { "type": "integer" },
                "totalCost": { "type": "number" },
                "maxCost": { "type": "number" },
                "maxHops": { "type": "integer" },
                "legs": { "type": "array", "items": { "$ref": "#/components/schemas/MeetLegOut" } }
            }
        }),
    );
    map.insert(
        "MeetResponse".to_string(),
        json!({
            "type": "object",
            "required": ["bridges", "stats"],
            "properties": {
                "bridges": { "type": "array", "items": { "$ref": "#/components/schemas/MeetBridgeOut" } },
                "stats": { "$ref": "#/components/schemas/StatsOut" }
            }
        }),
    );
    map.insert(
        "CyclesRequest".to_string(),
        json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["seed"],
            "properties": {
                "seed": { "type": "string" },
                "minHops": { "type": "integer", "minimum": 2, "maximum": 16 },
                "maxHops": { "type": "integer", "minimum": 2, "maximum": 16 },
                "costCap": { "type": "number", "exclusiveMinimum": 0 },
                "limit": { "type": "integer", "minimum": 1, "maximum": 200 },
                "budget": { "type": "integer", "minimum": 0, "maximum": 20_000_000 },
                "profile": { "type": "string" },
                "direction": { "$ref": "#/components/schemas/Direction" },
                "hubDegree": { "type": "integer", "minimum": 0 },
                "hubThreshold": { "type": "integer", "minimum": 0, "description": "Alias for hubDegree" },
                "edgeTypes": { "type": "array", "items": { "type": "string" } },
                "allowedLabels": { "type": "array", "items": { "type": "string" } },
                "excludeLabels": { "type": "array", "items": { "type": "string" } },
                "minTs": { "type": "integer", "format": "int64" },
                "maxTs": { "type": "integer", "format": "int64" },
                "minAmount": { "type": "number" },
                "maxAmount": { "type": "number" },
                "namedPredicates": { "type": "array", "maxItems": 32, "items": { "$ref": "#/components/schemas/NamedPredicateRequest" } },
                "temporal": { "$ref": "#/components/schemas/TemporalRequest" },
                "includeAttrs": { "type": "boolean" }
            }
        }),
    );
    map.insert(
        "CyclesResponse".to_string(),
        json!({
            "type": "object",
            "required": ["cycles", "truncated", "stats"],
            "properties": {
                "cycles": { "type": "array", "items": { "$ref": "#/components/schemas/PathOut" } },
                "truncated": { "type": "boolean" },
                "stats": { "$ref": "#/components/schemas/StatsOut" }
            }
        }),
    );
    map.insert(
        "PprRequest".to_string(),
        json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["seeds"],
            "properties": {
                "seeds": { "type": "array", "items": { "type": "string" }, "minItems": 1, "maxItems": 64 },
                "alpha": { "type": "number", "exclusiveMinimum": 0, "exclusiveMaximum": 1 },
                "eps": { "type": "number", "exclusiveMinimum": 0 },
                "maxPushes": { "type": "integer", "minimum": 1, "maximum": 2_000_000 },
                "limit": { "type": "integer", "minimum": 1, "maximum": 1000 },
                "profile": { "type": "string" },
                "direction": { "$ref": "#/components/schemas/Direction" },
                "hubDegree": { "type": "integer", "minimum": 0 },
                "hubThreshold": { "type": "integer", "minimum": 0, "description": "Alias for hubDegree" },
                "edgeTypes": { "type": "array", "items": { "type": "string" } },
                "allowedLabels": { "type": "array", "items": { "type": "string" } },
                "excludeLabels": { "type": "array", "items": { "type": "string" } },
                "minTs": { "type": "integer", "format": "int64" },
                "maxTs": { "type": "integer", "format": "int64" },
                "minAmount": { "type": "number" },
                "maxAmount": { "type": "number" },
                "namedPredicates": { "type": "array", "maxItems": 32, "items": { "$ref": "#/components/schemas/NamedPredicateRequest" } },
                "includeAttrs": { "type": "boolean" }
            }
        }),
    );
    map.insert(
        "PprScoreOut".to_string(),
        json!({
            "type": "object",
            "required": ["node", "score"],
            "properties": {
                "node": { "$ref": "#/components/schemas/NodeOut" },
                "score": { "type": "number" }
            }
        }),
    );
    map.insert(
        "PprResponse".to_string(),
        json!({
            "type": "object",
            "required": ["scores", "pushes", "residualSum", "elapsedMs"],
            "properties": {
                "scores": { "type": "array", "items": { "$ref": "#/components/schemas/PprScoreOut" } },
                "pushes": { "type": "integer" },
                "residualSum": { "type": "number" },
                "elapsedMs": { "type": "number" }
            }
        }),
    );
    map.insert(
        "NamedPredicateRequest".to_string(),
        json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["name", "scope"],
            "description": "Predicate targeting an extensible RGRAPH01 named hot column. Use min/max for range bounds, or 'in' (u32 columns only; mutually exclusive with min/max) for set membership.",
            "properties": {
                "name": { "type": "string" },
                "scope": { "type": "string", "enum": ["node", "arc", "edge"] },
                "type": { "type": "string", "enum": ["i64", "u32", "f32", "f64"] },
                "min": { "type": "number" },
                "max": { "type": "number" },
                "in": {
                    "type": "array",
                    "items": { "type": "integer", "minimum": 0 },
                    "description": "Allowed u32 values (applies only to 'u32' columns and is mutually exclusive with 'min' and 'max')."
                }
            }
        }),
    );
    map.insert(
        "TemporalRequest".to_string(),
        json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "monotonic": { "type": "boolean" },
                "minTs": { "type": "integer", "format": "int64" },
                "maxTs": { "type": "integer", "format": "int64" },
                "minGap": { "type": "integer", "format": "int64" },
                "maxGap": { "type": "integer", "format": "int64" }
            }
        }),
    );
    map.insert(
        "HopStageRequest".to_string(),
        json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "edgeTypes": { "type": "array", "items": { "type": "string" } },
                "targetLabels": { "type": "array", "items": { "type": "string" } }
            }
        }),
    );
    map.insert(
        "DeltaEdgeIn".to_string(),
        json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["from", "to", "type"],
            "properties": {
                "from": { "type": "string" },
                "to": { "type": "string" },
                "type": { "type": "string" },
                "weight": { "type": "number", "exclusiveMinimum": 0 },
                "timestamp": { "type": "integer", "format": "int64" },
                "amount": { "type": "number" }
            }
        }),
    );
    map.insert(
        "DeltaDeleteEdgeIn".to_string(),
        json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["from", "to", "type"],
            "properties": {
                "from": { "type": "string" },
                "to": { "type": "string" },
                "type": { "type": "string" }
            }
        }),
    );
    map.insert(
        "DeltaNodePatchIn".to_string(),
        json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["node", "attrs"],
            "properties": {
                "node": { "type": "string" },
                "attrs": { "$ref": "#/components/schemas/ScalarAttrMap" }
            }
        }),
    );
    map.insert(
        "DeltaApplyRequest".to_string(),
        json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "addEdges": { "type": "array", "items": { "$ref": "#/components/schemas/DeltaEdgeIn" } },
                "deleteEdges": { "type": "array", "items": { "$ref": "#/components/schemas/DeltaDeleteEdgeIn" } },
                "patchNodeAttrs": { "type": "array", "items": { "$ref": "#/components/schemas/DeltaNodePatchIn" } }
            }
        }),
    );
    map.insert(
        "DeltaStatsOut".to_string(),
        json!({
            "type": "object",
            "required": [
                "revision",
                "addedEdges",
                "deletedEdges",
                "patchedNodes",
                "maxAddedEdges",
                "maxDeletedEdges",
                "maxPatchedNodes"
            ],
            "properties": {
                "revision": { "type": "integer", "format": "int64" },
                "addedEdges": { "type": "integer" },
                "deletedEdges": { "type": "integer" },
                "patchedNodes": { "type": "integer" },
                "maxAddedEdges": { "type": "integer" },
                "maxDeletedEdges": { "type": "integer" },
                "maxPatchedNodes": { "type": "integer" }
            }
        }),
    );
    map.insert(
        "GraphInfoOut".to_string(),
        json!({
            "type": "object",
            "required": ["name", "default", "defaultProfile", "snapshot", "delta"],
            "properties": {
                "name": { "type": "string" },
                "default": { "type": "boolean" },
                "defaultProfile": { "type": "string" },
                "maxHotBytes": { "type": "integer" },
                "snapshot": { "$ref": "#/components/schemas/SnapshotOut" },
                "delta": { "$ref": "#/components/schemas/DeltaStatsOut" }
            }
        }),
    );
    map.insert(
        "GraphsCatalogResponse".to_string(),
        json!({
            "type": "object",
            "required": ["defaultGraph", "graphs"],
            "properties": {
                "defaultGraph": { "type": "string" },
                "graphs": { "type": "array", "items": { "$ref": "#/components/schemas/GraphInfoOut" } }
            }
        }),
    );
    map.insert(
        "SyncRequest".to_string(),
        json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "manifestUrl": { "type": "string", "description": "Optional override manifest.json URL (http://, https://, or file:// when allow_file_sync is enabled)" }
            }
        }),
    );
    map.insert(
        "SyncStatus".to_string(),
        json!({
            "type": "object",
            "required": ["state", "syncCount"],
            "properties": {
                "manifestUrl": { "type": "string" },
                "syncIntervalSecs": { "type": "integer" },
                "state": { "type": "string", "enum": ["idle", "up_to_date", "synced", "error"] },
                "currentSha256": { "type": "string" },
                "currentArtifactSha256": { "type": "string" },
                "lastCheckedAt": { "type": "integer" },
                "lastSyncedAt": { "type": "integer" },
                "lastError": { "type": "string" },
                "syncCount": { "type": "integer" }
            }
        }),
    );
    map.insert(
        "SyncResultOut".to_string(),
        json!({
            "type": "object",
            "required": ["dataset", "reloaded", "skipped", "snapshot", "status"],
            "properties": {
                "dataset": { "type": "string" },
                "reloaded": { "type": "boolean" },
                "skipped": { "type": "boolean" },
                "artifact": { "type": "string" },
                "sha256": { "type": "string" },
                "snapshot": { "$ref": "#/components/schemas/SnapshotOut" },
                "status": { "$ref": "#/components/schemas/SyncStatus" }
            }
        }),
    );
    Value::Object(map)
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn paths() -> Value {
    let bearer_sec = json!([{"bearerAuth": []}]);
    let err_content = json_content("#/components/schemas/ErrorResponse");
    let mut map = serde_json::Map::new();

    map.insert(
        "/".into(),
        json!({
            "get": {
                "summary": "Embedded single-file interactive Web Graph Explorer UI",
                "responses": { "200": { "description": "HTML UI", "content": { "text/html": { "schema": { "type": "string" } } } } }
            }
        }),
    );
    map.insert(
        "/healthz".into(),
        json!({
            "get": {
                "summary": "Liveness probe",
                "responses": { "200": { "description": "Alive", "content": json_content("#/components/schemas/HealthResponse") } }
            }
        }),
    );
    map.insert(
        "/readyz".into(),
        json!({
            "get": {
                "summary": "Readiness probe with loaded snapshot metadata",
                "security": [{}, { "bearerAuth": [] }],
                "responses": {
                    "200": { "description": "Ready", "content": json_content("#/components/schemas/ReadyResponse") },
                    "503": { "description": "Shutting down", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/metrics".into(),
        json!({
            "get": {
                "summary": "Prometheus exposition metrics (requires Bearer auth when allow_anonymous is false)",
                "security": bearer_sec,
                "responses": {
                    "200": { "description": "Prometheus text format", "content": { "text/plain": { "schema": { "type": "string" } } } },
                    "401": { "description": "Unauthorized", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/openapi.json".into(),
        json!({
            "get": {
                "summary": "OpenAPI 3.1 specification",
                "responses": {
                    "200": {
                        "description": "OpenAPI JSON",
                        "content": { "application/json": { "schema": { "type": "object" } } }
                    }
                }
            }
        }),
    );
    map.insert(
        "/schema".into(),
        json!({
            "get": {
                "summary": "Inspect embedded graph schema",
                "security": bearer_sec,
                "responses": {
                    "200": { "description": "Schema metadata", "content": json_content("#/components/schemas/SchemaResponse") },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden by client allowed_graphs ACL", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/nodes".into(),
        json!({
            "get": {
                "summary": "Look up a single node via query parameter 'ref' (supports keys containing '/')",
                "security": bearer_sec,
                "parameters": [
                    { "name": "ref", "in": "query", "required": true, "schema": { "type": "string" } },
                    { "name": "includeAttrs", "in": "query", "required": false, "schema": { "type": "boolean" } }
                ],
                "responses": {
                    "200": { "description": "Node details", "content": json_content("#/components/schemas/NodeOut") },
                    "400": { "description": "Missing ref parameter", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden by client allowed_graphs ACL", "content": err_content },
                    "404": { "description": "Node not found", "content": err_content },
                    "503": { "description": "Busy / concurrency limit", "content": err_content },
                    "504": { "description": "Request timeout", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/nodes/search".into(),
        json!({
            "get": {
                "summary": "Case-insensitive substring search over node keys/names or top-degree discovery",
                "security": bearer_sec,
                "parameters": [
                    { "name": "q", "in": "query", "required": false, "schema": { "type": "string" } },
                    { "name": "label", "in": "query", "required": false, "schema": { "type": "string" } },
                    { "name": "limit", "in": "query", "required": false, "schema": { "type": "integer", "minimum": 1, "maximum": 200 } },
                    { "name": "sort", "in": "query", "required": false, "schema": { "type": "string", "enum": ["relevance", "degree"] } },
                    { "name": "includeAttrs", "in": "query", "required": false, "schema": { "type": "boolean" } }
                ],
                "responses": {
                    "200": { "description": "Matching nodes", "content": json_content("#/components/schemas/NodeSearchResponse") },
                    "400": { "description": "Invalid parameters", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden by client allowed_graphs ACL", "content": err_content },
                    "503": { "description": "Busy / concurrency limit", "content": err_content },
                    "504": { "description": "Request timeout", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/nodes/{ref}".into(),
        json!({
            "get": {
                "summary": "Look up a single node by ref ('Label:key', 'key', or '#id')",
                "security": bearer_sec,
                "parameters": [
                    { "name": "ref", "in": "path", "required": true, "schema": { "type": "string" } },
                    { "name": "includeAttrs", "in": "query", "required": false, "schema": { "type": "boolean" } }
                ],
                "responses": {
                    "200": { "description": "Node details", "content": json_content("#/components/schemas/NodeOut") },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden by client allowed_graphs ACL", "content": err_content },
                    "404": { "description": "Node not found", "content": err_content },
                    "503": { "description": "Busy / concurrency limit", "content": err_content },
                    "504": { "description": "Request timeout", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/components".into(),
        json!({
            "get": {
                "summary": "Compute weakly connected components",
                "security": bearer_sec,
                "parameters": [
                    { "name": "profile", "in": "query", "required": false, "schema": { "type": "string" } },
                    { "name": "top", "in": "query", "required": false, "schema": { "type": "integer", "minimum": 1, "maximum": 100 } },
                    {
                        "name": "edgeTypes",
                        "in": "query",
                        "required": false,
                        "description": "Comma-separated edge type names restricting traversal (e.g. OWNS,TRANSFERS_TO).",
                        "schema": { "type": "string" }
                    }
                ],
                "responses": {
                    "200": { "description": "Component summary", "content": json_content("#/components/schemas/ComponentsResponse") },
                    "400": { "description": "Invalid parameters", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden by client allowed_graphs ACL", "content": err_content },
                    "503": { "description": "Busy / concurrency limit", "content": err_content },
                    "504": { "description": "Request timeout", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/paths/pair".into(),
        json!({
            "post": {
                "summary": "Cheapest hop-constrained weighted path between two nodes",
                "security": bearer_sec,
                "requestBody": { "required": true, "content": json_content("#/components/schemas/PairRequest") },
                "responses": {
                    "200": { "description": "Path search result", "content": json_content("#/components/schemas/PairResponse") },
                    "400": { "description": "Invalid parameters", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden by client allowed_graphs ACL", "content": err_content },
                    "404": { "description": "Node not found", "content": err_content },
                    "413": { "description": "Payload too large", "content": err_content },
                    "503": { "description": "Busy / concurrency limit", "content": err_content },
                    "504": { "description": "Request timeout (cooperatively cancelled)", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/paths/yens".into(),
        json!({
            "post": {
                "summary": "Yen's k-shortest hop-constrained simple paths",
                "security": bearer_sec,
                "requestBody": { "required": true, "content": json_content("#/components/schemas/YensRequest") },
                "responses": {
                    "200": { "description": "Ranked paths", "content": json_content("#/components/schemas/YensResponse") },
                    "400": { "description": "Invalid parameters", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden by client allowed_graphs ACL", "content": err_content },
                    "404": { "description": "Node not found", "content": err_content },
                    "413": { "description": "Payload too large", "content": err_content },
                    "503": { "description": "Busy / concurrency limit", "content": err_content },
                    "504": { "description": "Request timeout", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/paths/shortest".into(),
        json!({
            "post": {
                "summary": "Enumerate all minimum-hop simple paths ordered by cost",
                "security": bearer_sec,
                "requestBody": { "required": true, "content": json_content("#/components/schemas/EnumerateRequest") },
                "responses": {
                    "200": { "description": "Enumerated paths", "content": json_content("#/components/schemas/EnumerateResponse") },
                    "400": { "description": "Invalid parameters", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden by client allowed_graphs ACL", "content": err_content },
                    "404": { "description": "Node not found", "content": err_content },
                    "413": { "description": "Payload too large", "content": err_content },
                    "503": { "description": "Busy / concurrency limit", "content": err_content },
                    "504": { "description": "Request timeout", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/paths/pattern".into(),
        json!({
            "post": {
                "summary": "Enumerate simple paths within [minHops..=maxHops] ordered by cost",
                "security": bearer_sec,
                "requestBody": { "required": true, "content": json_content("#/components/schemas/EnumerateRequest") },
                "responses": {
                    "200": { "description": "Enumerated paths", "content": json_content("#/components/schemas/EnumerateResponse") },
                    "400": { "description": "Invalid parameters", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden by client allowed_graphs ACL", "content": err_content },
                    "404": { "description": "Node not found", "content": err_content },
                    "413": { "description": "Payload too large", "content": err_content },
                    "503": { "description": "Busy / concurrency limit", "content": err_content },
                    "504": { "description": "Request timeout", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/paths/expand".into(),
        json!({
            "post": {
                "summary": "Deterministic k-hop induced neighbourhood subgraph",
                "security": bearer_sec,
                "requestBody": { "required": true, "content": json_content("#/components/schemas/ExpandRequest") },
                "responses": {
                    "200": { "description": "Induced subgraph", "content": json_content("#/components/schemas/ExpandResponse") },
                    "400": { "description": "Invalid parameters", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden by client allowed_graphs ACL", "content": err_content },
                    "404": { "description": "Node not found", "content": err_content },
                    "413": { "description": "Payload too large", "content": err_content },
                    "503": { "description": "Busy / concurrency limit", "content": err_content },
                    "504": { "description": "Request timeout", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/paths/reach".into(),
        json!({
            "post": {
                "summary": "Bounded single-source shortest-path reachability tree",
                "security": bearer_sec,
                "requestBody": { "required": true, "content": json_content("#/components/schemas/ReachRequest") },
                "responses": {
                    "200": { "description": "Reachable nodes", "content": json_content("#/components/schemas/ReachResponse") },
                    "400": { "description": "Invalid parameters", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden by client allowed_graphs ACL", "content": err_content },
                    "404": { "description": "Seed not found", "content": err_content },
                    "413": { "description": "Payload too large", "content": err_content },
                    "503": { "description": "Busy / concurrency limit", "content": err_content },
                    "504": { "description": "Request timeout", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/paths/meet".into(),
        json!({
            "post": {
                "summary": "Multi-source common bridge discovery",
                "security": bearer_sec,
                "requestBody": { "required": true, "content": json_content("#/components/schemas/MeetRequest") },
                "responses": {
                    "200": { "description": "Common bridge nodes", "content": json_content("#/components/schemas/MeetResponse") },
                    "400": { "description": "Invalid parameters", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden by client allowed_graphs ACL", "content": err_content },
                    "404": { "description": "Seed not found", "content": err_content },
                    "413": { "description": "Payload too large", "content": err_content },
                    "503": { "description": "Busy / concurrency limit", "content": err_content },
                    "504": { "description": "Request timeout", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/paths/cycles".into(),
        json!({
            "post": {
                "summary": "Bounded simple cycle detection returning to a seed node",
                "security": bearer_sec,
                "requestBody": { "required": true, "content": json_content("#/components/schemas/CyclesRequest") },
                "responses": {
                    "200": { "description": "Detected cycles", "content": json_content("#/components/schemas/CyclesResponse") },
                    "400": { "description": "Invalid parameters", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden by client allowed_graphs ACL", "content": err_content },
                    "404": { "description": "Seed not found", "content": err_content },
                    "413": { "description": "Payload too large", "content": err_content },
                    "503": { "description": "Busy / concurrency limit", "content": err_content },
                    "504": { "description": "Request timeout", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/paths/ppr".into(),
        json!({
            "post": {
                "summary": "Local Push Personalized PageRank entity proximity scoring",
                "security": bearer_sec,
                "requestBody": { "required": true, "content": json_content("#/components/schemas/PprRequest") },
                "responses": {
                    "200": { "description": "Ranked proximity scores", "content": json_content("#/components/schemas/PprResponse") },
                    "400": { "description": "Invalid parameters", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden by client allowed_graphs ACL", "content": err_content },
                    "404": { "description": "Seed not found", "content": err_content },
                    "413": { "description": "Payload too large", "content": err_content },
                    "503": { "description": "Busy / concurrency limit", "content": err_content },
                    "504": { "description": "Request timeout", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/jobs/cross".into(),
        json!({
            "post": {
                "summary": "Submit an async left x right weighted path search job",
                "security": bearer_sec,
                "requestBody": { "required": true, "content": json_content("#/components/schemas/CrossRequest") },
                "responses": {
                    "202": { "description": "Job queued", "content": json_content("#/components/schemas/JobSummaryOut") },
                    "400": { "description": "Invalid parameters", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden by client allowed_graphs ACL", "content": err_content },
                    "409": { "description": "Queue full", "content": err_content },
                    "413": { "description": "Too many pairs or payload too large", "content": err_content },
                    "503": { "description": "Shutting down", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/jobs".into(),
        json!({
            "get": {
                "summary": "List async jobs",
                "security": bearer_sec,
                "responses": {
                    "200": {
                        "description": "Job summaries",
                        "content": {
                            "application/json": {
                                "schema": { "type": "array", "items": { "$ref": "#/components/schemas/JobSummaryOut" } }
                            }
                        }
                    },
                    "401": { "description": "Unauthorized", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/jobs/{id}".into(),
        json!({
            "get": {
                "summary": "Poll status and fetch results of a cross-product job",
                "security": bearer_sec,
                "parameters": [{ "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }],
                "responses": {
                    "200": { "description": "Job record", "content": json_content("#/components/schemas/JobRecord") },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden", "content": err_content },
                    "404": { "description": "Job not found", "content": err_content }
                }
            },
            "delete": {
                "summary": "Cancel a running/queued job immediately or delete a finished job",
                "security": bearer_sec,
                "parameters": [{ "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }],
                "responses": {
                    "200": { "description": "Queued job cancelled or finished job deleted", "content": json_content("#/components/schemas/JobSummaryOut") },
                    "202": { "description": "Cancellation signal sent to running job", "content": json_content("#/components/schemas/JobSummaryOut") },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Forbidden", "content": err_content },
                    "404": { "description": "Job not found", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/admin/reload".into(),
        json!({
            "post": {
                "summary": "Zero-downtime atomic snapshot hot-reload (admin token required; clears active delta overlay)",
                "security": bearer_sec,
                "requestBody": { "required": true, "content": json_content("#/components/schemas/ReloadRequest") },
                "responses": {
                    "200": { "description": "Snapshot reloaded", "content": json_content("#/components/schemas/SnapshotOut") },
                    "400": { "description": "Invalid snapshot or path", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Admin required", "content": err_content },
                    "409": { "description": "Reload already in progress", "content": err_content },
                    "413": { "description": "Payload too large", "content": err_content },
                    "507": { "description": "Insufficient memory for dual-snapshot reload", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/admin/delta".into(),
        json!({
            "get": {
                "summary": "Inspect active CDC DeltaOverlay statistics (admin token required)",
                "security": bearer_sec,
                "responses": {
                    "200": { "description": "Delta statistics", "content": json_content("#/components/schemas/DeltaStatsOut") },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Admin required", "content": err_content }
                }
            },
            "post": {
                "summary": "Apply transactional CDC edge additions, tombstones, and node attribute patches (admin token required)",
                "security": bearer_sec,
                "requestBody": { "required": true, "content": json_content("#/components/schemas/DeltaApplyRequest") },
                "responses": {
                    "200": { "description": "Delta applied", "content": json_content("#/components/schemas/DeltaStatsOut") },
                    "400": { "description": "Invalid delta payload", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Admin required", "content": err_content },
                    "404": { "description": "Node not found", "content": err_content },
                    "409": { "description": "Delta overlay capacity exceeded", "content": err_content },
                    "413": { "description": "Payload too large", "content": err_content }
                }
            },
            "delete": {
                "summary": "Clear all active CDC DeltaOverlay entries (admin token required)",
                "security": bearer_sec,
                "responses": {
                    "200": { "description": "Delta cleared", "content": json_content("#/components/schemas/DeltaStatsOut") },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Admin required", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/admin/sync".into(),
        json!({
            "get": {
                "summary": "Inspect manifest.json synchronization status (admin token required)",
                "security": bearer_sec,
                "responses": {
                    "200": { "description": "Sync status", "content": json_content("#/components/schemas/SyncStatus") },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Admin required", "content": err_content }
                }
            },
            "post": {
                "summary": "Trigger immediate manifest.json pull, SHA-256 verification, and zero-downtime hot-reload (admin token required)",
                "security": bearer_sec,
                "requestBody": { "required": false, "content": json_content("#/components/schemas/SyncRequest") },
                "responses": {
                    "200": { "description": "Sync completed or up-to-date", "content": json_content("#/components/schemas/SyncResultOut") },
                    "400": { "description": "Sync failed (missing URL, SSRF/policy rejection, SHA-256 mismatch, or invalid snapshot)", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Admin required", "content": err_content },
                    "409": { "description": "Reload or sync already in progress", "content": err_content },
                    "413": { "description": "Payload too large", "content": err_content },
                    "507": { "description": "Insufficient memory for synced snapshot", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/mcp".into(),
        json!({
            "post": {
                "summary": "Streamable HTTP Model Context Protocol (MCP) JSON-RPC 2.0 endpoint for GraphRAG agents",
                "security": bearer_sec,
                "requestBody": {
                    "required": true,
                    "content": json_content("#/components/schemas/JsonRpcRequest")
                },
                "responses": {
                    "200": {
                        "description": "JSON-RPC 2.0 response",
                        "content": json_content("#/components/schemas/JsonRpcResponse")
                    },
                    "202": { "description": "JSON-RPC 2.0 notification accepted" },
                    "400": { "description": "Malformed HTTP request body", "content": err_content },
                    "401": { "description": "Unauthorized", "content": err_content },
                    "403": { "description": "Origin forbidden", "content": err_content },
                    "413": { "description": "Payload too large (exceeds 1 MiB MCP limit)", "content": err_content },
                    "503": { "description": "Shutting down", "content": err_content }
                }
            }
        }),
    );
    map.insert(
        "/v1/graphs".into(),
        json!({
            "get": {
                "summary": "List configured graph datasets accessible to the authenticated client",
                "security": bearer_sec,
                "responses": {
                    "200": { "description": "Accessible dataset catalog", "content": json_content("#/components/schemas/GraphsCatalogResponse") },
                    "401": { "description": "Unauthorized", "content": err_content }
                }
            }
        }),
    );
    let dataset_param = json!({
        "name": "dataset",
        "in": "path",
        "required": true,
        "description": "Named graph dataset configured via [graphs.<dataset>] or --graph",
        "schema": { "type": "string" }
    });
    let graph_scoped_paths = [
        "/schema",
        "/nodes",
        "/nodes/search",
        "/nodes/{ref}",
        "/components",
        "/paths/pair",
        "/paths/yens",
        "/paths/shortest",
        "/paths/pattern",
        "/paths/expand",
        "/paths/reach",
        "/paths/meet",
        "/paths/cycles",
        "/paths/ppr",
        "/jobs/cross",
        "/admin/reload",
        "/admin/delta",
        "/admin/sync",
    ];
    for suffix in graph_scoped_paths {
        if let Some(mut item) = map.get(suffix).cloned() {
            if let Some(obj) = item.as_object_mut() {
                for op in obj.values_mut() {
                    if let Some(op_obj) = op.as_object_mut() {
                        let params = op_obj.entry("parameters").or_insert_with(|| json!([]));
                        if let Some(arr) = params.as_array_mut() {
                            arr.insert(0, dataset_param.clone());
                        }
                        if let Some(resps) = op_obj.get_mut("responses").and_then(Value::as_object_mut) {
                            resps.entry("403").or_insert_with(|| json!({ "description": "Forbidden by client allowed_graphs ACL", "content": err_content }));
                            resps.entry("404").or_insert_with(
                                || json!({ "description": "Dataset or node not found", "content": err_content }),
                            );
                        }
                    }
                }
            }
            map.insert(format!("/v1/graphs/{{dataset}}{suffix}"), item);
        }
    }
    Value::Object(map)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn collect_refs(val: &Value, out: &mut Vec<String>) {
        match val {
            Value::Object(map) => {
                if let Some(Value::String(r)) = map.get("$ref") {
                    out.push(r.clone());
                }
                for v in map.values() {
                    collect_refs(v, out);
                }
            }
            Value::Array(arr) => {
                for v in arr {
                    collect_refs(v, out);
                }
            }
            _ => {}
        }
    }

    #[test]
    fn openapi_spec_all_refs_resolve_and_typed_schemas_present() {
        let doc = spec();
        let schemas = doc["components"]["schemas"].as_object().expect("components.schemas object");

        // 1. Every $ref across the entire document must resolve to a defined component schema,
        //    and every defined component schema must be referenced (no orphaned schemas).
        let mut refs = Vec::new();
        collect_refs(&doc, &mut refs);
        assert!(!refs.is_empty(), "expected $ref entries in OpenAPI document");
        let mut referenced = std::collections::BTreeSet::new();
        for r in &refs {
            let name = r.strip_prefix("#/components/schemas/").unwrap_or_else(|| panic!("unexpected $ref '{r}'"));
            assert!(schemas.contains_key(name), "unresolved OpenAPI $ref '{r}'");
            referenced.insert(name);
        }
        for name in schemas.keys() {
            assert!(referenced.contains(name.as_str()), "unreferenced OpenAPI component schema '{name}'");
        }

        // 2. Reusable attr and JSON-RPC schemas are present and correctly referenced.
        assert_eq!(schemas["AttrValue"]["type"], json!(["string", "number", "boolean", "null"]));
        assert_eq!(schemas["AttrMap"]["additionalProperties"]["$ref"], "#/components/schemas/AttrValue");
        assert_eq!(schemas["ScalarAttrValue"]["type"], json!(["string", "number", "boolean"]));
        assert_eq!(schemas["ScalarAttrMap"]["additionalProperties"]["$ref"], "#/components/schemas/ScalarAttrValue");
        assert_eq!(schemas["NodeOut"]["properties"]["attrs"]["$ref"], "#/components/schemas/AttrMap");
        assert_eq!(schemas["HopOut"]["properties"]["attrs"]["$ref"], "#/components/schemas/AttrMap");
        assert_eq!(schemas["ExpandEdgeOut"]["properties"]["attrs"]["$ref"], "#/components/schemas/AttrMap");
        assert_eq!(schemas["DeltaNodePatchIn"]["properties"]["attrs"]["$ref"], "#/components/schemas/ScalarAttrMap");

        assert_eq!(
            doc["paths"]["/mcp"]["post"]["requestBody"]["content"]["application/json"]["schema"]["$ref"],
            "#/components/schemas/JsonRpcRequest"
        );
        assert_eq!(
            doc["paths"]["/mcp"]["post"]["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
            "#/components/schemas/JsonRpcResponse"
        );
        assert_eq!(
            doc["paths"]["/openapi.json"]["get"]["responses"]["200"]["content"]["application/json"]["schema"]["type"],
            "object"
        );

        // 3. Clarifying descriptions on GET /components (and graph-scoped mirror) edgeTypes and NamedPredicateRequest.in.
        for path in ["/components", "/v1/graphs/{dataset}/components"] {
            let comp_params = doc["paths"][path]["get"]["parameters"].as_array().expect("components parameters");
            let edge_types_param =
                comp_params.iter().find(|p| p["name"] == "edgeTypes").expect("edgeTypes query parameter");
            assert!(
                edge_types_param["description"]
                    .as_str()
                    .is_some_and(|d| d.to_ascii_lowercase().contains("comma-separated")),
                "{path} edgeTypes missing comma-separated description: {edge_types_param}"
            );
        }
        let in_desc = schemas["NamedPredicateRequest"]["properties"]["in"]["description"]
            .as_str()
            .expect("NamedPredicateRequest.in description");
        assert!(in_desc.contains("u32") && in_desc.contains("mutually exclusive"), "{in_desc}");
    }
}
