//! End-to-end tests for the native MCP server over both Streamable HTTP (`POST /mcp`)
//! and the standalone stdio binary (`rgraph-mcp`).

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "integration test harness helpers panic on setup and assertion failures"
)]

use std::fmt::Write as _;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use rgraph_core::ingest::{CsvImportConfig, import_csv};
use rgraph_core::pack::write_snapshot;
use rgraph_service::{AuditSink, Client, Config, GraphConfig, State, bind, serve};

struct HttpResp {
    status: u16,
    body: String,
}

async fn post_mcp_with_origin(addr: SocketAddr, token: Option<&str>, origin: Option<&str>, body: &str) -> HttpResp {
    let stream = TcpStream::connect(addr).await.expect("connect");
    let mut req = String::from("POST /mcp HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if let Some(tok) = token {
        let _ = write!(req, "Authorization: Bearer {tok}\r\n");
    }
    if let Some(orig) = origin {
        let _ = write!(req, "Origin: {orig}\r\n");
    }
    req.push_str("Content-Type: application/json\r\n");
    let _ = write!(req, "Content-Length: {}\r\n\r\n", body.len());
    req.push_str(body);
    let (mut rd, mut wr) = stream.into_split();
    let write_fut = async {
        if let Err(err) = wr.write_all(req.as_bytes()).await {
            match err.kind() {
                std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset => {}
                _ => panic!("write: {err:?}"),
            }
        }
    };
    let mut raw = Vec::new();
    let read_fut = async {
        match rd.read_to_end(&mut raw).await {
            Ok(_) => {}
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
                ) && !raw.is_empty() => {}
            Err(err) => panic!("read: {err:?}"),
        }
    };
    tokio::join!(write_fut, read_fut);
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body_raw) = text.split_once("\r\n\r\n").expect("valid HTTP response");
    let status: u16 = head.lines().next().unwrap().split_whitespace().nth(1).unwrap().parse().unwrap();
    let body = if head.to_ascii_lowercase().contains("transfer-encoding: chunked") {
        decode_chunked(body_raw)
    } else {
        body_raw.to_string()
    };
    HttpResp { status, body }
}

async fn post_mcp(addr: SocketAddr, token: Option<&str>, body: &str) -> HttpResp {
    post_mcp_with_origin(addr, token, None, body).await
}

fn decode_chunked(mut s: &str) -> String {
    let mut out = String::new();
    while let Some((len_hex, rest)) = s.split_once("\r\n") {
        let len = usize::from_str_radix(len_hex.trim(), 16).unwrap_or(0);
        if len == 0 {
            break;
        }
        out.push_str(&rest[..len]);
        s = &rest[len + 2..];
    }
    out
}

fn build_investigation_snapshots(dir: &std::path::Path) -> (std::path::PathBuf, std::path::PathBuf) {
    // Dataset "alpha": diamond + cycle + bridge + timestamps so every tool returns rich results:
    //   a0 -> a1 (ts=100) -> a3 (ts=200)
    //   a0 -> a2 (ts=150) -> a3 (ts=250)
    //   a3 -> a0 (ts=300)  (creates directed cycle a0 -> a1 -> a3 -> a0)
    //   a4 -> a1 (ts=120)  (a0 and a4 share common bridge a1)
    let a_nodes = dir.join("alpha_nodes.csv");
    let a_edges = dir.join("alpha_edges.csv");
    fs::write(
        &a_nodes,
        "id,label,name,country\n\
         a0,Entity,Acme Holdings,US\n\
         a1,Entity,Bridge Corp,CY\n\
         a2,Entity,Shell Ventures,VG\n\
         a3,Entity,Final Trust,CH\n\
         a4,Entity,Partner LLC,UK\n",
    )
    .unwrap();
    fs::write(
        &a_edges,
        "src,dst,type,weight,timestamp,amount\n\
         a0,a1,WIRE,1.0,100,5000.0\n\
         a1,a3,WIRE,1.0,200,4500.0\n\
         a0,a2,WIRE,1.5,150,5000.0\n\
         a2,a3,WIRE,1.5,250,4000.0\n\
         a3,a0,WIRE,1.0,300,3500.0\n\
         a4,a1,WIRE,1.0,120,2000.0\n",
    )
    .unwrap();
    let cfg_a = CsvImportConfig { dataset: "alpha-inv".into(), ..CsvImportConfig::default() };
    let snap_a = import_csv(&a_nodes, &a_edges, None, &cfg_a).expect("import alpha");
    let path_a = dir.join("alpha.rgraph");
    write_snapshot(&snap_a, &path_a).expect("write alpha");

    // Dataset "beta": distinct corporate procurement graph.
    let b_nodes = dir.join("beta_nodes.csv");
    let b_edges = dir.join("beta_edges.csv");
    fs::write(&b_nodes, "id,label,name\nb0,Buyer,Ministry Alpha\nb1,Supplier,Vendor One\n").unwrap();
    fs::write(&b_edges, "src,dst,type,weight\nb0,b1,AWARDED,1.0\n").unwrap();
    let cfg_b = CsvImportConfig { dataset: "beta-proc".into(), ..CsvImportConfig::default() };
    let snap_b = import_csv(&b_nodes, &b_edges, None, &cfg_b).expect("import beta");
    let path_b = dir.join("beta.rgraph");
    write_snapshot(&snap_b, &path_b).expect("write beta");

    (path_a, path_b)
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn mcp_http_protocol_all_tools_acls_and_error_codes() {
    let dir = std::env::temp_dir().join(format!("rgraph_mcp_http_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let (path_a, path_b) = build_investigation_snapshots(&dir);

    let all_tok = "0123456789abcdef_mcp_all__";
    let alpha_tok = "0123456789abcdef_mcp_alpha";
    let beta_tok = "0123456789abcdef_mcp_beta_";
    let none_tok = "0123456789abcdef_mcp_none_";
    let tight_tok = "0123456789abcdef_mcp_tight";

    let mut cfg = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        path_a.clone(),
        vec![
            Client {
                name: "investigator".into(),
                token: all_tok.into(),
                admin: false,
                max_searches: Some(4),
                interactive: true,
                allowed_graphs: None,
            },
            Client {
                name: "alpha_only".into(),
                token: alpha_tok.into(),
                admin: false,
                max_searches: Some(4),
                interactive: true,
                allowed_graphs: Some(vec!["alpha".into()]),
            },
            Client {
                name: "beta_only".into(),
                token: beta_tok.into(),
                admin: false,
                max_searches: Some(4),
                interactive: true,
                allowed_graphs: Some(vec!["beta".into()]),
            },
            Client {
                name: "no_graphs".into(),
                token: none_tok.into(),
                admin: false,
                max_searches: Some(4),
                interactive: true,
                allowed_graphs: Some(Vec::new()),
            },
            Client {
                name: "tight_client".into(),
                token: tight_tok.into(),
                admin: false,
                max_searches: Some(1),
                interactive: true,
                allowed_graphs: None,
            },
        ],
    );
    let audit_buf = Arc::new(Mutex::new(Vec::<String>::new()));
    cfg.default_graph = "alpha".into();
    cfg.audit = AuditSink::Memory(Arc::clone(&audit_buf));
    cfg.cors_allow_origin = Some("https://trusted.example.com".to_string());
    cfg.graphs.insert("alpha".into(), GraphConfig::new("alpha", path_a));
    cfg.graphs.insert("beta".into(), GraphConfig::new("beta", path_b));

    let state = State::load(cfg).expect("load state");
    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let s2 = Arc::clone(&state);
    let server = tokio::spawn(async move {
        let _ = serve(s2, listener).await;
    });

    // 1. Missing auth -> HTTP 401.
    let unauth = post_mcp(addr, None, r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#).await;
    assert_eq!(unauth.status, 401);

    // 2. initialize + notifications/initialized + ping.
    let init = post_mcp(
        addr,
        Some(all_tok),
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test","version":"1.0"}}}"#,
    )
    .await;
    assert_eq!(init.status, 200, "{}", init.body);
    let init_j: Value = serde_json::from_str(&init.body).unwrap();
    assert_eq!(init_j["result"]["protocolVersion"], "2025-03-26");
    assert_eq!(init_j["result"]["serverInfo"]["name"], "rgraph-mcp");

    let notif = post_mcp(addr, Some(all_tok), r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#).await;
    assert_eq!(notif.status, 202);
    assert_eq!(notif.body, "");

    let ping = post_mcp(addr, Some(all_tok), r#"{"jsonrpc":"2.0","id":"p1","method":"ping"}"#).await;
    assert_eq!(ping.status, 200);
    assert_eq!(serde_json::from_str::<Value>(&ping.body).unwrap()["result"], json!({}));

    // 3. tools/list returns all 8 tools with JSON schemas.
    let list_r = post_mcp(addr, Some(all_tok), r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#).await;
    assert_eq!(list_r.status, 200);
    let list_j: Value = serde_json::from_str(&list_r.body).unwrap();
    let tools = list_j["result"]["tools"].as_array().unwrap();
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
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
    for t in tools {
        assert_eq!(t["inputSchema"]["type"], "object");
    }

    // Helper to call an MCP tool.
    let call_tool = |tok: &'static str, id: i64, name: &'static str, arguments: Value| async move {
        let body = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/call",
            "params": { "name": name, "arguments": arguments }
        })
        .to_string();
        let resp = post_mcp(addr, Some(tok), &body).await;
        assert_eq!(resp.status, 200, "tool {name}: {}", resp.body);
        serde_json::from_str::<Value>(&resp.body).unwrap()
    };

    // 4. Tool 1: graph_schema (full client sees 2 datasets, alpha_only sees 1).
    let gs_all = call_tool(all_tok, 10, "graph_schema", json!({})).await;
    assert_eq!(gs_all["result"]["isError"], false);
    assert_eq!(gs_all["result"]["structuredContent"]["datasets"].as_array().unwrap().len(), 2);
    assert_eq!(gs_all["result"]["structuredContent"]["dataset"], "alpha");

    let gs_restricted = call_tool(alpha_tok, 11, "graph_schema", json!({})).await;
    let restricted_ds = gs_restricted["result"]["structuredContent"]["datasets"].as_array().unwrap();
    assert_eq!(restricted_ds.len(), 1);
    assert_eq!(restricted_ds[0]["name"], "alpha");

    // 5. Tool 2: find_entities.
    let fe = call_tool(all_tok, 12, "find_entities", json!({ "query": "Bridge", "includeAttrs": true })).await;
    assert_eq!(fe["result"]["isError"], false);
    let fe_sc = &fe["result"]["structuredContent"];
    assert_eq!(fe_sc["count"], 1);
    assert_eq!(fe_sc["nodes"][0]["key"], "a1");
    assert_eq!(fe_sc["nodes"][0]["attrs"]["country"], "CY");

    // 6. Tool 3: shortest_path (weighted + chronological temporal + Mermaid).
    let sp = call_tool(
        all_tok,
        13,
        "shortest_path",
        json!({
            "source": "a0",
            "target": "a3",
            "direction": "outgoing",
            "temporal": { "monotonic": true, "minTs": 100, "maxTs": 250 }
        }),
    )
    .await;
    assert_eq!(sp["result"]["isError"], false);
    let sp_sc = &sp["result"]["structuredContent"];
    assert_eq!(sp_sc["found"], true);
    assert_eq!(sp_sc["path"]["hops"], 2);
    assert!(sp_sc["mermaid"].as_str().unwrap().contains("graph LR"));

    // 7. Tool 4: k_shortest_paths (Yen's k=2 + Mermaid).
    let ksp = call_tool(
        all_tok,
        14,
        "k_shortest_paths",
        json!({ "source": "a0", "target": "a3", "k": 2, "direction": "outgoing" }),
    )
    .await;
    assert_eq!(ksp["result"]["isError"], false);
    let ksp_sc = &ksp["result"]["structuredContent"];
    assert_eq!(ksp_sc["paths"].as_array().unwrap().len(), 2);
    assert!(ksp_sc["mermaid"].as_str().unwrap().contains("WIRE"));

    // 8. Tool 5: common_bridges (a0 and a4 meet at a1 with legs).
    let cb = call_tool(
        all_tok,
        15,
        "common_bridges",
        json!({ "seeds": ["a0", "a4"], "direction": "outgoing", "maxHops": 3 }),
    )
    .await;
    assert_eq!(cb["result"]["isError"], false);
    let bridges = cb["result"]["structuredContent"]["bridges"].as_array().unwrap();
    assert_ne!(bridges, &Vec::<Value>::new());
    assert_eq!(bridges[0]["node"]["key"], "a1");
    assert_eq!(bridges[0]["legs"].as_array().unwrap().len(), 2);

    // 9. Tool 6: find_cycles (a0 -> a1 -> a3 -> a0 + Mermaid).
    let fc = call_tool(
        all_tok,
        16,
        "find_cycles",
        json!({ "seed": "a0", "minHops": 2, "maxHops": 4, "direction": "outgoing" }),
    )
    .await;
    assert_eq!(fc["result"]["isError"], false);
    assert_ne!(fc["result"]["structuredContent"]["cycles"].as_array().unwrap(), &Vec::<Value>::new());
    assert!(fc["result"]["structuredContent"]["mermaid"].as_str().unwrap().contains("graph LR"));

    // 10. Tool 7: expand_neighbourhood + US spelling alias expand_neighborhood (on non-default dataset "beta" + Mermaid).
    let en = call_tool(
        all_tok,
        17,
        "expand_neighbourhood",
        json!({ "dataset": "beta", "node": "b0", "depth": 1, "direction": "outgoing" }),
    )
    .await;
    assert_eq!(en["result"]["isError"], false);
    assert_eq!(en["result"]["structuredContent"]["dataset"], "beta");
    assert_eq!(en["result"]["structuredContent"]["nodes"].as_array().unwrap().len(), 2);
    assert!(en["result"]["structuredContent"]["mermaid"].as_str().unwrap().contains("AWARDED"));

    let en_us = call_tool(
        all_tok,
        170,
        "expand_neighborhood",
        json!({ "dataset": "beta", "node": "b0", "depth": 1, "direction": "outgoing" }),
    )
    .await;
    assert_eq!(en_us["result"]["isError"], false);
    assert_eq!(en_us["result"]["structuredContent"]["nodes"].as_array().unwrap().len(), 2);

    // 11. Tool 8: ppr_neighborhood.
    let ppr = call_tool(all_tok, 18, "ppr_neighborhood", json!({ "seeds": ["a0"], "direction": "outgoing" })).await;
    assert_eq!(ppr["result"]["isError"], false);
    assert_ne!(ppr["result"]["structuredContent"]["scores"].as_array().unwrap(), &Vec::<Value>::new());

    // 12. ACL enforcement on tools/call:
    //     - alpha_only explicitly requesting "beta" -> JSON-RPC -32003.
    //     - beta_only (no access to server default "alpha") omitting `dataset` seamlessly
    //       resolves to its accessible dataset "beta" (consistent with graph_schema's defaultDataset)
    //       and never leaks the hidden dataset name "alpha", while explicit "alpha" -> -32003.
    //     - no_graphs (empty allowlist) -> -32003 without leaking any dataset name.
    let acl_denied = call_tool(alpha_tok, 19, "find_entities", json!({ "dataset": "beta" })).await;
    assert_eq!(acl_denied["error"]["code"], -32003);

    let beta_default_fe = call_tool(beta_tok, 190, "find_entities", json!({ "query": "Ministry" })).await;
    assert_eq!(beta_default_fe["result"]["isError"], false, "{beta_default_fe}");
    assert_eq!(beta_default_fe["result"]["structuredContent"]["dataset"], "beta");
    assert_eq!(beta_default_fe["result"]["structuredContent"]["count"], 1);

    let beta_explicit_alpha = call_tool(beta_tok, 191, "find_entities", json!({ "dataset": "alpha" })).await;
    assert_eq!(beta_explicit_alpha["error"]["code"], -32003);

    let empty_acl = call_tool(none_tok, 192, "find_entities", json!({})).await;
    assert_eq!(empty_acl["error"]["code"], -32003);
    assert!(
        !empty_acl["error"]["message"].as_str().unwrap().contains("alpha"),
        "empty ACL error must not leak server default dataset name: {empty_acl}"
    );

    // 12b. Per-client concurrency limit (ClientLimits) enforcement on MCP search tools -> -32029.
    let held_slot = state.client_limits.try_acquire("tight_client").expect("acquire sole slot");
    let busy_fe = call_tool(tight_tok, 193, "find_entities", json!({ "query": "Bridge" })).await;
    assert_eq!(busy_fe["error"]["code"], -32029, "expected -32029 client_limit busy: {busy_fe}");
    let busy_ppr = call_tool(tight_tok, 194, "ppr_neighborhood", json!({ "seeds": ["a0"] })).await;
    assert_eq!(busy_ppr["error"]["code"], -32029, "expected -32029 client_limit busy: {busy_ppr}");
    drop(held_slot);
    let ok_after_release = call_tool(tight_tok, 195, "find_entities", json!({ "query": "Bridge" })).await;
    assert_eq!(ok_after_release["result"]["isError"], false);

    // 13. JSON-RPC protocol error codes (-32700, -32600, -32601, -32602) and tool-level isError.
    let parse_err = post_mcp(addr, Some(all_tok), "{not valid json").await;
    assert_eq!(parse_err.status, 200);
    assert_eq!(serde_json::from_str::<Value>(&parse_err.body).unwrap()["error"]["code"], -32700);

    let inv_req = post_mcp(addr, Some(all_tok), r#"{"jsonrpc":"1.0","id":20,"method":"ping"}"#).await;
    assert_eq!(serde_json::from_str::<Value>(&inv_req.body).unwrap()["error"]["code"], -32600);

    let no_method = post_mcp(addr, Some(all_tok), r#"{"jsonrpc":"2.0","id":21,"method":"unknown/op"}"#).await;
    assert_eq!(serde_json::from_str::<Value>(&no_method.body).unwrap()["error"]["code"], -32601);

    let bad_tool = call_tool(all_tok, 22, "nonexistent_tool", json!({})).await;
    assert_eq!(bad_tool["error"]["code"], -32602);

    let unknown_arg =
        call_tool(all_tok, 220, "shortest_path", json!({ "source": "a0", "target": "a3", "bogusField": 42 })).await;
    assert_eq!(unknown_arg["error"]["code"], -32602, "unknown tool argument must fail -32602: {unknown_arg}");

    let missing_node = call_tool(all_tok, 23, "shortest_path", json!({ "source": "nope", "target": "a3" })).await;
    assert_eq!(missing_node["result"]["isError"], true);

    // 13b. MCP hardening: oversized string id (> 256 bytes) -> -32600; unauthorized Origin -> 403;
    //      oversized body (> 1 MiB) -> 413 JSON ErrorResponse; rich audit records logged!
    let huge_id = "x".repeat(300);
    let big_id_req = json!({ "jsonrpc": "2.0", "id": huge_id, "method": "ping" }).to_string();
    let big_id_resp = post_mcp(addr, Some(all_tok), &big_id_req).await;
    assert_eq!(big_id_resp.status, 200);
    assert_eq!(serde_json::from_str::<Value>(&big_id_resp.body).unwrap()["error"]["code"], -32600);

    let bad_origin = post_mcp_with_origin(
        addr,
        Some(all_tok),
        Some("https://evil.example.com"),
        r#"{"jsonrpc":"2.0","id":231,"method":"ping"}"#,
    )
    .await;
    assert_eq!(bad_origin.status, 403, "untrusted Origin must be 403: {}", bad_origin.body);

    let ok_origin = post_mcp_with_origin(
        addr,
        Some(all_tok),
        Some("https://trusted.example.com"),
        r#"{"jsonrpc":"2.0","id":232,"method":"ping"}"#,
    )
    .await;
    assert_eq!(ok_origin.status, 200, "trusted Origin must be 200: {}", ok_origin.body);

    let huge_body = format!(r#"{{"jsonrpc":"2.0","id":233,"method":"ping","pad":"{}"}}"#, "z".repeat(1_100_000));
    let mcp_413 = post_mcp(addr, Some(all_tok), &huge_body).await;
    assert_eq!(mcp_413.status, 413, "oversized /mcp body must return 413: {}", mcp_413.body);
    let mcp_413_j: Value = serde_json::from_str(&mcp_413.body).expect("413 on /mcp must be JSON ErrorResponse");
    assert_eq!(mcp_413_j["error"], "payload_too_large");

    {
        let lines = audit_buf.lock().unwrap();
        assert!(
            lines
                .iter()
                .any(|l| l.contains("\"mcpMethod\":\"tools/call\"") && l.contains("\"mcpTool\":\"shortest_path\"")),
            "expected structured MCP method/tool audit entries"
        );
        assert!(lines.iter().any(|l| l.contains("\"mcpError\":-32600")), "expected MCP error code in audit log");
    }

    // 14. Graceful shutdown rejects POST /mcp with HTTP 503 shutting_down.
    state.begin_shutdown();
    let shutting = post_mcp(addr, Some(all_tok), r#"{"jsonrpc":"2.0","id":24,"method":"ping"}"#).await;
    assert_eq!(shutting.status, 503, "expected 503 on shutdown: {}", shutting.body);

    server.abort();
    drop(state);
    let _ = fs::remove_dir_all(&dir);
}

fn send_and_read(
    stdin: &mut std::process::ChildStdin,
    reader: &mut BufReader<std::process::ChildStdout>,
    msg: &str,
) -> Value {
    writeln!(stdin, "{msg}").expect("write stdin");
    stdin.flush().expect("flush stdin");
    let mut line = String::new();
    let n = reader.read_line(&mut line).expect("read stdout");
    assert!(n > 0, "unexpected EOF from rgraph-mcp");
    serde_json::from_str(line.trim()).expect("stdout line must be valid JSON-RPC")
}

#[test]
fn mcp_stdio_binary_end_to_end_multi_graph_and_budgets() {
    let dir = std::env::temp_dir().join(format!("rgraph_mcp_stdio_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let (path_a, path_b) = build_investigation_snapshots(&dir);

    let mut child = Command::new(env!("CARGO_BIN_EXE_rgraph-mcp"))
        .arg("--snapshot")
        .arg(&path_a)
        .arg("--graph")
        .arg(format!("beta={}", path_b.display()))
        .arg("--max-nodes")
        .arg("2")
        .arg("--max-paths")
        .arg("1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn rgraph-mcp");

    let mut stdin = child.stdin.take().expect("stdin");
    let stdout = child.stdout.take().expect("stdout");
    let mut reader = BufReader::new(stdout);

    // 1. initialize
    let init = send_and_read(
        &mut stdin,
        &mut reader,
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}"#,
    );
    assert_eq!(init["id"], 1);
    assert_eq!(init["result"]["protocolVersion"], "2024-11-05");
    assert_eq!(init["result"]["serverInfo"]["name"], "rgraph-mcp");

    // 2. Notification produces NO stdout output (verify next ping gets id 2 immediately).
    writeln!(stdin, r#"{{"jsonrpc":"2.0","method":"notifications/initialized"}}"#).unwrap();
    stdin.flush().unwrap();
    let ping = send_and_read(&mut stdin, &mut reader, r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#);
    assert_eq!(ping["id"], 2);
    assert_eq!(ping["result"], json!({}));

    // 3. tools/list reflects --max-nodes 2 and --max-paths 1 in schemas.
    let tools = send_and_read(&mut stdin, &mut reader, r#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#);
    assert_eq!(tools["result"]["tools"].as_array().unwrap().len(), 8);

    // 4. Budget enforcement: find_entities requesting limit=20 is capped to 2.
    let fe = send_and_read(
        &mut stdin,
        &mut reader,
        r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"find_entities","arguments":{"limit":20}}}"#,
    );
    assert_eq!(fe["result"]["isError"], false);
    assert_eq!(fe["result"]["structuredContent"]["limitApplied"], 2);
    assert_eq!(fe["result"]["structuredContent"]["nodes"].as_array().unwrap().len(), 2);

    // 5. Budget enforcement: k_shortest_paths requesting k=5 is capped to 1.
    let ksp = send_and_read(
        &mut stdin,
        &mut reader,
        r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"k_shortest_paths","arguments":{"source":"a0","target":"a3","k":5,"direction":"outgoing"}}}"#,
    );
    assert_eq!(ksp["result"]["isError"], false);
    assert_eq!(ksp["result"]["structuredContent"]["kApplied"], 1);
    assert_eq!(ksp["result"]["structuredContent"]["paths"].as_array().unwrap().len(), 1);
    assert!(ksp["result"]["structuredContent"]["mermaid"].as_str().unwrap().contains("graph LR"));

    // 6. Multi-graph query on named dataset "beta".
    let beta = send_and_read(
        &mut stdin,
        &mut reader,
        r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"expand_neighbourhood","arguments":{"dataset":"beta","node":"b0","depth":1,"direction":"outgoing"}}}"#,
    );
    assert_eq!(beta["result"]["isError"], false);
    assert_eq!(beta["result"]["structuredContent"]["dataset"], "beta");
    assert_eq!(beta["result"]["structuredContent"]["nodes"].as_array().unwrap().len(), 2);

    // 7. Malformed JSON line yields -32700 without crashing the server.
    let bad = send_and_read(&mut stdin, &mut reader, "not-json");
    assert_eq!(bad["error"]["code"], -32700);

    // 8. Oversized stdio line (> 1 MiB) yields -32600 and drains cleanly so the next ping still works!
    let huge_line = format!(r#"{{"jsonrpc":"2.0","id":99,"method":"ping","pad":"{}"}}"#, "a".repeat(1_100_000));
    let overflow = send_and_read(&mut stdin, &mut reader, &huge_line);
    assert_eq!(overflow["error"]["code"], -32600, "oversized stdio line must return -32600: {overflow}");
    let after_overflow = send_and_read(&mut stdin, &mut reader, r#"{"jsonrpc":"2.0","id":100,"method":"ping"}"#);
    assert_eq!(after_overflow["id"], 100);
    assert_eq!(after_overflow["result"], json!({}));

    // Close stdin and ensure clean exit 0.
    drop(stdin);
    let status = child.wait().expect("wait rgraph-mcp");
    assert!(status.success(), "rgraph-mcp exited with {status}");

    let _ = fs::remove_dir_all(&dir);
}
