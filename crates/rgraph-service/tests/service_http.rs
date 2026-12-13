//! End-to-end HTTP contract tests for `rgraphd`.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "integration test harness helpers panic on setup and assertion failures"
)]

use std::fmt::Write as _;
use std::fs;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use rgraph_core::ingest::{SynthConfig, generate_synthetic};
use rgraph_core::pack::write_snapshot;
use rgraph_service::{AuditSink, Client, Config, GraphConfig, State, bind, serve};

struct HttpResp {
    status: u16,
    headers: String,
    body: String,
}

async fn send_http_raw_auth(
    addr: SocketAddr,
    method: &str,
    path: &str,
    auth_header: Option<&str>,
    body: Option<&str>,
) -> HttpResp {
    let stream = TcpStream::connect(addr).await.expect("connect");
    let payload = body.unwrap_or("");
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if let Some(auth) = auth_header {
        let _ = write!(req, "Authorization: {auth}\r\n");
    }
    if body.is_some() {
        req.push_str("Content-Type: application/json\r\n");
        let _ = write!(req, "Content-Length: {}\r\n", payload.len());
    }
    req.push_str("\r\n");
    req.push_str(payload);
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
    HttpResp { status, headers: head.to_string(), body }
}

async fn send_http(addr: SocketAddr, method: &str, path: &str, token: Option<&str>, body: Option<&str>) -> HttpResp {
    let auth = token.map(|t| format!("Bearer {t}"));
    send_http_raw_auth(addr, method, path, auth.as_deref(), body).await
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

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn full_http_contract_jobs_persistence_and_hot_reload() {
    let dir = std::env::temp_dir().join(format!("rgraph_http_test_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let jobs_dir = dir.join("jobs");

    let snap1 = generate_synthetic(&SynthConfig {
        node_count: 120,
        avg_degree: 6.0,
        hub_count: 2,
        seed: 101,
        include_attrs: true,
        dataset: "snap-v1".into(),
        schema: None,
    });
    let snap1_path = dir.join("v1.rgraph");
    write_snapshot(&snap1, &snap1_path).expect("write v1");

    let snap2 = generate_synthetic(&SynthConfig {
        node_count: 180,
        avg_degree: 6.0,
        hub_count: 2,
        seed: 202,
        include_attrs: true,
        dataset: "snap-v2".into(),
        schema: None,
    });
    let snap2_path = dir.join("v2.rgraph");
    write_snapshot(&snap2, &snap2_path).expect("write v2");

    let app_tok = "0123456789abcdef_app_token";
    let admin_tok = "0123456789abcdef_admin_tok";
    let audit_buf = Arc::new(Mutex::new(Vec::<String>::new()));

    let mut cfg = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        snap1_path.clone(),
        vec![
            Client {
                name: "app".into(),
                token: app_tok.into(),
                admin: false,
                max_searches: Some(2),
                interactive: true,
                allowed_graphs: None,
            },
            Client {
                name: "ops".into(),
                token: admin_tok.into(),
                admin: true,
                max_searches: Some(2),
                interactive: false,
                allowed_graphs: None,
            },
        ],
    );
    cfg.permits = 2;
    cfg.jobs_dir = Some(jobs_dir.clone());
    cfg.max_cross_pairs = 50;
    cfg.snapshot_dir = dir.clone();
    cfg.audit = AuditSink::Memory(Arc::clone(&audit_buf));

    let state = State::load(cfg.clone()).expect("load state");
    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let server_state = Arc::clone(&state);
    let server = tokio::spawn(async move {
        let _ = serve(server_state, listener).await;
    });

    // 1. Open probes & OpenAPI 3.1 spec.
    let hz = send_http(addr, "GET", "/healthz", None, None).await;
    assert_eq!(hz.status, 200);
    // Unauthenticated /readyz when allow_anonymous = false returns minimal readiness without snapshot metadata.
    let rz_unauth = send_http(addr, "GET", "/readyz", None, None).await;
    assert_eq!(rz_unauth.status, 200);
    let rz_unauth_json: Value = serde_json::from_str(&rz_unauth.body).unwrap();
    assert_eq!(rz_unauth_json["ready"], true);
    assert!(
        rz_unauth_json.get("snapshot").is_none(),
        "unauth /readyz must not expose snapshot metadata: {rz_unauth_json}"
    );

    // Authenticated /readyz includes full snapshot metadata.
    let rz = send_http(addr, "GET", "/readyz", Some(app_tok), None).await;
    assert_eq!(rz.status, 200);
    let rz_json: Value = serde_json::from_str(&rz.body).unwrap();
    assert_eq!(rz_json["snapshot"]["dataset"], "snap-v1");
    assert_eq!(rz_json["snapshot"]["nodeCount"], 120);

    let oa = send_http(addr, "GET", "/openapi.json", None, None).await;
    assert_eq!(oa.status, 200);
    let oa_json: Value = serde_json::from_str(&oa.body).unwrap();
    assert_eq!(oa_json["openapi"], "3.1.0");
    assert!(oa_json["paths"]["/paths/yens"].is_object());

    // 2. Auth checks.
    let unauth = send_http(addr, "GET", "/schema", None, None).await;
    assert_eq!(unauth.status, 401);
    let bad_tok = send_http(addr, "GET", "/schema", Some("wrong_token_00000000"), None).await;
    assert_eq!(bad_tok.status, 401);
    let sc_resp = send_http(addr, "GET", "/schema", Some(app_tok), None).await;
    assert_eq!(sc_resp.status, 200);
    let sc_json: Value = serde_json::from_str(&sc_resp.body).unwrap();
    assert_ne!(sc_json["edgeTypes"].as_array().unwrap(), &Vec::<Value>::new());

    // 3. Pair, Yen, Shortest, Pattern, Expand with inline attrs.
    let src_key = snap1.key_of(5).to_string();
    let dst_key = snap1.key_of(25).to_string();

    let pair_body = json!({
        "source": src_key,
        "target": dst_key,
        "includeAttrs": true,
        "costCap": 25.0,
        "maxHops": 7
    })
    .to_string();
    let pair = send_http(addr, "POST", "/paths/pair", Some(app_tok), Some(&pair_body)).await;
    assert_eq!(pair.status, 200, "body: {}", pair.body);
    let pair_json: Value = serde_json::from_str(&pair.body).unwrap();
    assert_eq!(pair_json["found"], true);
    assert!(pair_json["path"]["nodes"][0]["attrs"]["region"].is_string());

    let yens_body = json!({
        "source": "#5",
        "target": "#25",
        "k": 3,
        "costCap": 25.0,
        "maxHops": 7
    })
    .to_string();
    let yens = send_http(addr, "POST", "/paths/yens", Some(app_tok), Some(&yens_body)).await;
    assert_eq!(yens.status, 200, "body: {}", yens.body);
    let yens_json: Value = serde_json::from_str(&yens.body).unwrap();
    assert_ne!(yens_json["paths"].as_array().unwrap(), &Vec::<Value>::new());

    let sh_body = json!({ "source": "#5", "target": "#25", "maxHops": 6, "limit": 5 }).to_string();
    let sh = send_http(addr, "POST", "/paths/shortest", Some(app_tok), Some(&sh_body)).await;
    assert_eq!(sh.status, 200);

    let pat_body = json!({ "source": "#5", "target": "#25", "minHops": 1, "maxHops": 4, "limit": 5 }).to_string();
    let pat = send_http(addr, "POST", "/paths/pattern", Some(app_tok), Some(&pat_body)).await;
    assert_eq!(pat.status, 200);

    let exp_body = json!({ "node": "#5", "depth": 2, "limit": 30, "includeAttrs": true }).to_string();
    let exp = send_http(addr, "POST", "/paths/expand", Some(app_tok), Some(&exp_body)).await;
    assert_eq!(exp.status, 200);
    let exp_json: Value = serde_json::from_str(&exp.body).unwrap();
    assert_ne!(exp_json["nodes"].as_array().unwrap(), &Vec::<Value>::new());

    // 404 on unknown node.
    let nf =
        send_http(addr, "POST", "/paths/pair", Some(app_tok), Some(r##"{"source":"does-not-exist","target":"#5"}"##))
            .await;
    assert_eq!(nf.status, 404);

    // 4. Async cross job: 413 on too many pairs, then valid job + poll + persistence check!
    let huge_left: Vec<String> = (0..10).map(|i| format!("#{i}")).collect();
    let huge_right: Vec<String> = (10..20).map(|i| format!("#{i}")).collect();
    let too_big = json!({ "left": huge_left, "right": huge_right }).to_string();
    let big_resp = send_http(addr, "POST", "/jobs/cross", Some(app_tok), Some(&too_big)).await;
    assert_eq!(big_resp.status, 413);

    let cross_body = json!({
        "left": ["#5", "#6"],
        "right": ["#25", "#26"],
        "costCap": 25.0,
        "maxHops": 7
    })
    .to_string();
    let sub = send_http(addr, "POST", "/jobs/cross", Some(app_tok), Some(&cross_body)).await;
    assert_eq!(sub.status, 202, "body: {}", sub.body);
    let sub_json: Value = serde_json::from_str(&sub.body).unwrap();
    let job_id = sub_json["id"].as_str().unwrap().to_string();

    // Poll until completed.
    let mut final_status = String::new();
    for _ in 0..50 {
        let poll = send_http(addr, "GET", &format!("/jobs/{job_id}"), Some(app_tok), None).await;
        assert_eq!(poll.status, 200);
        let pj: Value = serde_json::from_str(&poll.body).unwrap();
        final_status = pj["status"].as_str().unwrap().to_string();
        if final_status == "completed" {
            assert_ne!(pj["matches"].as_array().unwrap(), &Vec::<Value>::new());
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(final_status, "completed");

    // Verify job persisted to disk and survives a fresh `State::load` restart!
    let restarted = State::load(cfg.clone()).expect("reload state");
    let (_, _, stored_count, _) = restarted.jobs.counts();
    assert_eq!(stored_count, 1, "completed job must survive restart via jobs_dir");

    // Delete job via HTTP and confirm removal.
    let del = send_http(addr, "DELETE", &format!("/jobs/{job_id}"), Some(app_tok), None).await;
    assert_eq!(del.status, 200);
    let gone = send_http(addr, "GET", &format!("/jobs/{job_id}"), Some(app_tok), None).await;
    assert_eq!(gone.status, 404);

    // 5. Admin reload: non-admin rejected (403), directory escape rejected (400), valid swap succeeds (200).
    let no_admin = send_http(addr, "POST", "/admin/reload", Some(app_tok), Some("{}")).await;
    assert_eq!(no_admin.status, 403);

    let escape =
        send_http(addr, "POST", "/admin/reload", Some(admin_tok), Some(r#"{"path":"../outside.rgraph"}"#)).await;
    assert_eq!(escape.status, 400);

    let reload_body = json!({ "path": "v2.rgraph", "verifyChecksums": true }).to_string();
    let rel = send_http(addr, "POST", "/admin/reload", Some(admin_tok), Some(&reload_body)).await;
    assert_eq!(rel.status, 200, "body: {}", rel.body);
    let after_reload = send_http(addr, "GET", "/readyz", Some(app_tok), None).await;
    let after_json: Value = serde_json::from_str(&after_reload.body).unwrap();
    assert_eq!(after_json["snapshot"]["dataset"], "snap-v2");
    assert_eq!(after_json["snapshot"]["nodeCount"], 180);

    // 6. Prometheus metrics check (gated behind auth when allow_anonymous = false).
    let met_unauth = send_http(addr, "GET", "/metrics", None, None).await;
    assert_eq!(met_unauth.status, 401, "unauthenticated /metrics must return 401: {}", met_unauth.body);
    let met = send_http(addr, "GET", "/metrics", Some(app_tok), None).await;
    assert_eq!(met.status, 200);
    assert!(met.body.contains("rgraph_snapshot_nodes 180"));
    assert!(met.body.contains("rgraph_reloads_total 1"));

    // Audit sink recorded requests.
    assert!(!audit_buf.lock().unwrap().is_empty());

    server.abort();
    drop(restarted);
    drop(state);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn anonymous_mode_works_for_local_quickstart() {
    let snap = generate_synthetic(&SynthConfig {
        node_count: 50,
        avg_degree: 4.0,
        hub_count: 1,
        seed: 5,
        include_attrs: false,
        dataset: "anon".into(),
        schema: None,
    });
    let mut cfg = Config::new("127.0.0.1:0".parse().unwrap(), "anon.rgraph".into(), Vec::new());
    cfg.allow_anonymous = true;
    cfg.permits = 1;
    let state = State::from_snapshot(cfg, snap, None).expect("state");
    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let s2 = Arc::clone(&state);
    let server = tokio::spawn(async move {
        let _ = serve(s2, listener).await;
    });

    let sc = send_http(addr, "GET", "/schema", None, None).await;
    assert_eq!(sc.status, 200);
    // Anonymous is still NOT admin!
    let rel = send_http(addr, "POST", "/admin/reload", None, Some("{}")).await;
    assert_eq!(rel.status, 403);

    server.abort();
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn http_validation_timeout_cancellation_client_limits_and_running_job_cancel() {
    // Build a dense enough synthetic graph (4,000 nodes, avg_degree 14) so a 1ms request_timeout
    // reliably triggers cooperative cancellation on a deep Yen / pair query, and a multi-pair cross job
    // stays running long enough to test mid-flight DELETE /jobs/{id} cancellation.
    let snap = generate_synthetic(&SynthConfig {
        node_count: 4_000,
        avg_degree: 14.0,
        hub_count: 4,
        seed: 777,
        include_attrs: false,
        dataset: "stress".into(),
        schema: None,
    });

    let app_tok = "0123456789abcdef_stress_a";
    let mut cfg = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        "stress.rgraph".into(),
        vec![Client {
            name: "app".into(),
            token: app_tok.into(),
            admin: false,
            max_searches: Some(1),
            interactive: true,
            allowed_graphs: None,
        }],
    );
    cfg.permits = 2;
    cfg.request_timeout = Duration::from_millis(1);
    cfg.queue_timeout = Duration::from_millis(50);
    cfg.max_cross_pairs = 50_000;

    let state = State::from_snapshot(cfg, snap, None).expect("state");
    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let s2 = Arc::clone(&state);
    let server = tokio::spawn(async move {
        let _ = serve(s2, listener).await;
    });

    // 1. Upfront 400 validation on /paths/shortest (minHops=0) and /jobs/cross (invalid maxHops / costCap).
    let bad_min = send_http(
        addr,
        "POST",
        "/paths/shortest",
        Some(app_tok),
        Some(r##"{"source":"#10","target":"#20","minHops":0,"maxHops":4}"##),
    )
    .await;
    assert_eq!(bad_min.status, 400, "minHops=0 must return 400: {}", bad_min.body);

    let bad_cross_hops = send_http(
        addr,
        "POST",
        "/jobs/cross",
        Some(app_tok),
        Some(r##"{"left":["#10"],"right":["#20"],"maxHops":99}"##),
    )
    .await;
    assert_eq!(bad_cross_hops.status, 400, "invalid maxHops on /jobs/cross must return 400");

    let bad_cross_cap = send_http(
        addr,
        "POST",
        "/jobs/cross",
        Some(app_tok),
        Some(r##"{"left":["#10"],"right":["#20"],"costCap":-5.0}"##),
    )
    .await;
    assert_eq!(bad_cross_cap.status, 400, "negative costCap on /jobs/cross must return 400");

    // 2. Cooperative 504 request_timeout on a heavy Yen query, confirming arena returns to pool promptly.
    let heavy_yens = json!({
        "source": "#10",
        "target": "#3500",
        "k": 50,
        "maxCandidates": 500,
        "maxHops": 10,
        "costCap": 100.0,
        "hubDegree": 10000
    })
    .to_string();
    let timeout_resp = send_http(addr, "POST", "/paths/yens", Some(app_tok), Some(&heavy_yens)).await;
    assert_eq!(timeout_resp.status, 504, "expected 504 timeout, got: {}", timeout_resp.body);

    // Wait briefly for the cooperatively cancelled worker to drop its arena lease and ClientSlot.
    for _ in 0..50 {
        if state.arenas.in_use() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(state.arenas.in_use(), 0, "arena must be returned promptly after cooperative 504 cancellation");
    let met = send_http(addr, "GET", "/metrics", Some(app_tok), None).await;
    assert!(met.body.contains("rgraph_searches_cancelled_total 1"), "metrics: {}", met.body);

    // 3. Enforce per-client concurrency limit (max_searches = 1) -> 503 client_limit on concurrent requests,
    // including across /paths/expand!
    let held_slot = state.client_limits.try_acquire("app").expect("acquire sole slot");
    let busy_expand =
        send_http(addr, "POST", "/paths/expand", Some(app_tok), Some(r##"{"node":"#10","depth":2,"limit":20}"##)).await;
    assert_eq!(busy_expand.status, 503, "expected 503 client_limit on /paths/expand: {}", busy_expand.body);
    assert!(busy_expand.body.contains("client_limit"));
    drop(held_slot);

    // 4. Mid-flight DELETE /jobs/{id} while a cross job is actively running -> cancels cleanly!
    let left: Vec<String> = (10..110).map(|i| format!("#{i}")).collect();
    let right: Vec<String> = (2000..2100).map(|i| format!("#{i}")).collect();
    let heavy_cross = json!({
        "left": left,
        "right": right,
        "maxHops": 8,
        "costCap": 40.0,
        "hubDegree": 10000
    })
    .to_string();
    let sub = send_http(addr, "POST", "/jobs/cross", Some(app_tok), Some(&heavy_cross)).await;
    assert_eq!(sub.status, 202, "body: {}", sub.body);
    let sub_json: Value = serde_json::from_str(&sub.body).unwrap();
    let job_id = sub_json["id"].as_str().unwrap().to_string();

    // Immediately issue DELETE to cancel while running (or queued).
    let del = send_http(addr, "DELETE", &format!("/jobs/{job_id}"), Some(app_tok), None).await;
    assert!(matches!(del.status, 200 | 202), "unexpected delete status {}: {}", del.status, del.body);

    let mut status = String::new();
    for _ in 0..100 {
        let poll = send_http(addr, "GET", &format!("/jobs/{job_id}"), Some(app_tok), None).await;
        assert_eq!(poll.status, 200);
        let pj: Value = serde_json::from_str(&poll.body).unwrap();
        status = pj["status"].as_str().unwrap().to_string();
        if status == "cancelled" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(status, "cancelled", "running cross job must transition to cancelled promptly");

    server.abort();
}

#[test]
fn jobs_startup_enforces_max_results_bytes_and_recovers_interrupted_jobs() {
    let dir = std::env::temp_dir().join(format!("rgraph_jobs_evict_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    // Write 3 persisted job JSON files:
    // - job-100-0001 (completed, 500 bytes, oldest)
    // - job-200-0002 (completed, 500 bytes, newer)
    // - job-300-0003 (was running when process crashed -> must recover to failed!)
    let j1 = json!({
        "id": "job-100-0001",
        "client": "app",
        "status": "completed",
        "createdAt": 100,
        "finishedAt": 101,
        "pairsTotal": 1,
        "settled": 1,
        "relaxed": 1,
        "resultBytes": 500
    });
    let j2 = json!({
        "id": "job-200-0002",
        "client": "app",
        "status": "completed",
        "createdAt": 200,
        "finishedAt": 201,
        "pairsTotal": 1,
        "settled": 1,
        "relaxed": 1,
        "resultBytes": 500
    });
    let j3 = json!({
        "id": "job-300-0003",
        "client": "app",
        "status": "running",
        "createdAt": 300,
        "pairsTotal": 10,
        "settled": 0,
        "relaxed": 0,
        "resultBytes": 0
    });
    fs::write(dir.join("job-100-0001.json"), j1.to_string()).unwrap();
    fs::write(dir.join("job-200-0002.json"), j2.to_string()).unwrap();
    fs::write(dir.join("job-300-0003.json"), j3.to_string()).unwrap();

    // Limit max_results_bytes to 600 so job-100-0001 (oldest) MUST be evicted at startup.
    let jobs = rgraph_service::Jobs::new(2, 8, 600, 600, Duration::from_secs(3600), Some(dir.clone())).unwrap();
    let (_, _, stored, stored_bytes) = jobs.counts();
    assert_eq!(stored, 2, "oldest job must be evicted to satisfy max_results_bytes");
    assert_eq!(stored_bytes, 500);
    assert!(!dir.join("job-100-0001.json").exists(), "evicted job file must be removed from disk");

    // Verify recovered job-300-0003 was persisted back to disk as 'failed'.
    let rec3: Value = serde_json::from_str(&fs::read_to_string(dir.join("job-300-0003.json")).unwrap()).unwrap();
    assert_eq!(rec3["status"], "failed");

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn http_nodes_components_schema_direction_openapi_auth_and_relative_reload() {
    let dir = std::env::temp_dir().join(format!("rgraph_http_extra_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    let snap = generate_synthetic(&SynthConfig {
        node_count: 80,
        avg_degree: 6.0,
        hub_count: 1,
        seed: 55,
        include_attrs: true,
        dataset: "extra-v1".into(),
        schema: None,
    });
    let snap_path = dir.join("graph.rgraph");
    write_snapshot(&snap, &snap_path).expect("write snapshot");

    let app_tok = "0123456789abcdef_extra_app";
    let admin_tok = "0123456789abcdef_extra_adm";

    let mut cfg = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        // Simulate relative filename inside `snapshot_dir` (like examples/rgraphd.toml).
        std::path::PathBuf::from("graph.rgraph"),
        vec![
            Client {
                name: "app".into(),
                token: app_tok.into(),
                admin: false,
                max_searches: Some(4),
                interactive: true,
                allowed_graphs: None,
            },
            Client {
                name: "ops".into(),
                token: admin_tok.into(),
                admin: true,
                max_searches: Some(4),
                interactive: true,
                allowed_graphs: None,
            },
        ],
    );
    cfg.snapshot_dir = dir.clone();
    cfg.max_body_bytes = 256;

    let state = State::from_snapshot(cfg, snap, None).expect("state");
    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let s2 = Arc::clone(&state);
    let server = tokio::spawn(async move {
        let _ = serve(s2, listener).await;
    });

    // 1. Auth: case-insensitive `bearer ` accepted; raw token (missing scheme) rejected with 401.
    let lower_bearer =
        send_http_raw_auth(addr, "GET", "/nodes/%230?includeAttrs=true", Some(&format!("bearer {app_tok}")), None)
            .await;
    assert_eq!(lower_bearer.status, 200, "lowercase bearer must succeed: {}", lower_bearer.body);
    let node_json: Value = serde_json::from_str(&lower_bearer.body).unwrap();
    assert_eq!(node_json["id"], 0);
    assert!(node_json["attrs"].is_object(), "expected attrs on /nodes/{{ref}}: {node_json}");

    let raw_tok = send_http_raw_auth(addr, "GET", "/nodes/%230", Some(app_tok), None).await;
    assert_eq!(raw_tok.status, 401, "raw token without Bearer scheme must be 401: {}", raw_tok.body);

    // 2. GET /components?top=5
    let comps = send_http(addr, "GET", "/components?top=5", Some(app_tok), None).await;
    assert_eq!(comps.status, 200, "components failed: {}", comps.body);
    let comps_json: Value = serde_json::from_str(&comps.body).unwrap();
    assert!(comps_json["componentCount"].as_u64().unwrap() >= 1);
    assert_ne!(comps_json["largest"].as_array().unwrap(), &Vec::<Value>::new());
    assert!(comps_json["largest"][0]["size"].as_u64().unwrap() >= 1);

    // 3. POST /paths/expand with includeAttrs=true returns edge attrs.
    let exp = send_http(
        addr,
        "POST",
        "/paths/expand",
        Some(app_tok),
        Some(r##"{"node":"#0","depth":2,"limit":25,"includeAttrs":true}"##),
    )
    .await;
    assert_eq!(exp.status, 200, "expand failed: {}", exp.body);
    let exp_json: Value = serde_json::from_str(&exp.body).unwrap();
    let edges = exp_json["edges"].as_array().unwrap();
    assert_ne!(edges, &Vec::<Value>::new());
    assert!(edges.iter().any(|e| e["attrs"].is_object()), "expected attrs on expanded edges: {exp_json}");

    // 4. POST /paths/pair with direction="schema".
    let pair = send_http(
        addr,
        "POST",
        "/paths/pair",
        Some(app_tok),
        Some(r##"{"source":"#0","target":"#5","maxHops":6,"direction":"schema","includeAttrs":true}"##),
    )
    .await;
    assert_eq!(pair.status, 200, "schema direction pair failed: {}", pair.body);

    // 5. Payload exceeding max_body_bytes -> 413 Payload Too Large.
    let huge = format!(r##"{{"source":"#0","target":"#1","pad":"{}"}}"##, "x".repeat(400));
    let too_big = send_http(addr, "POST", "/paths/pair", Some(app_tok), Some(&huge)).await;
    assert_eq!(too_big.status, 413, "expected 413 payload_too_large: {}", too_big.body);

    // 6. POST /admin/reload with `{}` resolves relative `snapshot` inside `snapshot_dir`.
    let reload = send_http(addr, "POST", "/admin/reload", Some(admin_tok), Some("{}")).await;
    assert_eq!(reload.status, 200, "relative reload failed: {}", reload.body);
    let rj: Value = serde_json::from_str(&reload.body).unwrap();
    assert_eq!(rj["dataset"], "extra-v1");

    // 7. GET /openapi.json has schemas, requestBodies, and 202 on DELETE /jobs/{id}.
    let spec_resp = send_http(addr, "GET", "/openapi.json", None, None).await;
    assert_eq!(spec_resp.status, 200);
    let spec: Value = serde_json::from_str(&spec_resp.body).unwrap();
    assert_eq!(spec["openapi"], "3.1.0");
    assert!(spec["components"]["schemas"]["PairRequest"].is_object());
    assert!(spec["components"]["schemas"]["ComponentsResponse"].is_object());
    assert!(spec["paths"]["/nodes/{ref}"]["get"]["responses"]["200"].is_object());
    assert!(spec["paths"]["/components"]["get"]["responses"]["200"].is_object());
    assert!(spec["paths"]["/jobs/{id}"]["delete"]["responses"]["202"].is_object());
    assert!(spec["paths"]["/paths/pair"]["post"]["requestBody"].is_object());

    server.abort();
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn http_analytics_cors_preflight_and_percent_decoded_params() {
    let dir = std::env::temp_dir().join(format!("rgraph_http_analytics_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    // Build a deterministic graph with a cycle 0->1->2->0 and bridge 0->3, 4->3, 3->5.
    let edges_csv = dir.join("edges.csv");
    fs::write(
        &edges_csv,
        "src,dst,type,weight\n\
         u0,u1,WIRE,1.0\n\
         u1,u2,WIRE,1.0\n\
         u2,u0,WIRE,1.0\n\
         u0,u3,WIRE,1.5\n\
         u4,u3,WIRE,1.2\n\
         u3,u5,WIRE,1.0\n",
    )
    .unwrap();
    let snap =
        rgraph_core::ingest::import_edges_only_csv(&edges_csv, None, &rgraph_core::ingest::CsvImportConfig::default())
            .expect("import edges-only");
    let snap_path = dir.join("analytics.rgraph");
    write_snapshot(&snap, &snap_path).expect("write snapshot");

    let tok = "0123456789abcdef_analytics_tok";
    let mut cfg = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        snap_path,
        vec![Client {
            name: "app".into(),
            token: tok.into(),
            admin: false,
            max_searches: Some(4),
            interactive: true,
            allowed_graphs: None,
        }],
    );
    cfg.cors_allow_origin = Some("*".to_string());

    let state = State::from_snapshot(cfg, snap, None).expect("state");
    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let s2 = Arc::clone(&state);
    let server = tokio::spawn(async move {
        let _ = serve(s2, listener).await;
    });

    // 1. CORS OPTIONS preflight returns 204 with Access-Control-* headers (without auth).
    let preflight = send_http(addr, "OPTIONS", "/paths/reach", None, None).await;
    assert_eq!(preflight.status, 204);
    assert!(
        preflight.headers.to_ascii_lowercase().contains("access-control-allow-origin: *"),
        "missing CORS header on OPTIONS: {}",
        preflight.headers
    );

    // 2. Unauthorized 401 still carries CORS header so browser clients see the error cleanly.
    let unauth = send_http(addr, "POST", "/paths/reach", None, Some(r#"{"seed":"u0"}"#)).await;
    assert_eq!(unauth.status, 401);
    assert!(
        unauth.headers.to_ascii_lowercase().contains("access-control-allow-origin: *"),
        "missing CORS header on 401: {}",
        unauth.headers
    );

    // 3. Percent-decoded edgeTypes on GET /components (`WIRE%2CWIRE` -> `WIRE,WIRE`).
    let comps = send_http(addr, "GET", "/components?edgeTypes=WIRE%2CWIRE&top=3", Some(tok), None).await;
    assert_eq!(comps.status, 200, "components percent-decode failed: {}", comps.body);

    // 4. POST /paths/reach
    let reach = send_http(
        addr,
        "POST",
        "/paths/reach",
        Some(tok),
        Some(r#"{"seed":"u0","direction":"outgoing","maxHops":3,"costCap":10.0,"limit":20}"#),
    )
    .await;
    assert_eq!(reach.status, 200, "reach failed: {}", reach.body);
    let rj: Value = serde_json::from_str(&reach.body).unwrap();
    assert!(rj["entries"].as_array().unwrap().iter().any(|e| e["node"]["key"] == "u5"), "{rj}");

    // 5. POST /paths/meet
    let meet = send_http(
        addr,
        "POST",
        "/paths/meet",
        Some(tok),
        Some(r#"{"seeds":["u0","u4"],"direction":"outgoing","maxHops":3,"costCap":10.0,"minSeeds":2}"#),
    )
    .await;
    assert_eq!(meet.status, 200, "meet failed: {}", meet.body);
    let mj: Value = serde_json::from_str(&meet.body).unwrap();
    assert_eq!(mj["bridges"][0]["node"]["key"], "u3", "{mj}");

    // 6. POST /paths/cycles
    let cyc = send_http(
        addr,
        "POST",
        "/paths/cycles",
        Some(tok),
        Some(r#"{"seed":"u0","direction":"outgoing","minHops":2,"maxHops":5,"costCap":10.0}"#),
    )
    .await;
    assert_eq!(cyc.status, 200, "cycles failed: {}", cyc.body);
    let cj: Value = serde_json::from_str(&cyc.body).unwrap();
    assert_eq!(cj["cycles"].as_array().unwrap().len(), 1, "{cj}");

    // 7. POST /paths/ppr
    let ppr = send_http(
        addr,
        "POST",
        "/paths/ppr",
        Some(tok),
        Some(r#"{"seeds":["u0"],"direction":"outgoing","alpha":0.15,"eps":0.0001,"limit":10}"#),
    )
    .await;
    assert_eq!(ppr.status, 200, "ppr failed: {}", ppr.body);
    let pj: Value = serde_json::from_str(&ppr.body).unwrap();
    assert_eq!(pj["scores"][0]["node"]["key"], "u0", "{pj}");

    // 8. GET / serves the embedded single-file Web Graph Explorer UI with security headers.
    let ui_resp = send_http(addr, "GET", "/", None, None).await;
    assert_eq!(ui_resp.status, 200);
    let ui_hdrs = ui_resp.headers.to_ascii_lowercase();
    assert!(ui_hdrs.contains("content-type: text/html"));
    assert!(ui_hdrs.contains("content-security-policy:"), "missing CSP header: {}", ui_resp.headers);
    assert!(ui_hdrs.contains("base-uri 'none'"), "missing base-uri directive in CSP: {}", ui_resp.headers);
    assert!(ui_hdrs.contains("object-src 'none'"), "missing object-src directive in CSP: {}", ui_resp.headers);
    assert!(ui_hdrs.contains("form-action 'none'"), "missing form-action directive in CSP: {}", ui_resp.headers);
    assert!(ui_hdrs.contains("x-content-type-options: nosniff"), "missing nosniff header: {}", ui_resp.headers);
    assert!(ui_hdrs.contains("x-frame-options: deny"), "missing X-Frame-Options header: {}", ui_resp.headers);
    assert!(ui_hdrs.contains("referrer-policy: no-referrer"), "missing Referrer-Policy header: {}", ui_resp.headers);
    assert!(ui_resp.body.contains("<title>rgraph Explorer</title>"));

    // 9. OpenAPI documents the 4 new endpoints and camelCase HealthResponse.
    let spec_resp = send_http(addr, "GET", "/openapi.json", None, None).await;
    assert_eq!(spec_resp.status, 200);
    let spec: Value = serde_json::from_str(&spec_resp.body).unwrap();
    assert!(spec["components"]["schemas"]["HealthResponse"]["properties"]["gitSha"].is_object());
    for ep in ["/paths/reach", "/paths/meet", "/paths/cycles", "/paths/ppr"] {
        assert!(spec["paths"][ep]["post"]["requestBody"].is_object(), "missing openapi path {ep}");
    }

    server.abort();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn zero_config_fits_small_memory_limit_and_scales_results_budget() {
    let dir = std::env::temp_dir().join(format!("rgraph_mem_budget_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    let snap = generate_synthetic(&SynthConfig {
        node_count: 64,
        avg_degree: 4.0,
        hub_count: 1,
        seed: 77,
        include_attrs: false,
        dataset: "mem-budget".into(),
        schema: None,
    });
    let snap_path = dir.join("small.rgraph");
    write_snapshot(&snap, &snap_path).expect("write snap");

    // Default Config::new must start cleanly inside a 512 MiB container limit.
    let mut cfg = Config::new("127.0.0.1:0".parse().unwrap(), snap_path.clone(), Vec::new());
    cfg.allow_anonymous = true;
    cfg.memory_limit = Some(512 << 20);
    assert_eq!(cfg.max_results_bytes, Config::DEFAULT_MAX_RESULTS_BYTES);
    let state = State::load(cfg).expect("zero-config must fit 512 MiB limit");
    assert_eq!(state.config.max_results_bytes, 128 << 20);
    assert!(state.config.max_job_result_bytes <= state.config.max_results_bytes);

    // Explicit oversized max_results_bytes must still fail MemoryPlan::check with OutOfMemory.
    let mut oversized = Config::new("127.0.0.1:0".parse().unwrap(), snap_path.clone(), Vec::new());
    oversized.allow_anonymous = true;
    oversized.max_results_bytes = 512 << 20;
    oversized.memory_limit = Some(512 << 20);
    let err = State::load(oversized).expect_err("explicit oversized budget must fail");
    assert_eq!(err.kind(), std::io::ErrorKind::OutOfMemory);

    // Explicitly setting max_results_bytes == DEFAULT_MAX_RESULTS_BYTES (256 MiB) via
    // set_max_results_bytes or TOML must NOT be silently scaled down.
    let mut explicit_256 = Config::new("127.0.0.1:0".parse().unwrap(), snap_path.clone(), Vec::new());
    explicit_256.allow_anonymous = true;
    explicit_256.set_max_results_bytes(Config::DEFAULT_MAX_RESULTS_BYTES);
    explicit_256.memory_limit = Some(512 << 20);
    let state_256 = State::load(explicit_256).expect("explicit 256 MiB fits 512 MiB");
    assert_eq!(state_256.config.max_results_bytes, 256 << 20);

    let toml_explicit_256 = format!(
        "snapshot = {:?}\nallow_anonymous = true\nmax_results_mb = 256\nmemory_limit_mb = 320\n",
        snap_path.to_string_lossy()
    );
    let toml_cfg = Config::from_toml(&toml_explicit_256).expect("parse toml");
    let err_256 = State::load(toml_cfg).expect_err("explicit 256 MiB + 128 MiB overhead must fail 320 MiB limit");
    assert_eq!(err_256.kind(), std::io::ErrorKind::OutOfMemory);

    // State::from_snapshot(..., None) must honor config.memory_limit and scale default budget.
    let mut from_snap_cfg = Config::new("127.0.0.1:0".parse().unwrap(), snap_path, Vec::new());
    from_snap_cfg.allow_anonymous = true;
    from_snap_cfg.memory_limit = Some(512 << 20);
    let from_snap_state = State::from_snapshot(from_snap_cfg, snap, None).expect("from_snapshot");
    assert_eq!(from_snap_state.memory_limit, Some(512 << 20));
    assert_eq!(from_snap_state.config.max_results_bytes, 128 << 20);

    // Bare filename snapshot_dir defaults to ".".
    let bare = Config::new("127.0.0.1:0".parse().unwrap(), std::path::PathBuf::from("demo.rgraph"), Vec::new());
    assert_eq!(bare.snapshot_dir, std::path::PathBuf::from("."));

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn rgraphd_env_only_startup_with_bare_filename_snapshot() {
    let dir = std::env::temp_dir().join(format!("rgraphd_env_only_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    let snap = generate_synthetic(&SynthConfig {
        node_count: 32,
        avg_degree: 3.0,
        hub_count: 1,
        seed: 99,
        include_attrs: false,
        dataset: "env-bare".into(),
        schema: None,
    });
    let snap_path = dir.join("bare.rgraph");
    write_snapshot(&snap, &snap_path).expect("write bare snap");

    // Pick an ephemeral localhost port.
    let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
    let addr = probe.local_addr().unwrap();
    drop(probe);

    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_rgraphd"))
        .current_dir(&dir)
        .env_remove("RGRAPHD_CORS")
        .env("RGRAPHD_SNAPSHOT", "bare.rgraph")
        .env("RGRAPHD_ALLOW_ANONYMOUS", "true")
        .env("RGRAPHD_BIND", addr.to_string())
        .env("RGRAPHD_PERMITS", "2")
        .env("RGRAPHD_MAX_RESULTS_MB", "32")
        .env("RGRAPHD_MEMORY_LIMIT_MB", "512")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn rgraphd");

    let mut ready = false;
    for _ in 0..60 {
        if let Ok(Some(status)) = child.try_wait() {
            let out = child.wait_with_output().unwrap();
            panic!("rgraphd exited prematurely ({status}): {}", String::from_utf8_lossy(&out.stderr));
        }
        if TcpStream::connect(addr).await.is_ok() {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(ready, "rgraphd did not start listening on {addr}");

    let rz = send_http(addr, "GET", "/readyz", None, None).await;
    assert_eq!(rz.status, 200, "readyz failed: {}", rz.body);
    let rj: Value = serde_json::from_str(&rz.body).unwrap();
    assert_eq!(rj["snapshot"]["dataset"], "env-bare");
    assert_eq!(rj["snapshot"]["nodeCount"], 32);

    let _ = child.kill();
    let _ = child.wait();
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn pair_self_loop_short_circuit_and_cached_components_without_arena() {
    let dir = std::env::temp_dir().join(format!("rgraph_pair_comp_cache_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    let snap = generate_synthetic(&SynthConfig {
        node_count: 60,
        avg_degree: 4.0,
        hub_count: 1,
        seed: 55,
        include_attrs: true,
        dataset: "cache-test".into(),
        schema: None,
    });
    let node3_key = snap.key_of(3).to_string();
    let snap_path = dir.join("cache.rgraph");
    write_snapshot(&snap, &snap_path).expect("write snap");

    // Second snapshot with 0 edges (40 isolated components) to verify cache invalidation across reload.
    let mut s2_schema = rgraph_core::Schema::new(0.0);
    let s2_lbl = s2_schema.add_label("Entity", false).unwrap();
    let _ = s2_schema.add_edge_type("LINK", 1.0, false).unwrap();
    let s2_graph = rgraph_core::graph::build_csr(&s2_schema, 40, vec![s2_lbl; 40], &[], None);
    let s2_keys: Vec<String> = (0..40).map(|i| format!("iso-{i}")).collect();
    let s2_names: Vec<String> = (0..40).map(|i| format!("Iso {i}")).collect();
    let snap2 = rgraph_core::Snapshot::from_parts(
        s2_schema,
        rgraph_core::Provenance {
            node_count: 40,
            edge_count: 0,
            created_at: 1_700_000_001,
            dataset: "cache-test-v2".into(),
        },
        s2_graph,
        rgraph_core::attrs::NodeAttrs::default(),
        rgraph_core::attrs::EdgeAttrs::default(),
        &s2_keys,
        &s2_names,
    );
    let snap2_path = dir.join("cache_v2.rgraph");
    write_snapshot(&snap2, &snap2_path).expect("write snap2");

    let tok = "0123456789abcdef_cache_tok";
    let mut cfg = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        snap_path,
        vec![Client {
            name: "app".into(),
            token: tok.into(),
            admin: true,
            max_searches: Some(4),
            interactive: true,
            allowed_graphs: None,
        }],
    );
    cfg.permits = 1;

    let state = State::from_snapshot(cfg, snap, None).expect("state");
    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let s2 = Arc::clone(&state);
    let server = tokio::spawn(async move {
        let _ = serve(s2, listener).await;
    });

    // 1. POST /paths/pair with source == target (even via distinct ref formats + includeAttrs) must short-circuit.
    let self_body = format!(r##"{{"source":"#3","target":"{node3_key}","maxHops":6,"includeAttrs":true}}"##);
    let self_pair = send_http(addr, "POST", "/paths/pair", Some(tok), Some(&self_body)).await;
    assert_eq!(self_pair.status, 200, "self pair failed: {}", self_pair.body);
    let pj: Value = serde_json::from_str(&self_pair.body).unwrap();
    assert_eq!(pj["found"], true);
    assert_eq!(pj["stats"]["settled"], 1);
    assert_eq!(pj["stats"]["relaxed"], 0);
    assert_eq!(pj["path"]["cost"], 0.0);
    assert_eq!(pj["path"]["hops"], 0);
    assert_eq!(pj["path"]["edges"].as_array().unwrap().len(), 0);
    assert_eq!(pj["path"]["nodes"].as_array().unwrap().len(), 1);
    assert!(pj["path"]["nodes"][0]["attrs"].is_object());

    // 2. Hold the ONLY Searcher arena permit; GET /components must STILL succeed without deadlocking/503!
    let held_lease = state.arenas.acquire(Duration::from_secs(1), 60).await.expect("hold sole arena");
    let c1 = send_http(addr, "GET", "/components?top=2", Some(tok), None).await;
    assert_eq!(c1.status, 200, "components while arena held failed: {}", c1.body);
    let c1j: Value = serde_json::from_str(&c1.body).unwrap();
    assert!(c1j["componentCount"].as_u64().unwrap() >= 1);
    assert!(c1j["componentCount"].as_u64().unwrap() < 40);
    assert!(c1j["largest"].as_array().unwrap().len() <= 2);

    // 3. Second GET /components with larger `top=5` serves from cache with same componentCount.
    let c2 = send_http(addr, "GET", "/components?top=5", Some(tok), None).await;
    assert_eq!(c2.status, 200, "cached components failed: {}", c2.body);
    let c2j: Value = serde_json::from_str(&c2.body).unwrap();
    assert_eq!(c2j["componentCount"], c1j["componentCount"]);
    assert_eq!(c2j["isolated"], c1j["isolated"]);

    // 4. Concurrent requests for a new edgeTypes key both succeed cleanly.
    let (r_a, r_b) = tokio::join!(
        send_http(addr, "GET", "/components?edgeTypes=KNOWS&top=3", Some(tok), None),
        send_http(addr, "GET", "/components?edgeTypes=KNOWS&top=3", Some(tok), None),
    );
    assert_eq!(r_a.status, 200, "body: {}", r_a.body);
    assert_eq!(r_b.status, 200, "body: {}", r_b.body);
    let ja: Value = serde_json::from_str(&r_a.body).unwrap();
    let jb: Value = serde_json::from_str(&r_b.body).unwrap();
    assert_eq!(ja["componentCount"], jb["componentCount"]);

    // 5. Release arena, hot-reload to snap2 (40 isolated nodes), and verify /components cache invalidates!
    drop(held_lease);
    let rel = send_http(addr, "POST", "/admin/reload", Some(tok), Some(r#"{"path":"cache_v2.rgraph"}"#)).await;
    assert_eq!(rel.status, 200, "reload failed: {}", rel.body);
    let c_after = send_http(addr, "GET", "/components?top=5", Some(tok), None).await;
    assert_eq!(c_after.status, 200, "components after reload failed: {}", c_after.body);
    let ca: Value = serde_json::from_str(&c_after.body).unwrap();
    assert_eq!(ca["componentCount"], 40);
    assert_eq!(ca["isolated"], 40);

    server.abort();
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn http_node_search_query_lookup_meet_legs_label_filters_and_openapi_parity() {
    let mut schema = rgraph_core::Schema::new(0.0);
    let person = schema.add_label("Person", false).unwrap();
    let company = schema.add_label("Company", false).unwrap();
    let address = schema.add_label("Address", false).unwrap();
    let link = schema.add_edge_type("LINK", 1.0, false).unwrap();

    // 0(Person:alice/eu) -- 1(Company:acme) -- 2(Person:bob)
    // 0(Person:alice/eu) -- 3(Address:shared-addr) -- 2(Person:bob)
    // 4(Company:corp, isolated deg=0) exercises relevance vs global sort=degree on q="corp".
    let g = rgraph_core::graph::build_csr(
        &schema,
        5,
        vec![person, company, person, address, company],
        &[(0, 1, link, None), (1, 2, link, None), (0, 3, link, None), (3, 2, link, None)],
        None,
    );
    let mut na = rgraph_core::attrs::NodeAttrsBuilder::new();
    na.push(1, "tier", &rgraph_core::attrs::AttrValue::from("gold"));
    let snap = rgraph_core::Snapshot::from_parts(
        schema,
        rgraph_core::Provenance { node_count: 5, edge_count: 4, created_at: 1_700_000_000, dataset: "parity".into() },
        g,
        na.finish(),
        rgraph_core::attrs::EdgeAttrs::default(),
        &["alice/eu".into(), "acme".into(), "bob".into(), "shared-addr".into(), "corp".into()],
        &["Alice Europe".into(), "Acme Corp".into(), "Bob Smith".into(), "100 Main St".into(), "Corp".into()],
    );

    let mut cfg = Config::new("127.0.0.1:0".parse().unwrap(), "parity.rgraph".into(), Vec::new());
    cfg.allow_anonymous = true;
    cfg.permits = 2;
    let state = State::from_snapshot(cfg, snap, None).expect("state");
    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let s2 = Arc::clone(&state);
    let server = tokio::spawn(async move {
        let _ = serve(s2, listener).await;
    });

    // 1. GET /nodes?ref=... supports keys containing '/'.
    let slash_node = send_http(addr, "GET", "/nodes?ref=Person:alice%2Feu&includeAttrs=true", None, None).await;
    assert_eq!(slash_node.status, 200, "GET /nodes?ref failed: {}", slash_node.body);
    let sj: Value = serde_json::from_str(&slash_node.body).unwrap();
    assert_eq!(sj["key"], "alice/eu");
    assert_eq!(sj["name"], "Alice Europe");

    let missing_ref = send_http(addr, "GET", "/nodes", None, None).await;
    assert_eq!(missing_ref.status, 400);

    // 2. GET /nodes/search with query, label filter, sort=degree, and includeAttrs.
    let sr = send_http(addr, "GET", "/nodes/search?q=acme&label=Company&includeAttrs=true", None, None).await;
    assert_eq!(sr.status, 200, "GET /nodes/search failed: {}", sr.body);
    let srj: Value = serde_json::from_str(&sr.body).unwrap();
    assert_eq!(srj["count"], 1);
    assert_eq!(srj["nodes"][0]["key"], "acme");
    assert_eq!(srj["nodes"][0]["attrs"]["tier"], "gold");

    let top = send_http(addr, "GET", "/nodes/search?sort=degree&limit=3", None, None).await;
    assert_eq!(top.status, 200, "top-degree search failed: {}", top.body);
    let tj: Value = serde_json::from_str(&top.body).unwrap();
    assert_eq!(tj["count"], 3);

    // Relevance ranks exact match "corp" (deg=0) #1; sort=degree ranks substring match "acme" (deg=2) #1 globally.
    let q_rel = send_http(addr, "GET", "/nodes/search?q=corp&limit=1", None, None).await;
    assert_eq!(q_rel.status, 200);
    let rel_json: Value = serde_json::from_str(&q_rel.body).unwrap();
    assert_eq!(rel_json["nodes"][0]["key"], "corp");

    let q_deg = send_http(addr, "GET", "/nodes/search?q=corp&sort=degree&limit=1", None, None).await;
    assert_eq!(q_deg.status, 200);
    let deg_json: Value = serde_json::from_str(&q_deg.body).unwrap();
    assert_eq!(deg_json["nodes"][0]["key"], "acme");

    // 3. POST /paths/meet returns legs AND respects excludeLabels / allowedLabels.
    let meet_body = json!({
        "seeds": ["alice/eu", "bob"],
        "maxHops": 2,
        "excludeLabels": ["Address"],
        "includeAttrs": true
    })
    .to_string();
    let meet_resp = send_http(addr, "POST", "/paths/meet", None, Some(&meet_body)).await;
    assert_eq!(meet_resp.status, 200, "meet failed: {}", meet_resp.body);
    let mj: Value = serde_json::from_str(&meet_resp.body).unwrap();
    let bridges = mj["bridges"].as_array().unwrap();
    assert_eq!(bridges.len(), 1, "Address bridge must be excluded: {mj}");
    assert_eq!(bridges[0]["node"]["key"], "acme");
    assert_eq!(bridges[0]["legs"].as_array().unwrap().len(), 2);

    // 4. POST /paths/pair & /paths/yens with allowedLabels: ["Company"] only routes via acme.
    let yens_body = json!({
        "source": "alice/eu",
        "target": "bob",
        "k": 5,
        "maxHops": 4,
        "allowedLabels": ["Company"]
    })
    .to_string();
    let yens_resp = send_http(addr, "POST", "/paths/yens", None, Some(&yens_body)).await;
    assert_eq!(yens_resp.status, 200, "yens label filter failed: {}", yens_resp.body);
    let yj: Value = serde_json::from_str(&yens_resp.body).unwrap();
    assert_eq!(yj["paths"].as_array().unwrap().len(), 1);
    assert_eq!(yj["paths"][0]["nodes"][1]["key"], "acme");

    // 5. Unknown label rejected with 400.
    let bad_lbl = send_http(
        addr,
        "POST",
        "/paths/pair",
        None,
        Some(r#"{"source":"alice/eu","target":"bob","allowedLabels":["NoSuchLabel"]}"#),
    )
    .await;
    assert_eq!(bad_lbl.status, 400);

    // 6. OpenAPI 3.1 parity assertions: nullable PairResponse.path, concrete $refs, /nodes/search, /nodes, hubThreshold, allowedLabels.
    let oa = send_http(addr, "GET", "/openapi.json", None, None).await;
    assert_eq!(oa.status, 200);
    let oaj: Value = serde_json::from_str(&oa.body).unwrap();
    assert!(oaj["paths"]["/nodes/search"]["get"].is_object());
    assert!(oaj["paths"]["/nodes"]["get"].is_object());
    assert!(oaj["components"]["schemas"]["PairResponse"]["properties"]["path"]["oneOf"].is_array());
    assert_eq!(
        oaj["components"]["schemas"]["MeetBridgeOut"]["properties"]["legs"]["items"]["$ref"],
        "#/components/schemas/MeetLegOut"
    );
    assert_eq!(
        oaj["components"]["schemas"]["JobRecord"]["properties"]["matches"]["items"]["$ref"],
        "#/components/schemas/CrossMatchOut"
    );
    assert!(oaj["components"]["schemas"]["PairRequest"]["properties"]["hubThreshold"].is_object());
    assert!(oaj["components"]["schemas"]["PairRequest"]["properties"]["allowedLabels"].is_object());
    assert!(oaj["components"]["schemas"]["PairRequest"]["properties"]["excludeLabels"].is_object());

    // 7. Embedded single-file Web Graph Explorer served on GET / with zero external CDNs,
    // entity search, Shortest/Pattern/Components modes, URL hash sharing, and WCAG 2.2 landmarks.
    let ui = send_http(addr, "GET", "/", None, None).await;
    assert_eq!(ui.status, 200, "GET / failed: {}", ui.body);
    assert!(ui.headers.to_ascii_lowercase().contains("text/html"), "headers: {}", ui.headers);
    assert!(ui.body.contains("<!DOCTYPE html>"));
    assert!(ui.body.contains("/nodes/search"));
    assert!(ui.body.contains("/nodes?ref="));
    assert!(ui.body.contains("data-mode=\"shortest\""));
    assert!(ui.body.contains("data-mode=\"pattern\""));
    assert!(ui.body.contains("data-mode=\"components\""));
    assert!(ui.body.contains("role=\"tablist\""));
    assert!(ui.body.contains("aria-live=\"polite\""));
    assert!(ui.body.contains(":focus-visible"));
    assert!(
        !ui.body.contains("https://") && !ui.body.contains("http://"),
        "explorer.html must have zero external CDN URLs"
    );

    server.abort();
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn split_sparse_dense_pools_high_concurrency_and_transparent_spill_promotion() {
    // 200-node synthetic graph so local queries stay small while deeper queries exceed sparse_max_cap=32.
    let snap = generate_synthetic(&SynthConfig {
        node_count: 200,
        avg_degree: 6.0,
        hub_count: 1,
        seed: 101,
        include_attrs: false,
        dataset: "split-pool".into(),
        schema: None,
    });

    let tok = "0123456789abcdef_splitpool";
    let mut cfg = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        "split.rgraph".into(),
        vec![Client {
            name: "app".into(),
            token: tok.into(),
            admin: false,
            max_searches: Some(12),
            interactive: true,
            allowed_graphs: None,
        }],
    );
    cfg.sparse_permits = Some(8);
    cfg.dense_permits = Some(1);
    cfg.permits = 1;
    cfg.queue_timeout = Duration::from_millis(80);
    cfg.request_timeout = Duration::from_secs(5);

    let state = State::from_snapshot(cfg, snap, None).expect("state");
    assert_eq!(state.arenas.sparse_total(), 8);
    assert_eq!(state.arenas.dense_total(), 1);

    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let s2 = Arc::clone(&state);
    let server = tokio::spawn(async move {
        let _ = serve(s2, listener).await;
    });

    // 1. Hold the SOLE dense arena permit; 6 concurrent sparse queries (> dense_permits = 1)
    // must STILL all succeed with zero dense spills!
    let held_dense = state.arenas.acquire_dense(Duration::from_secs(1), 200).await.expect("hold sole dense");
    assert_eq!(state.arenas.dense_in_use(), 1);

    let mut js = tokio::task::JoinSet::new();
    for i in 0..6 {
        let body = format!(r##"{{"source":"#{i}","target":"#{}","maxHops":3,"costCap":20.0}}"##, i + 1);
        js.spawn(async move { send_http(addr, "POST", "/paths/pair", Some(tok), Some(&body)).await });
    }
    while let Some(res) = js.join_next().await {
        let r = res.expect("join sparse request");
        assert_eq!(r.status, 200, "sparse query failed while dense held: {}", r.body);
    }
    assert_eq!(state.metrics.dense_spills(), 0);
    drop(held_dense);

    // 2. Lower sparse cap to 32 (spill triggers at >16 settled nodes) and verify transparent
    // promotion across pair, yens, reach, and meet under bounded dense_permits = 1 (zero deadlock!).
    state.arenas.set_sparse_max_cap(32);

    let (r_pair, r_yens, r_reach, r_meet) = tokio::join!(
        send_http(
            addr,
            "POST",
            "/paths/pair",
            Some(tok),
            Some(r##"{"source":"#0","target":"#150","maxHops":6,"costCap":50.0,"hubDegree":1000}"##),
        ),
        send_http(
            addr,
            "POST",
            "/paths/yens",
            Some(tok),
            Some(r##"{"source":"#0","target":"#150","k":3,"maxHops":6,"costCap":50.0,"hubDegree":1000}"##),
        ),
        send_http(
            addr,
            "POST",
            "/paths/reach",
            Some(tok),
            Some(r##"{"seed":"#0","maxHops":4,"costCap":50.0,"limit":100,"hubDegree":1000}"##),
        ),
        send_http(
            addr,
            "POST",
            "/paths/meet",
            Some(tok),
            Some(r##"{"seeds":["#0","#10"],"maxHops":4,"costCap":50.0,"limit":50,"hubDegree":1000}"##),
        ),
    );
    assert_eq!(r_pair.status, 200, "pair spill failed: {}", r_pair.body);
    assert_eq!(r_yens.status, 200, "yens spill failed: {}", r_yens.body);
    assert_eq!(r_reach.status, 200, "reach spill failed: {}", r_reach.body);
    assert_eq!(r_meet.status, 200, "meet spill failed: {}", r_meet.body);

    let reach_json: Value = serde_json::from_str(&r_reach.body).unwrap();
    assert!(reach_json["totalReached"].as_u64().unwrap() > 20, "reach must return full spilled tree: {}", r_reach.body);
    assert!(state.metrics.dense_spills() >= 2, "expected dense spills >= 2, got {}", state.metrics.dense_spills());

    // 3. When the sole dense permit is held and a query needs dense spill, it fails cleanly with
    // 503 queue_timeout and returns its sparse lease (sparse_in_use == 0).
    let held_dense2 = state.arenas.acquire_dense(Duration::from_secs(1), 200).await.expect("hold sole dense 2");
    let blocked = send_http(
        addr,
        "POST",
        "/paths/reach",
        Some(tok),
        Some(r##"{"seed":"#0","maxHops":4,"costCap":50.0,"limit":100,"hubDegree":1000}"##),
    )
    .await;
    assert_eq!(blocked.status, 503, "expected 503 queue_timeout when dense pool exhausted: {}", blocked.body);
    assert!(blocked.body.contains("queue_timeout"), "body: {}", blocked.body);
    assert_eq!(state.arenas.sparse_in_use(), 0, "sparse lease must be released before dense wait");
    drop(held_dense2);

    // 4. POST /jobs/cross also transparently promotes from sparse to dense under dense_permits = 1.
    let spills_before_cross = state.metrics.dense_spills();
    let cross_sub = send_http(
        addr,
        "POST",
        "/jobs/cross",
        Some(tok),
        Some(r##"{"left":["#0","#1","#2"],"right":["#150","#151"],"maxHops":6,"costCap":50.0,"hubDegree":1000}"##),
    )
    .await;
    assert_eq!(cross_sub.status, 202, "cross submit failed: {}", cross_sub.body);
    let cross_id = serde_json::from_str::<Value>(&cross_sub.body).unwrap()["id"].as_str().unwrap().to_string();
    let mut cross_done = None;
    for _ in 0..100 {
        let poll = send_http(addr, "GET", &format!("/jobs/{cross_id}"), Some(tok), None).await;
        assert_eq!(poll.status, 200);
        let j: Value = serde_json::from_str(&poll.body).unwrap();
        let status = j["status"].as_str().unwrap();
        if status == "completed" || status == "failed" || status == "cancelled" {
            cross_done = Some(j);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let cross_done = cross_done.expect("cross job did not finish");
    assert_eq!(cross_done["status"], "completed", "cross job failed: {cross_done}");
    assert_eq!(cross_done["matches"].as_array().unwrap().len(), 6, "expected 3x2 matches: {cross_done}");
    assert!(
        state.metrics.dense_spills() > spills_before_cross,
        "expected cross job to record dense spill (before={spills_before_cross}, after={})",
        state.metrics.dense_spills()
    );

    // 5. Verify all new Prometheus split-pool gauges and spill counter appear in /metrics.
    let met = send_http(addr, "GET", "/metrics", Some(tok), None).await;
    assert_eq!(met.status, 200);
    assert!(met.body.contains("rgraph_sparse_arenas_total 8"), "metrics:\n{}", met.body);
    assert!(met.body.contains("rgraph_sparse_arenas_in_use 0"), "metrics:\n{}", met.body);
    assert!(met.body.contains("rgraph_dense_arenas_total 1"), "metrics:\n{}", met.body);
    assert!(met.body.contains("rgraph_dense_arenas_in_use 0"), "metrics:\n{}", met.body);
    assert!(met.body.contains("rgraph_dense_spills_total "), "metrics:\n{}", met.body);

    server.abort();
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn http_hot_predicates_temporal_and_hop_template() {
    let dir = std::env::temp_dir().join(format!("rgraph_http_temporal_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    let nodes_csv = dir.join("nodes.csv");
    fs::write(
        &nodes_csv,
        "id,label,risk_score,category_code\n\
         p1,Person,0.9,10\n\
         a1,Account,0.4,20\n\
         a2,Account,0.5,20\n\
         a3,Account,0.8,30\n\
         p2,Person,0.2,10\n",
    )
    .unwrap();
    let edges_csv = dir.join("edges.csv");
    // Cheaper path p1->a1->a3 has non-monotonic timestamps (200 -> 150) and small amount on a1->a3 (50).
    // Chronological path p1->a2->a3 has monotonic timestamps (100 -> 140) and amount 500.
    // Direct p1->p2->a3 has wrong hop template labels/types.
    fs::write(
        &edges_csv,
        "src,dst,type,weight,timestamp,amount\n\
         p1,a1,OWNS,1.0,200,1000.0\n\
         a1,a3,WIRE,1.0,150,50.0\n\
         p1,a2,OWNS,2.0,100,600.0\n\
         a2,a3,WIRE,2.0,140,500.0\n\
         p1,p2,OWNS,0.5,110,900.0\n\
         p2,a3,WIRE,0.5,120,900.0\n",
    )
    .unwrap();

    let snap =
        rgraph_core::ingest::import_csv(&nodes_csv, &edges_csv, None, &rgraph_core::ingest::CsvImportConfig::default())
            .expect("import csv");
    assert!(snap.graph.has_arc_timestamps());
    assert!(snap.graph.has_arc_amounts());
    assert!(snap.graph.has_node_hot_codes());
    assert!(snap.graph.has_node_hot_scores());

    let snap_path = dir.join("temporal.rgraph");
    write_snapshot(&snap, &snap_path).expect("write snapshot");

    let tok = "0123456789abcdef_temporal_tok";
    let cfg = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        snap_path,
        vec![Client {
            name: "app".into(),
            token: tok.into(),
            admin: false,
            max_searches: Some(4),
            interactive: true,
            allowed_graphs: None,
        }],
    );
    let state = State::load(cfg).expect("load state");
    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let s2 = Arc::clone(&state);
    let server = tokio::spawn(async move {
        let _ = serve(s2, listener).await;
    });

    // 1. Predicate pushdown via minAmount filters out a1->a3 (50.0) while keeping p1->p2->a3 (900.0).
    let pred_resp = send_http(
        addr,
        "POST",
        "/paths/pair",
        Some(tok),
        Some(r#"{"source":"p1","target":"a3","direction":"outgoing","minAmount":400.0,"maxHops":4}"#),
    )
    .await;
    assert_eq!(pred_resp.status, 200, "pred pair failed: {}", pred_resp.body);
    let pred_json: Value = serde_json::from_str(&pred_resp.body).unwrap();
    assert_eq!(pred_json["found"], true);
    let pred_keys: Vec<&str> =
        pred_json["path"]["nodes"].as_array().unwrap().iter().map(|n| n["key"].as_str().unwrap()).collect();
    assert_eq!(pred_keys, vec!["p1", "p2", "a3"]);

    // 2. Hop template restricts stage 0 to OWNS->Account and stage 1 to WIRE->Account,
    // excluding p1->p2->a3 (p2 is Person). Combined with temporal.monotonic=true,
    // p1->a1->a3 (ts 200->150) is rejected and p1->a2->a3 (ts 100->140) wins!
    let temp_body = json!({
        "source": "p1",
        "target": "a3",
        "direction": "outgoing",
        "maxHops": 4,
        "temporal": { "monotonic": true, "minGap": 10, "maxGap": 50 },
        "hopTemplate": [
            { "edgeTypes": ["OWNS"], "targetLabels": ["Account"] },
            { "edgeTypes": ["WIRE"], "targetLabels": ["Account"] }
        ]
    })
    .to_string();
    let temp_resp = send_http(addr, "POST", "/paths/pair", Some(tok), Some(&temp_body)).await;
    assert_eq!(temp_resp.status, 200, "temporal pair failed: {}", temp_resp.body);
    let temp_json: Value = serde_json::from_str(&temp_resp.body).unwrap();
    assert_eq!(temp_json["found"], true, "{temp_json}");
    let temp_keys: Vec<&str> =
        temp_json["path"]["nodes"].as_array().unwrap().iter().map(|n| n["key"].as_str().unwrap()).collect();
    assert_eq!(temp_keys, vec!["p1", "a2", "a3"]);

    // 3. Yen's k-shortest with hopTemplate (no monotonic constraint) returns both a1 and a2 paths ordered by cost.
    let yens_body = json!({
        "source": "p1",
        "target": "a3",
        "k": 5,
        "direction": "outgoing",
        "maxHops": 4,
        "hopTemplate": [
            { "edgeTypes": ["OWNS"], "targetLabels": ["Account"] },
            { "edgeTypes": ["WIRE"], "targetLabels": ["Account"] }
        ]
    })
    .to_string();
    let yens_resp = send_http(addr, "POST", "/paths/yens", Some(tok), Some(&yens_body)).await;
    assert_eq!(yens_resp.status, 200, "temporal yens failed: {}", yens_resp.body);
    let yens_json: Value = serde_json::from_str(&yens_resp.body).unwrap();
    let paths = yens_json["paths"].as_array().unwrap();
    assert_eq!(paths.len(), 2, "{yens_json}");
    assert_eq!(paths[0]["nodes"][1]["key"], "a1");
    assert_eq!(paths[1]["nodes"][1]["key"], "a2");

    // 3b. Empty hopTemplate: [] must be treated identically to omitted hopTemplate (never spurious 400).
    let empty_tpl_pair = send_http(
        addr,
        "POST",
        "/paths/pair",
        Some(tok),
        Some(r#"{"source":"p1","target":"a3","direction":"outgoing","temporal":{"monotonic":true},"hopTemplate":[]}"#),
    )
    .await;
    assert_eq!(empty_tpl_pair.status, 200, "empty hopTemplate pair failed: {}", empty_tpl_pair.body);
    let empty_tpl_yens = send_http(
        addr,
        "POST",
        "/paths/yens",
        Some(tok),
        Some(r#"{"source":"p1","target":"a3","k":3,"direction":"outgoing","hopTemplate":[]}"#),
    )
    .await;
    assert_eq!(empty_tpl_yens.status, 200, "empty hopTemplate yens failed: {}", empty_tpl_yens.body);

    // 4. Validation errors return 400.
    let bad_ts = send_http(
        addr,
        "POST",
        "/paths/pair",
        Some(tok),
        Some(r#"{"source":"p1","target":"a3","minTs":500,"maxTs":100}"#),
    )
    .await;
    assert_eq!(bad_ts.status, 400, "minTs > maxTs must return 400: {}", bad_ts.body);

    let bad_gap = send_http(
        addr,
        "POST",
        "/paths/pair",
        Some(tok),
        Some(r#"{"source":"p1","target":"a3","temporal":{"monotonic":true,"minGap":50,"maxGap":10}}"#),
    )
    .await;
    assert_eq!(bad_gap.status, 400, "minGap > maxGap must return 400: {}", bad_gap.body);

    // 5. OpenAPI 3.1 exposes temporal, hopTemplate, and predicate fields.
    let oa = send_http(addr, "GET", "/openapi.json", None, None).await;
    assert_eq!(oa.status, 200);
    let spec: Value = serde_json::from_str(&oa.body).unwrap();
    assert!(spec["components"]["schemas"]["TemporalRequest"].is_object());
    assert!(spec["components"]["schemas"]["HopStageRequest"].is_object());
    assert!(spec["components"]["schemas"]["PairRequest"]["properties"]["minTs"].is_object());
    assert!(spec["components"]["schemas"]["PairRequest"]["properties"]["temporal"].is_object());
    assert!(spec["components"]["schemas"]["PairRequest"]["properties"]["hopTemplate"].is_object());

    server.abort();
    drop(state);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn http_delta_overlay_cdc_endpoints_and_reload_clear() {
    let dir = std::env::temp_dir().join(format!("rgraph_http_delta_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    let nodes_csv = dir.join("nodes.csv");
    fs::write(
        &nodes_csv,
        "id,label,country\n\
         a0,Account,US\n\
         a1,Account,US\n\
         b0,Account,UK\n\
         b1,Account,UK\n",
    )
    .unwrap();
    let edges_csv = dir.join("edges.csv");
    fs::write(
        &edges_csv,
        "src,dst,type,weight,timestamp,amount\n\
         a0,a1,WIRE,1.0,100,800.0\n\
         b0,b1,WIRE,1.0,300,800.0\n",
    )
    .unwrap();

    let snap =
        rgraph_core::ingest::import_csv(&nodes_csv, &edges_csv, None, &rgraph_core::ingest::CsvImportConfig::default())
            .expect("import csv");
    let snap_path = dir.join("base.rgraph");
    write_snapshot(&snap, &snap_path).expect("write snapshot");

    let app_tok = "0123456789abcdef_delta_app";
    let admin_tok = "0123456789abcdef_delta_adm";
    let mut cfg = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        snap_path,
        vec![
            Client {
                name: "app".into(),
                token: app_tok.into(),
                admin: false,
                max_searches: Some(4),
                interactive: true,
                allowed_graphs: None,
            },
            Client {
                name: "ops".into(),
                token: admin_tok.into(),
                admin: true,
                max_searches: Some(4),
                interactive: true,
                allowed_graphs: None,
            },
        ],
    );
    cfg.snapshot_dir = dir.clone();

    let state = State::load(cfg).expect("load state");
    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let s2 = Arc::clone(&state);
    let server = tokio::spawn(async move {
        let _ = serve(s2, listener).await;
    });

    // 1. Non-admin rejected with 403 on all /admin/delta methods.
    assert_eq!(send_http(addr, "GET", "/admin/delta", Some(app_tok), None).await.status, 403);
    assert_eq!(send_http(addr, "POST", "/admin/delta", Some(app_tok), Some("{}")).await.status, 403);
    assert_eq!(send_http(addr, "DELETE", "/admin/delta", Some(app_tok), None).await.status, 403);

    // 2. Initial state: empty delta, disconnected {a0,a1} and {b0,b1}, components cache populated with 2.
    let init_delta = send_http(addr, "GET", "/admin/delta", Some(admin_tok), None).await;
    assert_eq!(init_delta.status, 200);
    let init_json: Value = serde_json::from_str(&init_delta.body).unwrap();
    assert_eq!(init_json["addedEdges"], 0);
    assert_eq!(init_json["deletedEdges"], 0);
    assert_eq!(init_json["patchedNodes"], 0);

    let pair_before = send_http(
        addr,
        "POST",
        "/paths/pair",
        Some(app_tok),
        Some(r#"{"source":"a0","target":"b1","direction":"outgoing","maxHops":5}"#),
    )
    .await;
    assert_eq!(pair_before.status, 200);
    assert_eq!(serde_json::from_str::<Value>(&pair_before.body).unwrap()["found"], false);

    let comp_before = send_http(addr, "GET", "/components?top=5", Some(app_tok), None).await;
    assert_eq!(comp_before.status, 200);
    assert_eq!(serde_json::from_str::<Value>(&comp_before.body).unwrap()["componentCount"], 2);

    // 3. Add bridge edge a1 -> b0 via POST /admin/delta -> pair & components immediately see it!
    let add_bridge = json!({
        "addEdges": [
            { "from": "a1", "to": "b0", "type": "WIRE", "weight": 0.5, "timestamp": 200, "amount": 1000.0 }
        ]
    })
    .to_string();
    let apply1 = send_http(addr, "POST", "/admin/delta", Some(admin_tok), Some(&add_bridge)).await;
    assert_eq!(apply1.status, 200, "apply1 failed: {}", apply1.body);
    let stats1: Value = serde_json::from_str(&apply1.body).unwrap();
    assert_eq!(stats1["addedEdges"], 1);
    assert!(stats1["revision"].as_u64().unwrap() >= 1);

    let pair_bridged = send_http(
        addr,
        "POST",
        "/paths/pair",
        Some(app_tok),
        Some(
            r#"{"source":"a0","target":"b1","direction":"outgoing","maxHops":5,"minAmount":500.0,"includeAttrs":true}"#,
        ),
    )
    .await;
    assert_eq!(pair_bridged.status, 200);
    let pb_json: Value = serde_json::from_str(&pair_bridged.body).unwrap();
    assert_eq!(pb_json["found"], true, "{pb_json}");
    let keys: Vec<&str> =
        pb_json["path"]["nodes"].as_array().unwrap().iter().map(|n| n["key"].as_str().unwrap()).collect();
    assert_eq!(keys, vec!["a0", "a1", "b0", "b1"]);
    // Delta edge a1->b0 must hydrate its timestamp & amount when includeAttrs=true!
    let bridge_edge = &pb_json["path"]["edges"][1];
    assert_eq!(bridge_edge["attrs"]["timestamp"], 200, "delta edge timestamp not hydrated: {bridge_edge}");
    assert_eq!(bridge_edge["attrs"]["amount"], 1000.0, "delta edge amount not hydrated: {bridge_edge}");

    // Predicate pushdown filters out delta bridge when minAmount=1500.0 (> 1000.0).
    let pair_filtered = send_http(
        addr,
        "POST",
        "/paths/pair",
        Some(app_tok),
        Some(r#"{"source":"a0","target":"b1","direction":"outgoing","maxHops":5,"minAmount":1500.0}"#),
    )
    .await;
    assert_eq!(pair_filtered.status, 200);
    assert_eq!(serde_json::from_str::<Value>(&pair_filtered.body).unwrap()["found"], false);

    // /components cache was invalidated automatically -> now 1 connected component!
    let comp_bridged = send_http(addr, "GET", "/components?top=5", Some(app_tok), None).await;
    assert_eq!(comp_bridged.status, 200);
    assert_eq!(serde_json::from_str::<Value>(&comp_bridged.body).unwrap()["componentCount"], 1);

    // 4. Tombstone base edge a0 -> a1 AND patch node attrs on a0.
    let del_and_patch = json!({
        "deleteEdges": [
            { "from": "a0", "to": "a1", "type": "WIRE" }
        ],
        "patchNodeAttrs": [
            { "node": "a0", "attrs": { "status": "sanctioned", "risk_tier": 5 } }
        ]
    })
    .to_string();
    let apply2 = send_http(addr, "POST", "/admin/delta", Some(admin_tok), Some(&del_and_patch)).await;
    assert_eq!(apply2.status, 200, "apply2 failed: {}", apply2.body);
    let stats2: Value = serde_json::from_str(&apply2.body).unwrap();
    assert_eq!(stats2["deletedEdges"], 1);
    assert_eq!(stats2["patchedNodes"], 1);

    let pair_lost = send_http(
        addr,
        "POST",
        "/paths/pair",
        Some(app_tok),
        Some(r#"{"source":"a0","target":"b1","direction":"outgoing","maxHops":5}"#),
    )
    .await;
    assert_eq!(pair_lost.status, 200);
    assert_eq!(serde_json::from_str::<Value>(&pair_lost.body).unwrap()["found"], false);

    // /nodes/{ref}?includeAttrs=true overlays patch on top of base snapshot attrs.
    let node_resp = send_http(addr, "GET", "/nodes/a0?includeAttrs=true", Some(app_tok), None).await;
    assert_eq!(node_resp.status, 200, "node_get failed: {}", node_resp.body);
    let nj: Value = serde_json::from_str(&node_resp.body).unwrap();
    assert_eq!(nj["attrs"]["country"], "US");
    assert_eq!(nj["attrs"]["status"], "sanctioned");
    assert_eq!(nj["attrs"]["risk_tier"], 5);

    // 5. Transactional atomicity: bad node ref rolls back entire batch.
    let bad_batch = json!({
        "addEdges": [
            { "from": "b1", "to": "a0", "type": "WIRE" },
            { "from": "does-not-exist", "to": "a0", "type": "WIRE" }
        ]
    })
    .to_string();
    let bad_resp = send_http(addr, "POST", "/admin/delta", Some(admin_tok), Some(&bad_batch)).await;
    assert_eq!(bad_resp.status, 404);
    let after_bad: Value =
        serde_json::from_str(&send_http(addr, "GET", "/admin/delta", Some(admin_tok), None).await.body).unwrap();
    assert_eq!(after_bad["addedEdges"], 1, "failed batch must not partially mutate delta");

    // 6. DELETE /admin/delta clears delta completely and strictly bumps monotonic revision.
    let before_clear: Value =
        serde_json::from_str(&send_http(addr, "GET", "/admin/delta", Some(admin_tok), None).await.body).unwrap();
    let cleared = send_http(addr, "DELETE", "/admin/delta", Some(admin_tok), None).await;
    assert_eq!(cleared.status, 200);
    let cj: Value = serde_json::from_str(&cleared.body).unwrap();
    assert_eq!(cj["addedEdges"], 0);
    assert_eq!(cj["deletedEdges"], 0);
    assert_eq!(cj["patchedNodes"], 0);
    assert!(
        cj["revision"].as_u64().unwrap() > before_clear["revision"].as_u64().unwrap(),
        "clear_delta must strictly advance revision: before={before_clear}, after={cj}"
    );

    let node_restored = send_http(addr, "GET", "/nodes/a0?includeAttrs=true", Some(app_tok), None).await;
    assert!(serde_json::from_str::<Value>(&node_restored.body).unwrap()["attrs"]["status"].is_null());

    // 7. Re-apply delta, then POST /admin/reload -> verify reload clears delta automatically!
    assert_eq!(send_http(addr, "POST", "/admin/delta", Some(admin_tok), Some(&add_bridge)).await.status, 200);
    let rel = send_http(addr, "POST", "/admin/reload", Some(admin_tok), Some("{}")).await;
    assert_eq!(rel.status, 200, "reload failed: {}", rel.body);
    let after_rel: Value =
        serde_json::from_str(&send_http(addr, "GET", "/admin/delta", Some(admin_tok), None).await.body).unwrap();
    assert_eq!(after_rel["addedEdges"], 0, "reload must clear active delta overlay");
    assert_eq!(after_rel["deletedEdges"], 0);
    assert_eq!(after_rel["patchedNodes"], 0);

    // 8. OpenAPI documents /admin/delta (get/post/delete) cleanly.
    let oa: Value = serde_json::from_str(&send_http(addr, "GET", "/openapi.json", None, None).await.body).unwrap();
    assert!(oa["paths"]["/admin/delta"]["get"].is_object());
    assert!(oa["paths"]["/admin/delta"]["post"].is_object());
    assert!(oa["paths"]["/admin/delta"]["delete"].is_object());
    assert!(oa["paths"]["TemporalRequest"].is_null(), "schema must not leak into paths");
    assert!(oa["components"]["schemas"]["DeltaApplyRequest"].is_object());
    assert!(oa["components"]["schemas"]["DeltaStatsOut"].is_object());

    // 9. Contradictory temporal {monotonic:true, maxGap:-10} is rejected with 400.
    let bad_temp = send_http(
        addr,
        "POST",
        "/paths/pair",
        Some(app_tok),
        Some(r#"{"source":"a0","target":"a1","temporal":{"monotonic":true,"maxGap":-10}}"#),
    )
    .await;
    assert_eq!(bad_temp.status, 400, "contradictory temporal bounds must return 400: {}", bad_temp.body);

    // 10. Empty POST /admin/delta {} is a no-op (does not bump revision).
    let before_noop: Value =
        serde_json::from_str(&send_http(addr, "GET", "/admin/delta", Some(admin_tok), None).await.body).unwrap();
    let noop = send_http(addr, "POST", "/admin/delta", Some(admin_tok), Some("{}")).await;
    assert_eq!(noop.status, 200);
    let after_noop: Value = serde_json::from_str(&noop.body).unwrap();
    assert_eq!(after_noop["revision"], before_noop["revision"]);

    // 11. Verify DeltaOverlay across ALL query endpoints (yens, shortest, pattern, expand, reach, meet, cycles, ppr, jobs/cross).
    let full_bridge = json!({
        "addEdges": [
            { "from": "a1", "to": "b0", "type": "WIRE", "weight": 0.5, "timestamp": 200, "amount": 1000.0 },
            { "from": "b1", "to": "a0", "type": "WIRE", "weight": 0.5, "timestamp": 400, "amount": 1000.0 }
        ],
        "patchNodeAttrs": [
            { "node": "b1", "attrs": { "tag": "delta-patched" } }
        ]
    })
    .to_string();
    assert_eq!(send_http(addr, "POST", "/admin/delta", Some(admin_tok), Some(&full_bridge)).await.status, 200);

    let yens_r = send_http(
        addr,
        "POST",
        "/paths/yens",
        Some(app_tok),
        Some(r#"{"source":"a0","target":"b1","k":3,"direction":"outgoing","maxHops":5,"includeAttrs":true}"#),
    )
    .await;
    assert_eq!(yens_r.status, 200, "{}", yens_r.body);
    let yj: Value = serde_json::from_str(&yens_r.body).unwrap();
    assert_eq!(yj["paths"].as_array().unwrap().len(), 1);
    assert_eq!(yj["paths"][0]["nodes"][3]["attrs"]["tag"], "delta-patched");

    for ep in ["/paths/shortest", "/paths/pattern"] {
        let r = send_http(
            addr,
            "POST",
            ep,
            Some(app_tok),
            Some(r#"{"source":"a0","target":"b1","direction":"outgoing","maxHops":5}"#),
        )
        .await;
        assert_eq!(r.status, 200, "{ep}: {}", r.body);
        assert_eq!(serde_json::from_str::<Value>(&r.body).unwrap()["paths"].as_array().unwrap().len(), 1);
    }

    let exp_r = send_http(
        addr,
        "POST",
        "/paths/expand",
        Some(app_tok),
        Some(r#"{"node":"a0","depth":3,"direction":"outgoing","includeAttrs":true}"#),
    )
    .await;
    assert_eq!(exp_r.status, 200);
    assert_eq!(serde_json::from_str::<Value>(&exp_r.body).unwrap()["nodes"].as_array().unwrap().len(), 4);

    let reach_r = send_http(
        addr,
        "POST",
        "/paths/reach",
        Some(app_tok),
        Some(r#"{"seed":"a0","maxHops":4,"direction":"outgoing"}"#),
    )
    .await;
    assert_eq!(reach_r.status, 200);
    assert_eq!(serde_json::from_str::<Value>(&reach_r.body).unwrap()["totalReached"], 3);

    let meet_r = send_http(
        addr,
        "POST",
        "/paths/meet",
        Some(app_tok),
        Some(r#"{"seeds":["a0","b0"],"maxHops":3,"direction":"outgoing"}"#),
    )
    .await;
    assert_eq!(meet_r.status, 200);
    assert_ne!(
        serde_json::from_str::<Value>(&meet_r.body).unwrap()["bridges"].as_array().unwrap(),
        &Vec::<Value>::new()
    );

    let cyc_r = send_http(
        addr,
        "POST",
        "/paths/cycles",
        Some(app_tok),
        Some(r#"{"seed":"a0","minHops":2,"maxHops":5,"direction":"outgoing"}"#),
    )
    .await;
    assert_eq!(cyc_r.status, 200, "{}", cyc_r.body);
    assert_eq!(serde_json::from_str::<Value>(&cyc_r.body).unwrap()["cycles"].as_array().unwrap().len(), 1);

    let ppr_r = send_http(
        addr,
        "POST",
        "/paths/ppr",
        Some(app_tok),
        Some(r#"{"seeds":["a0"],"direction":"outgoing","limit":10}"#),
    )
    .await;
    assert_eq!(ppr_r.status, 200);
    assert_eq!(serde_json::from_str::<Value>(&ppr_r.body).unwrap()["scores"].as_array().unwrap().len(), 4);

    // 12. Concurrent stress: hammer /admin/delta + /components + /paths/pair + /nodes/{ref} + /admin/reload!
    let mut handles = Vec::new();
    for worker in 0..4usize {
        let a_tok = admin_tok.to_string();
        let u_tok = app_tok.to_string();
        let bridge_body = add_bridge.clone();
        handles.push(tokio::spawn(async move {
            for iter in 0..12usize {
                match (worker + iter) % 5 {
                    0 => {
                        let r = send_http(addr, "POST", "/admin/delta", Some(&a_tok), Some(&bridge_body)).await;
                        assert!(r.status == 200 || r.status == 409, "delta apply status {}: {}", r.status, r.body);
                    }
                    1 => {
                        let r = send_http(addr, "GET", "/components?top=5", Some(&u_tok), None).await;
                        assert_eq!(r.status, 200, "components status {}: {}", r.status, r.body);
                        let c = serde_json::from_str::<Value>(&r.body).unwrap()["componentCount"].as_u64().unwrap();
                        assert!(c == 1 || c == 2, "unexpected componentCount {c}");
                    }
                    2 => {
                        let r = send_http(
                            addr,
                            "POST",
                            "/paths/pair",
                            Some(&u_tok),
                            Some(r#"{"source":"a0","target":"b1","direction":"outgoing","maxHops":5}"#),
                        )
                        .await;
                        assert_eq!(r.status, 200, "pair status {}: {}", r.status, r.body);
                    }
                    3 => {
                        let r = send_http(addr, "DELETE", "/admin/delta", Some(&a_tok), None).await;
                        assert_eq!(r.status, 200, "delta delete status {}: {}", r.status, r.body);
                    }
                    _ => {
                        let r = send_http(addr, "POST", "/admin/reload", Some(&a_tok), Some("{}")).await;
                        assert!(r.status == 200 || r.status == 409, "reload status {}: {}", r.status, r.body);
                    }
                }
            }
        }));
    }
    for h in handles {
        h.await.expect("stress worker panicked");
    }

    // After settling with DELETE /admin/delta, /components must report 2 (never stale!).
    assert_eq!(send_http(addr, "DELETE", "/admin/delta", Some(admin_tok), None).await.status, 200);
    let comp_settled = send_http(addr, "GET", "/components?top=5", Some(app_tok), None).await;
    assert_eq!(comp_settled.status, 200);
    assert_eq!(serde_json::from_str::<Value>(&comp_settled.body).unwrap()["componentCount"], 2);

    server.abort();
    drop(state);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn multi_graph_routing_acls_isolation_and_hot_quotas() {
    use rgraph_core::ingest::{CsvImportConfig, import_csv};

    let dir = std::env::temp_dir().join(format!("rgraph_multigraph_test_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    // Dataset "alpha" (default): 2 nodes with edge a0 -> a1.
    let a_nodes = dir.join("a_nodes.csv");
    let a_edges = dir.join("a_edges.csv");
    fs::write(&a_nodes, "id,label,name\na0,Entity,Alpha Zero\na1,Entity,Alpha One\n").unwrap();
    fs::write(&a_edges, "src,dst,type,weight\na0,a1,OWNS,1.0\n").unwrap();
    let cfg_a = CsvImportConfig { dataset: "alpha-ds".into(), ..CsvImportConfig::default() };
    let snap_a = import_csv(&a_nodes, &a_edges, None, &cfg_a).expect("import alpha");
    let path_a = dir.join("alpha.rgraph");
    write_snapshot(&snap_a, &path_a).unwrap();

    // Dataset "beta" v1: 3 nodes b0 -> b1 and isolated b2.
    let b1_nodes = dir.join("b1_nodes.csv");
    let b1_edges = dir.join("b1_edges.csv");
    fs::write(&b1_nodes, "id,label,name\nb0,Company,Beta Zero\nb1,Company,Beta One\nb2,Company,Beta Two\n").unwrap();
    fs::write(&b1_edges, "src,dst,type,weight\nb0,b1,PAYS,1.0\n").unwrap();
    let cfg_b1 = CsvImportConfig { dataset: "beta-v1".into(), ..CsvImportConfig::default() };
    let snap_b1 = import_csv(&b1_nodes, &b1_edges, None, &cfg_b1).expect("import beta v1");
    let path_b1 = dir.join("beta-v1.rgraph");
    write_snapshot(&snap_b1, &path_b1).unwrap();

    // Dataset "beta" v2: 4 nodes with b0 -> b1 -> b2 and b3.
    let b2_nodes = dir.join("b2_nodes.csv");
    let b2_edges = dir.join("b2_edges.csv");
    fs::write(
        &b2_nodes,
        "id,label,name\nb0,Company,Beta Zero\nb1,Company,Beta One\nb2,Company,Beta Two\nb3,Company,Beta Three\n",
    )
    .unwrap();
    fs::write(&b2_edges, "src,dst,type,weight\nb0,b1,PAYS,1.0\nb1,b2,PAYS,1.0\n").unwrap();
    let cfg_b2 = CsvImportConfig { dataset: "beta-v2".into(), ..CsvImportConfig::default() };
    let snap_b2 = import_csv(&b2_nodes, &b2_edges, None, &cfg_b2).expect("import beta v2");
    let path_b2 = dir.join("beta-v2.rgraph");
    write_snapshot(&snap_b2, &path_b2).unwrap();

    // Larger snapshot to verify per-dataset `max_hot_bytes` / `max_hot_mb` enforcement.
    let big_snap = generate_synthetic(&SynthConfig {
        node_count: 5000,
        avg_degree: 8.0,
        hub_count: 1,
        seed: 77,
        include_attrs: false,
        dataset: "too-big".into(),
        schema: None,
    });
    let big_path = dir.join("too-big.rgraph");
    write_snapshot(&big_snap, &big_path).unwrap();
    let beta_quota = (snap_b2.hot_bytes() as u64).saturating_add(4096);
    assert!(
        (big_snap.hot_bytes() as u64) > beta_quota,
        "big_snap ({}) must exceed beta_quota ({})",
        big_snap.hot_bytes(),
        beta_quota
    );

    // 1. Startup per-dataset `max_hot_bytes` rejection.
    let mut over_cfg = Config::new("127.0.0.1:0".parse().unwrap(), big_path.clone(), Vec::new());
    over_cfg.allow_anonymous = true;
    over_cfg.max_hot_bytes = Some(beta_quota);
    let startup_err = State::load(over_cfg).expect_err("oversized dataset must fail startup quota");
    assert_eq!(startup_err.kind(), std::io::ErrorKind::OutOfMemory);

    let alpha_tok = "0123456789abcdef_alpha_tok";
    let alpha_admin_tok = "0123456789abcdef_alpha_adm";
    let beta_tok = "0123456789abcdef_beta_tok_";
    let admin_tok = "0123456789abcdef_admin_all";

    let mut cfg = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        path_a.clone(),
        vec![
            Client {
                name: "alpha_client".into(),
                token: alpha_tok.into(),
                admin: false,
                max_searches: Some(4),
                interactive: true,
                allowed_graphs: Some(vec!["alpha".into()]),
            },
            Client {
                name: "alpha_admin".into(),
                token: alpha_admin_tok.into(),
                admin: true,
                max_searches: Some(4),
                interactive: true,
                allowed_graphs: Some(vec!["alpha".into()]),
            },
            Client {
                name: "beta_client".into(),
                token: beta_tok.into(),
                admin: false,
                max_searches: Some(4),
                interactive: true,
                allowed_graphs: Some(vec!["beta".into()]),
            },
            Client {
                name: "ops".into(),
                token: admin_tok.into(),
                admin: true,
                max_searches: Some(4),
                interactive: true,
                allowed_graphs: None,
            },
        ],
    );
    cfg.default_graph = "alpha".into();
    cfg.snapshot_dir = dir.clone();
    let mut gc_a = GraphConfig::new("alpha", path_a.clone());
    gc_a.snapshot_dir = dir.clone();
    let mut gc_b = GraphConfig::new("beta", path_b1.clone());
    gc_b.snapshot_dir = dir.clone();
    gc_b.max_hot_bytes = Some(beta_quota);
    cfg.graphs.insert("alpha".into(), gc_a);
    cfg.graphs.insert("beta".into(), gc_b);

    let state = State::load(cfg).expect("load multi-graph state");
    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let s2 = Arc::clone(&state);
    let server = tokio::spawn(async move {
        let _ = serve(s2, listener).await;
    });

    // 2. GET /v1/graphs catalog filtered by per-client ACL.
    let cat_all = send_http(addr, "GET", "/v1/graphs", Some(admin_tok), None).await;
    assert_eq!(cat_all.status, 200, "{}", cat_all.body);
    let cat_all_j: Value = serde_json::from_str(&cat_all.body).unwrap();
    assert_eq!(cat_all_j["defaultGraph"], "alpha");
    assert_eq!(cat_all_j["graphs"].as_array().unwrap().len(), 2);

    let cat_alpha = send_http(addr, "GET", "/v1/graphs", Some(alpha_tok), None).await;
    assert_eq!(cat_alpha.status, 200);
    let cat_alpha_j: Value = serde_json::from_str(&cat_alpha.body).unwrap();
    let alpha_names: Vec<&str> =
        cat_alpha_j["graphs"].as_array().unwrap().iter().map(|g| g["name"].as_str().unwrap()).collect();
    assert_eq!(alpha_names, vec!["alpha"]);

    let cat_beta = send_http(addr, "GET", "/v1/graphs", Some(beta_tok), None).await;
    assert_eq!(cat_beta.status, 200);
    let cat_beta_j: Value = serde_json::from_str(&cat_beta.body).unwrap();
    let beta_names: Vec<&str> =
        cat_beta_j["graphs"].as_array().unwrap().iter().map(|g| g["name"].as_str().unwrap()).collect();
    assert_eq!(beta_names, vec!["beta"]);

    // 3. ACL enforcement: 200 on authorized dataset, 403 on unauthorized dataset (and root for beta_client),
    //    404 on unknown dataset for unrestricted client.
    assert_eq!(send_http(addr, "GET", "/v1/graphs/alpha/schema", Some(alpha_tok), None).await.status, 200);
    assert_eq!(send_http(addr, "GET", "/schema", Some(alpha_tok), None).await.status, 200);
    assert_eq!(send_http(addr, "GET", "/v1/graphs/beta/schema", Some(alpha_tok), None).await.status, 403);
    assert_eq!(send_http(addr, "GET", "/v1/graphs/beta/schema", Some(beta_tok), None).await.status, 200);
    assert_eq!(send_http(addr, "GET", "/v1/graphs/alpha/schema", Some(beta_tok), None).await.status, 403);
    assert_eq!(send_http(addr, "GET", "/schema", Some(beta_tok), None).await.status, 403);
    assert_eq!(send_http(addr, "GET", "/v1/graphs/nonexistent/schema", Some(admin_tok), None).await.status, 404);

    // 4. Multi-dataset query routing serves distinct schemas & graphs.
    let sch_a: Value =
        serde_json::from_str(&send_http(addr, "GET", "/v1/graphs/alpha/schema", Some(admin_tok), None).await.body)
            .unwrap();
    let sch_b: Value =
        serde_json::from_str(&send_http(addr, "GET", "/v1/graphs/beta/schema", Some(admin_tok), None).await.body)
            .unwrap();
    assert_eq!(sch_a["labels"][0]["name"], "Entity");
    assert_eq!(sch_b["labels"][0]["name"], "Company");

    let pair_a = send_http(
        addr,
        "POST",
        "/v1/graphs/alpha/paths/pair",
        Some(alpha_tok),
        Some(r#"{"source":"a0","target":"a1","direction":"outgoing"}"#),
    )
    .await;
    assert_eq!(pair_a.status, 200, "{}", pair_a.body);
    assert_eq!(serde_json::from_str::<Value>(&pair_a.body).unwrap()["found"], true);

    let pair_b_before = send_http(
        addr,
        "POST",
        "/v1/graphs/beta/paths/pair",
        Some(beta_tok),
        Some(r#"{"source":"b0","target":"b2","direction":"outgoing"}"#),
    )
    .await;
    assert_eq!(pair_b_before.status, 200);
    assert_eq!(serde_json::from_str::<Value>(&pair_b_before.body).unwrap()["found"], false);

    // 5. Per-dataset DeltaOverlay isolation.
    let delta_b = send_http(
        addr,
        "POST",
        "/v1/graphs/beta/admin/delta",
        Some(admin_tok),
        Some(r#"{"addEdges":[{"from":"b1","to":"b2","type":"PAYS"}]}"#),
    )
    .await;
    assert_eq!(delta_b.status, 200, "{}", delta_b.body);
    assert_eq!(serde_json::from_str::<Value>(&delta_b.body).unwrap()["addedEdges"], 1);

    // Alpha's delta remains empty.
    let delta_a = send_http(addr, "GET", "/v1/graphs/alpha/admin/delta", Some(admin_tok), None).await;
    assert_eq!(delta_a.status, 200);
    assert_eq!(serde_json::from_str::<Value>(&delta_a.body).unwrap()["addedEdges"], 0);

    // Beta now connects b0 -> b2 via delta edge.
    let pair_b_delta = send_http(
        addr,
        "POST",
        "/v1/graphs/beta/paths/pair",
        Some(beta_tok),
        Some(r#"{"source":"b0","target":"b2","direction":"outgoing"}"#),
    )
    .await;
    assert_eq!(pair_b_delta.status, 200);
    assert_eq!(serde_json::from_str::<Value>(&pair_b_delta.body).unwrap()["found"], true);

    // 6. Per-dataset `max_hot_bytes` enforcement on reload -> 507 out_of_memory (and live beta stays intact!).
    let reload_big =
        send_http(addr, "POST", "/v1/graphs/beta/admin/reload", Some(admin_tok), Some(r#"{"path":"too-big.rgraph"}"#))
            .await;
    assert_eq!(reload_big.status, 507, "oversized reload must return 507: {}", reload_big.body);

    // 7. Per-dataset reload of beta to v2 succeeds, resets beta's delta, leaves alpha untouched!
    let reload_b2 = send_http(
        addr,
        "POST",
        "/v1/graphs/beta/admin/reload",
        Some(admin_tok),
        Some(r#"{"path":"beta-v2.rgraph","verifyChecksums":true}"#),
    )
    .await;
    assert_eq!(reload_b2.status, 200, "{}", reload_b2.body);
    let reload_b2_j: Value = serde_json::from_str(&reload_b2.body).unwrap();
    assert_eq!(reload_b2_j["dataset"], "beta-v2");
    assert_eq!(reload_b2_j["nodeCount"], 4);

    // Beta delta cleared by reload, while beta-v2 natively has b0->b1->b2.
    let delta_b_after = send_http(addr, "GET", "/v1/graphs/beta/admin/delta", Some(admin_tok), None).await;
    assert_eq!(serde_json::from_str::<Value>(&delta_b_after.body).unwrap()["addedEdges"], 0);
    let node_b3 = send_http(addr, "GET", "/v1/graphs/beta/nodes/b3", Some(beta_tok), None).await;
    assert_eq!(node_b3.status, 200, "{}", node_b3.body);
    // Alpha is untouched (still 2 nodes, no b3).
    assert_eq!(send_http(addr, "GET", "/v1/graphs/alpha/nodes/b3", Some(alpha_tok), None).await.status, 404);

    // 8. Per-dataset async cross-product job (`POST /v1/graphs/beta/jobs/cross`).
    let cross_b = send_http(
        addr,
        "POST",
        "/v1/graphs/beta/jobs/cross",
        Some(beta_tok),
        Some(r#"{"left":["b0"],"right":["b2"],"direction":"outgoing"}"#),
    )
    .await;
    assert_eq!(cross_b.status, 202, "{}", cross_b.body);
    let job_j: Value = serde_json::from_str(&cross_b.body).unwrap();
    assert_eq!(job_j["dataset"], "beta");
    let job_id = job_j["id"].as_str().unwrap().to_string();
    let mut completed = false;
    for _ in 0..50 {
        let poll = send_http(addr, "GET", &format!("/jobs/{job_id}"), Some(beta_tok), None).await;
        assert_eq!(poll.status, 200);
        let pj: Value = serde_json::from_str(&poll.body).unwrap();
        if pj["status"] == "completed" {
            assert_eq!(pj["matches"].as_array().unwrap().len(), 1);
            completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(completed, "beta cross job did not complete");

    // 8b. /jobs ACL enforcement: alpha_admin (admin=true, allowed_graphs=["alpha"]) MUST NOT see,
    //     read, or delete beta's job!
    let alpha_list = send_http(addr, "GET", "/jobs", Some(alpha_admin_tok), None).await;
    assert_eq!(alpha_list.status, 200);
    let alpha_jobs: Value = serde_json::from_str(&alpha_list.body).unwrap();
    assert!(
        alpha_jobs.as_array().unwrap().iter().all(|j| j["id"] != job_id),
        "alpha_admin must not see beta job in GET /jobs: {alpha_jobs}"
    );
    assert_eq!(
        send_http(addr, "GET", &format!("/jobs/{job_id}"), Some(alpha_admin_tok), None).await.status,
        403,
        "alpha_admin must get 403 on GET /jobs/{{beta_job}}"
    );
    assert_eq!(
        send_http(addr, "DELETE", &format!("/jobs/{job_id}"), Some(alpha_admin_tok), None).await.status,
        403,
        "alpha_admin must get 403 on DELETE /jobs/{{beta_job}}"
    );
    // Unrestricted admin still sees & can read beta's job.
    assert_eq!(send_http(addr, "GET", &format!("/jobs/{job_id}"), Some(admin_tok), None).await.status, 200);

    // 9. OpenAPI & Explorer UI checks.
    let spec: Value = serde_json::from_str(&send_http(addr, "GET", "/openapi.json", None, None).await.body).unwrap();
    assert!(spec["paths"]["/v1/graphs"].is_object());
    assert!(spec["paths"]["/v1/graphs/{dataset}/paths/pair"].is_object());
    assert!(spec["components"]["schemas"]["JobSummaryOut"]["properties"]["dataset"].is_object());
    assert!(spec["components"]["schemas"]["JobRecord"]["properties"]["dataset"].is_object());
    let ui = send_http(addr, "GET", "/", None, None).await;
    assert_eq!(ui.status, 200);
    assert!(ui.body.contains("datasetSel") && ui.body.contains("/v1/graphs"));
    assert!(ui.body.contains("isServerDefaultDataset"));

    server.abort();
    drop(state);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn delta_tombstone_does_not_resurrect_base_edge_attrs_and_readers_stay_unblocked() {
    use rgraph_core::attrs::{AttrValue, EdgeAttrsBuilder, NodeAttrs};
    use rgraph_core::delta::{DeltaEdge, DeltaOverlay};
    use rgraph_core::graph::build_csr;
    use rgraph_core::search::{Hop, Path};
    use rgraph_core::{Provenance, Schema, Snapshot};
    use rgraph_service::dto::PathOut;

    let mut schema = Schema::new(0.0);
    let lbl = schema.add_label("Account", false).unwrap();
    let wire = schema.add_edge_type("WIRE", 1.0, true).unwrap();
    let g = build_csr(&schema, 2, vec![lbl, lbl], &[(0, 1, wire, Some(1.0))], None);
    let mut ea = EdgeAttrsBuilder::new();
    ea.push(0, 1, wire, "memo", &AttrValue::from("old-base-secret"));
    ea.push(0, 1, wire, "timestamp", &AttrValue::Int(111));
    let snap = Snapshot::from_parts(
        schema,
        Provenance { node_count: 2, edge_count: 1, created_at: 1_700_000_000, dataset: "tomb".into() },
        g,
        NodeAttrs::default(),
        ea.finish(),
        &["n0".into(), "n1".into()],
        &["N0".into(), "N1".into()],
    );

    let mut delta = DeltaOverlay::new();
    delta.delete_edge(0, 1, wire).unwrap();
    delta.add_edge(DeltaEdge::new(0, 1, wire).with_timestamp(999).with_amount(42.5)).unwrap();

    let path =
        Path { nodes: vec![0, 1], hops: vec![Hop { from: 0, to: 1, edge_type: wire, forward: true }], cost: 1.0 };
    let out = PathOut::from_path_with_delta(&snap, Some(&delta), &path, true);
    let edge_attrs = out.edges[0].attrs.as_ref().expect("delta edge attrs hydrated");
    assert!(!edge_attrs.contains_key("memo"), "tombstoned base edge attr resurrected: {edge_attrs:?}");
    assert_eq!(edge_attrs.get("timestamp"), Some(&json!(999)));
    assert_eq!(edge_attrs.get("amount"), Some(&json!(42.5)));

    // Verify concurrent readers are NOT blocked while `update_delta` closure executes.
    let mut cfg = Config::new("127.0.0.1:0".parse().unwrap(), "tomb.rgraph".into(), Vec::new());
    cfg.allow_anonymous = true;
    let state = State::from_snapshot(cfg, snap, None).expect("state");
    let slot = Arc::clone(state.default_slot());
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let slot_writer = Arc::clone(&slot);
    let writer = std::thread::spawn(move || {
        slot_writer
            .update_delta(|_snap, d| -> Result<(), ()> {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                d.add_edge(DeltaEdge::new(1, 0, wire)).unwrap();
                Ok(())
            })
            .unwrap()
    });
    entered_rx.recv().unwrap();
    // While the writer is inside `update_delta`, a reader MUST complete immediately without blocking!
    let (loaded, cur_delta) = slot.loaded_with_delta();
    assert_eq!(loaded.snapshot.provenance.node_count, 2);
    assert!(cur_delta.is_empty());
    release_tx.send(()).unwrap();
    let delta_stats = writer.join().unwrap();
    assert_eq!(delta_stats.added_edges, 1);
    assert_eq!(slot.delta_stats().added_edges, 1);
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn profile_accelerator_parity_telemetry_delta_bypass_and_fallback() {
    use rgraph_core::schema::{Direction, Profile};
    use rgraph_service::MemoryPlan;

    let dir = std::env::temp_dir().join(format!("rgraph_accel_http_test_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    // Build a synthetic snapshot with both "default" and a named "custom_fast" profile.
    let mut snap = generate_synthetic(&SynthConfig {
        node_count: 140,
        avg_degree: 5.0,
        hub_count: 2,
        seed: 777,
        include_attrs: true,
        dataset: "accel-v1".into(),
        schema: None,
    });
    let first_et_mask = 1u64 << 0;
    let custom_prof = Profile {
        name: "custom_fast".to_string(),
        allowed_types: first_et_mask,
        direction: Direction::Undirected,
        hub_threshold: 50,
        max_hops: 6,
        default_cost_cap: 20.0,
        mass_limits: std::collections::BTreeMap::new(),
        exempt_endpoints: true,
    };
    snap.schema.add_profile(custom_prof).expect("add custom_fast profile");
    let first_et_name = snap.schema.edge_types[0].name.clone();
    let second_et_name = snap.schema.edge_types[1 % snap.schema.edge_types.len()].name.clone();
    let first_lbl_name = snap.schema.labels[0].name.clone();

    let snap_path = dir.join("accel-v1.rgraph");
    write_snapshot(&snap, &snap_path).expect("write accel-v1");

    // 1. Invalid profile name in accelerate_profiles must fail fast on State::load.
    let mut bad_cfg = Config::new("127.0.0.1:0".parse().unwrap(), snap_path.clone(), Vec::new());
    bad_cfg.allow_anonymous = true;
    bad_cfg.accelerate_profiles = vec!["nonexistent_profile".to_string()];
    let bad_err = State::load(bad_cfg).expect_err("unknown accelerated profile must fail fast");
    assert_eq!(bad_err.kind(), std::io::ErrorKind::InvalidInput);
    assert!(bad_err.to_string().contains("nonexistent_profile"), "err: {bad_err}");

    // 2. MemoryPlan accounts for accelerator_bytes and rejects when exceeding memory_limit.
    let plan = MemoryPlan::estimate_bytes(16 << 20, 140, 16, 2, 16 << 20).with_accelerator_bytes(256 << 20);
    let mem_err = plan.check(Some(300 << 20)).expect_err("accelerator bytes must trigger OutOfMemory");
    assert_eq!(mem_err.kind(), std::io::ErrorKind::OutOfMemory);
    assert!(mem_err.to_string().contains("accelerators="), "err: {mem_err}");

    // 3. Spin up two servers over the same snapshot: baseline (Tier 0) vs accelerated (Tier 2).
    let admin_tok = "0123456789abcdef_accel_adm";
    let make_clients = || {
        vec![Client {
            name: "ops".into(),
            token: admin_tok.into(),
            admin: true,
            max_searches: Some(8),
            interactive: true,
            allowed_graphs: None,
        }]
    };

    let mut base_cfg = Config::new("127.0.0.1:0".parse().unwrap(), snap_path.clone(), make_clients());
    base_cfg.allow_anonymous = true;
    base_cfg.snapshot_dir = dir.clone();
    base_cfg.audit = AuditSink::Discard;
    let base_state = State::load(base_cfg).expect("load baseline state");
    let base_listener = bind(&base_state).await.expect("bind base");
    let base_addr = base_listener.local_addr().unwrap();
    let base_srv = tokio::spawn({
        let s = Arc::clone(&base_state);
        async move {
            let _ = serve(s, base_listener).await;
        }
    });

    let mut accel_cfg = Config::new("127.0.0.1:0".parse().unwrap(), snap_path.clone(), make_clients());
    accel_cfg.allow_anonymous = true;
    accel_cfg.snapshot_dir = dir.clone();
    accel_cfg.accelerate_profiles = vec!["default".to_string(), "custom_fast".to_string()];
    accel_cfg.audit = AuditSink::Discard;
    let accel_state = State::load(accel_cfg).expect("load accelerated state");
    let accel_listener = bind(&accel_state).await.expect("bind accel");
    let accel_addr = accel_listener.local_addr().unwrap();
    let accel_srv = tokio::spawn({
        let s = Arc::clone(&accel_state);
        async move {
            let _ = serve(s, accel_listener).await;
        }
    });

    // 4. Verify /readyz, /v1/graphs, /metrics, and /openapi.json telemetry.
    let rz = send_http(accel_addr, "GET", "/readyz", None, None).await;
    assert_eq!(rz.status, 200);
    let rz_json: Value = serde_json::from_str(&rz.body).unwrap();
    assert_eq!(rz_json["snapshot"]["acceleratedProfiles"], json!(["custom_fast", "default"]));
    let accel_bytes = rz_json["snapshot"]["acceleratorBytes"].as_u64().expect("acceleratorBytes integer");
    assert!(accel_bytes > 0, "expected acceleratorBytes > 0, got {rz_json}");

    let graphs_resp = send_http(accel_addr, "GET", "/v1/graphs", None, None).await;
    assert_eq!(graphs_resp.status, 200);
    let graphs_json: Value = serde_json::from_str(&graphs_resp.body).unwrap();
    assert_eq!(graphs_json["graphs"][0]["snapshot"]["acceleratedProfiles"], json!(["custom_fast", "default"]));
    assert_eq!(graphs_json["graphs"][0]["snapshot"]["acceleratorBytes"].as_u64(), Some(accel_bytes));

    let metrics_resp = send_http(accel_addr, "GET", "/metrics", None, None).await;
    assert_eq!(metrics_resp.status, 200);
    let expected_gauge = format!("rgraph_accelerator_bytes {accel_bytes}");
    assert!(
        metrics_resp.body.contains(&expected_gauge),
        "expected '{expected_gauge}' in /metrics:\n{}",
        metrics_resp.body
    );

    let oa_resp = send_http(accel_addr, "GET", "/openapi.json", None, None).await;
    assert_eq!(oa_resp.status, 200);
    let oa_json: Value = serde_json::from_str(&oa_resp.body).unwrap();
    assert!(oa_json["components"]["schemas"]["SnapshotOut"]["properties"]["acceleratedProfiles"].is_object());
    assert!(oa_json["components"]["schemas"]["SnapshotOut"]["properties"]["acceleratorBytes"].is_object());

    // 4b. Verify accelerate_max_bytes = Some(0) cleanly disables accelerators (0 bytes) while keeping full query parity.
    let mut zero_budget_cfg = Config::new("127.0.0.1:0".parse().unwrap(), snap_path.clone(), make_clients());
    zero_budget_cfg.allow_anonymous = true;
    zero_budget_cfg.snapshot_dir = dir.clone();
    zero_budget_cfg.accelerate_profiles = vec!["default".to_string(), "custom_fast".to_string()];
    zero_budget_cfg.accelerate_max_bytes = Some(0);
    zero_budget_cfg.audit = AuditSink::Discard;
    let zero_state = State::load(zero_budget_cfg).expect("load zero-budget state");
    assert_eq!(zero_state.default_slot().loaded().accelerator_bytes, 0);
    assert!(zero_state.default_slot().loaded().accelerators.is_empty());

    // 4c. Verify a sub-footprint budget skips accelerators before allocating CSRs and never fails startup.
    let mut tiny_budget_cfg = Config::new("127.0.0.1:0".parse().unwrap(), snap_path.clone(), make_clients());
    tiny_budget_cfg.allow_anonymous = true;
    tiny_budget_cfg.snapshot_dir = dir.clone();
    tiny_budget_cfg.accelerate_profiles = vec!["default".to_string()];
    tiny_budget_cfg.accelerate_max_bytes = Some(64);
    tiny_budget_cfg.audit = AuditSink::Discard;
    let tiny_state = State::load(tiny_budget_cfg).expect("load tiny-budget state");
    assert_eq!(tiny_state.default_slot().loaded().accelerator_bytes, 0);
    assert!(tiny_state.default_slot().loaded().accelerators.is_empty());

    // 5. Bit-for-bit parity on POST /paths/pair across default + named profile (with and without attrs).
    let pair_cases = vec![
        json!({ "source": "#5", "target": "#25", "maxHops": 6, "costCap": 25.0, "includeAttrs": true }),
        json!({ "source": "#10", "target": "#60", "maxHops": 6, "costCap": 25.0, "includeAttrs": false }),
        json!({
            "source": "#5",
            "target": "#25",
            "profile": "custom_fast",
            "maxHops": 6,
            "costCap": 25.0,
            "includeAttrs": true
        }),
        json!({ "source": "#5", "target": "#5", "maxHops": 4, "costCap": 10.0 }),
    ];
    for req_body in &pair_cases {
        let body_str = req_body.to_string();
        let base_r = send_http(base_addr, "POST", "/paths/pair", None, Some(&body_str)).await;
        let accel_r = send_http(accel_addr, "POST", "/paths/pair", None, Some(&body_str)).await;
        assert_eq!(base_r.status, 200);
        assert_eq!(accel_r.status, 200);
        let bj: Value = serde_json::from_str(&base_r.body).unwrap();
        let aj: Value = serde_json::from_str(&accel_r.body).unwrap();
        assert_eq!(aj["found"], bj["found"], "found mismatch for {req_body}");
        assert_eq!(aj["path"], bj["path"], "path mismatch for {req_body}");
    }

    // 6. Bit-for-bit parity on MCP `shortest_path` tool.
    let mcp_req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "shortest_path",
            "arguments": {
                "source": "#5",
                "target": "#25",
                "maxHops": 6,
                "costCap": 25.0,
                "includeAttrs": true
            }
        }
    })
    .to_string();
    let mcp_base = send_http(base_addr, "POST", "/mcp", None, Some(&mcp_req)).await;
    let mcp_accel = send_http(accel_addr, "POST", "/mcp", None, Some(&mcp_req)).await;
    assert_eq!(mcp_base.status, 200);
    assert_eq!(mcp_accel.status, 200);
    let base_mcp_json: Value = serde_json::from_str(&mcp_base.body).unwrap();
    let accel_mcp_json: Value = serde_json::from_str(&mcp_accel.body).unwrap();
    assert_eq!(
        accel_mcp_json["result"]["structuredContent"]["found"],
        base_mcp_json["result"]["structuredContent"]["found"]
    );
    assert_eq!(
        accel_mcp_json["result"]["structuredContent"]["path"],
        base_mcp_json["result"]["structuredContent"]["path"]
    );

    // 7. Bit-for-bit parity on POST /jobs/cross.
    let cross_body = json!({
        "left": ["#5", "#6", "#7"],
        "right": ["#25", "#26", "#27"],
        "maxHops": 6,
        "costCap": 25.0,
        "includeAttrs": true
    })
    .to_string();
    let run_cross = |addr: SocketAddr, body: String| async move {
        let sub = send_http(addr, "POST", "/jobs/cross", None, Some(&body)).await;
        assert_eq!(sub.status, 202, "submit failed: {}", sub.body);
        let job_id = serde_json::from_str::<Value>(&sub.body).unwrap()["id"].as_str().unwrap().to_string();
        for _ in 0..100 {
            let poll = send_http(addr, "GET", &format!("/jobs/{job_id}"), None, None).await;
            assert_eq!(poll.status, 200);
            let pj: Value = serde_json::from_str(&poll.body).unwrap();
            if pj["status"] == "completed" {
                return pj["matches"].as_array().cloned().unwrap_or_default();
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        panic!("cross job {job_id} did not complete in time");
    };
    let mut base_matches = run_cross(base_addr, cross_body.clone()).await;
    let mut accel_matches = run_cross(accel_addr, cross_body).await;
    assert!(!base_matches.is_empty(), "expected at least one cross match");
    let sort_key =
        |m: &Value| (m["source"].as_str().unwrap_or("").to_string(), m["target"].as_str().unwrap_or("").to_string());
    base_matches.sort_by_key(sort_key);
    accel_matches.sort_by_key(sort_key);
    assert_eq!(accel_matches, base_matches, "cross matches must be bit-for-bit identical");

    // 8. Ad-hoc overrides (`edgeTypes`, `minAmount`, `hubDegree`, `direction`, `allowedLabels`)
    // cleanly fall back to Tier 0 with exact parity.
    let override_cases = vec![
        json!({ "source": "#5", "target": "#25", "edgeTypes": [second_et_name], "maxHops": 6, "costCap": 25.0 }),
        json!({ "source": "#5", "target": "#25", "minAmount": 1.0, "maxHops": 6, "costCap": 25.0 }),
        json!({ "source": "#5", "target": "#25", "hubDegree": 3, "maxHops": 6, "costCap": 25.0 }),
        json!({ "source": "#5", "target": "#25", "direction": "outgoing", "maxHops": 6, "costCap": 25.0 }),
        json!({ "source": "#5", "target": "#25", "allowedLabels": [first_lbl_name], "maxHops": 6, "costCap": 25.0 }),
    ];
    for req_body in &override_cases {
        let body_str = req_body.to_string();
        let base_r = send_http(base_addr, "POST", "/paths/pair", None, Some(&body_str)).await;
        let accel_r = send_http(accel_addr, "POST", "/paths/pair", None, Some(&body_str)).await;
        assert_eq!(base_r.status, 200);
        assert_eq!(accel_r.status, 200);
        let bj: Value = serde_json::from_str(&base_r.body).unwrap();
        let aj: Value = serde_json::from_str(&accel_r.body).unwrap();
        assert_eq!(aj["found"], bj["found"], "override found mismatch for {req_body}");
        assert_eq!(aj["path"], bj["path"], "override path mismatch for {req_body}");
    }

    // 9. Applying a POST /admin/delta shortcut edge transparently bypasses the accelerator!
    let before_delta_req = json!({ "source": "#5", "target": "#25", "maxHops": 6, "costCap": 25.0 }).to_string();
    let before_r: Value =
        serde_json::from_str(&send_http(accel_addr, "POST", "/paths/pair", None, Some(&before_delta_req)).await.body)
            .unwrap();
    let before_cost = before_r["path"]["cost"].as_f64().unwrap_or(f64::INFINITY);

    let delta_body = json!({
        "addEdges": [{
            "from": "#5",
            "to": "#25",
            "type": first_et_name,
            "weight": 0.001
        }]
    })
    .to_string();
    let delta_resp = send_http(accel_addr, "POST", "/admin/delta", Some(admin_tok), Some(&delta_body)).await;
    assert_eq!(delta_resp.status, 200, "delta apply failed: {}", delta_resp.body);

    let after_r: Value =
        serde_json::from_str(&send_http(accel_addr, "POST", "/paths/pair", None, Some(&before_delta_req)).await.body)
            .unwrap();
    assert_eq!(after_r["found"], true);
    assert_eq!(after_r["path"]["hops"], 1, "expected 1-hop delta shortcut: {after_r}");
    let after_cost = after_r["path"]["cost"].as_f64().unwrap();
    assert!(after_cost < before_cost, "delta shortcut cost {after_cost} should be < {before_cost}");

    // Cross job must also bypass the accelerator when delta is active and return the 1-hop shortcut.
    let delta_cross =
        run_cross(accel_addr, json!({ "left": ["#5"], "right": ["#25"], "maxHops": 6, "costCap": 25.0 }).to_string())
            .await;
    assert_eq!(delta_cross.len(), 1);
    assert_eq!(delta_cross[0]["path"]["hops"], 1);

    // Clear delta and verify original accelerated path returns.
    let clear_resp = send_http(accel_addr, "DELETE", "/admin/delta", Some(admin_tok), None).await;
    assert_eq!(clear_resp.status, 200);
    let restored_r: Value =
        serde_json::from_str(&send_http(accel_addr, "POST", "/paths/pair", None, Some(&before_delta_req)).await.body)
            .unwrap();
    assert_eq!(restored_r["path"], before_r["path"]);

    // 10. Hot-reload preserves accelerated profiles & telemetry.
    let reload_resp = send_http(
        accel_addr,
        "POST",
        "/admin/reload",
        Some(admin_tok),
        Some(r#"{"path":"accel-v1.rgraph","verifyChecksums":true}"#),
    )
    .await;
    assert_eq!(reload_resp.status, 200, "reload failed: {}", reload_resp.body);
    let reload_json: Value = serde_json::from_str(&reload_resp.body).unwrap();
    assert_eq!(reload_json["acceleratedProfiles"], json!(["custom_fast", "default"]));
    assert_eq!(reload_json["acceleratorBytes"].as_u64(), Some(accel_bytes));

    base_srv.abort();
    accel_srv.abort();
    drop(base_state);
    drop(accel_state);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn named_predicates_parity_across_http_openapi_mcp_jobs_and_accelerator() {
    use rgraph_core::attrs::{EdgeAttrsBuilder, NodeAttrsBuilder};
    use rgraph_core::graph::build_csr_with_named_hot_cols;
    use rgraph_core::hot_cols::{NamedEdgeHotInput, NamedHotCol};
    use rgraph_core::schema::Schema;
    use rgraph_core::snapshot::{Provenance, Snapshot};

    let dir = std::env::temp_dir().join(format!("rgraph_named_pred_http_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    let mut schema = Schema::new(0.0);
    let acct = schema.add_label("Account", false).unwrap();
    let wire = schema.add_edge_type("WIRE", 1.0, true).unwrap();
    let mut default_prof = schema.default_profile();
    default_prof.direction = rgraph_core::schema::Direction::Outgoing;
    schema.add_profile(default_prof).unwrap();
    let edges = vec![
        (0, 1, wire, Some(2.0)),
        (1, 3, wire, Some(2.0)),
        (0, 2, wire, Some(1.0)),
        (2, 3, wire, Some(1.0)),
        (3, 0, wire, Some(1.0)),
    ];
    let named_edges = vec![
        NamedEdgeHotInput::F64 { name: "fee".into(), values: vec![1.5, 1.5, 25.0, 25.0, 1.0] },
        NamedEdgeHotInput::I64 { name: "epoch".into(), values: vec![200, 250, 50, 60, 300] },
    ];
    let named_nodes = vec![
        NamedHotCol::node_u32("tier", vec![1, 1, 9, 1]),
        NamedHotCol::node_f32("trust", vec![0.9, 0.85, 0.2, 0.9]),
    ];
    let g = build_csr_with_named_hot_cols(
        &schema,
        4,
        vec![acct; 4],
        &edges,
        None,
        None,
        None,
        None,
        None,
        &named_edges,
        named_nodes,
    );
    let prov = Provenance { node_count: 4, edge_count: 5, created_at: 1_700_000_000, dataset: "named-v2".into() };
    let snap = Snapshot::from_parts(
        schema,
        prov,
        g,
        NodeAttrsBuilder::new().finish(),
        EdgeAttrsBuilder::new().finish(),
        &["n0".into(), "n1".into(), "n2".into(), "n3".into()],
        &["Node0".into(), "Node1".into(), "Node2".into(), "Node3".into()],
    );
    let snap_path = dir.join("named.rgraph");
    write_snapshot(&snap, &snap_path).expect("write RGRAPH01 snapshot with named hot cols");

    let mut cfg = Config::new("127.0.0.1:0".parse().unwrap(), snap_path.clone(), Vec::new());
    cfg.allow_anonymous = true;
    cfg.accelerate_profiles = vec!["default".to_string()];
    cfg.audit = AuditSink::Discard;
    let state = State::load(cfg).expect("load state");
    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn({
        let s = Arc::clone(&state);
        async move {
            let _ = serve(s, listener).await;
        }
    });

    // 1. OpenAPI 3.1 exposes NamedPredicateRequest and namedPredicates on all 9 query schemas.
    let oa_resp = send_http(addr, "GET", "/openapi.json", None, None).await;
    assert_eq!(oa_resp.status, 200);
    let oa: Value = serde_json::from_str(&oa_resp.body).unwrap();
    assert!(oa["components"]["schemas"]["NamedPredicateRequest"].is_object());
    for schema_name in [
        "PairRequest",
        "YensRequest",
        "EnumerateRequest",
        "ExpandRequest",
        "CrossRequest",
        "ReachRequest",
        "MeetRequest",
        "CyclesRequest",
        "PprRequest",
    ] {
        assert!(
            oa["components"]["schemas"][schema_name]["properties"]["namedPredicates"].is_object(),
            "missing namedPredicates in OpenAPI schema {schema_name}"
        );
    }

    // 2. Unfiltered pair (accelerated default Outgoing profile) takes cheaper n0 -> n2 -> n3.
    let unfiltered = send_http(
        addr,
        "POST",
        "/paths/pair",
        None,
        Some(&json!({"source": "n0", "target": "n3", "maxHops": 4}).to_string()),
    )
    .await;
    assert_eq!(unfiltered.status, 200, "{}", unfiltered.body);
    let uj: Value = serde_json::from_str(&unfiltered.body).unwrap();
    assert_eq!(uj["found"], true);
    assert_eq!(uj["path"]["nodes"][1]["key"], "n2");

    // 3. Each namedPredicates variant (node u32 in, node f32 min, arc f64 max, arc i64 min)
    // transparently bypasses accelerator and forces n0 -> n1 -> n3.
    let pred_variants = vec![
        json!([{"name": "tier", "scope": "node", "type": "u32", "in": [1, 2]}]),
        json!([{"name": "trust", "scope": "node", "type": "f32", "min": 0.5}]),
        json!([{"name": "fee", "scope": "arc", "type": "f64", "max": 5.0}]),
        json!([{"name": "epoch", "scope": "arc", "type": "i64", "min": 150}]),
    ];
    for preds in &pred_variants {
        let r = send_http(
            addr,
            "POST",
            "/paths/pair",
            None,
            Some(
                &json!({
                    "source": "n0",
                    "target": "n3",
                    "maxHops": 4,
                    "namedPredicates": preds
                })
                .to_string(),
            ),
        )
        .await;
        assert_eq!(r.status, 200, "pair failed for {preds}: {}", r.body);
        let j: Value = serde_json::from_str(&r.body).unwrap();
        assert_eq!(j["found"], true, "expected path for {preds}: {j}");
        assert_eq!(j["path"]["nodes"][1]["key"], "n1", "expected n1 route for {preds}: {j}");
    }

    // 4. Yens, shortest, expand, reach, meet, cycles, ppr all honor namedPredicates.
    let fee_pred = json!([{"name": "fee", "scope": "arc", "type": "f64", "max": 5.0}]);
    let tier_pred = json!([{"name": "tier", "scope": "node", "type": "u32", "in": [1]}]);

    let yens_r = send_http(
        addr,
        "POST",
        "/paths/yens",
        None,
        Some(
            &json!({"source": "n0", "target": "n3", "k": 3, "direction": "outgoing", "namedPredicates": fee_pred})
                .to_string(),
        ),
    )
    .await;
    assert_eq!(yens_r.status, 200, "{}", yens_r.body);
    let yj: Value = serde_json::from_str(&yens_r.body).unwrap();
    assert_eq!(yj["paths"].as_array().unwrap().len(), 1);
    assert_eq!(yj["paths"][0]["nodes"][1]["key"], "n1");

    let sh_r = send_http(
        addr,
        "POST",
        "/paths/shortest",
        None,
        Some(
            &json!({"source": "n0", "target": "n3", "direction": "outgoing", "namedPredicates": tier_pred}).to_string(),
        ),
    )
    .await;
    assert_eq!(sh_r.status, 200, "{}", sh_r.body);
    let sj: Value = serde_json::from_str(&sh_r.body).unwrap();
    assert_eq!(sj["paths"].as_array().unwrap().len(), 1);
    assert_eq!(sj["paths"][0]["nodes"][1]["key"], "n1");

    let exp_r = send_http(
        addr,
        "POST",
        "/paths/expand",
        None,
        Some(&json!({"node": "n0", "depth": 1, "direction": "outgoing", "namedPredicates": tier_pred}).to_string()),
    )
    .await;
    assert_eq!(exp_r.status, 200, "{}", exp_r.body);
    let ej: Value = serde_json::from_str(&exp_r.body).unwrap();
    let exp_keys: Vec<&str> = ej["nodes"].as_array().unwrap().iter().filter_map(|n| n["key"].as_str()).collect();
    assert!(exp_keys.contains(&"n1") && !exp_keys.contains(&"n2"), "expand keys: {exp_keys:?}");

    let reach_r = send_http(
        addr,
        "POST",
        "/paths/reach",
        None,
        Some(&json!({"seed": "n0", "maxHops": 1, "direction": "outgoing", "namedPredicates": fee_pred}).to_string()),
    )
    .await;
    assert_eq!(reach_r.status, 200, "{}", reach_r.body);
    let rj: Value = serde_json::from_str(&reach_r.body).unwrap();
    let reach_keys: Vec<&str> =
        rj["entries"].as_array().unwrap().iter().filter_map(|e| e["node"]["key"].as_str()).collect();
    assert!(reach_keys.contains(&"n1") && !reach_keys.contains(&"n2"), "reach keys: {reach_keys:?}");

    let meet_r = send_http(
        addr,
        "POST",
        "/paths/meet",
        None,
        Some(
            &json!({"seeds": ["n0", "n3"], "direction": "undirected", "maxHops": 1, "namedPredicates": tier_pred})
                .to_string(),
        ),
    )
    .await;
    assert_eq!(meet_r.status, 200, "{}", meet_r.body);
    let mj: Value = serde_json::from_str(&meet_r.body).unwrap();
    let bridge_keys: Vec<&str> =
        mj["bridges"].as_array().unwrap().iter().filter_map(|b| b["node"]["key"].as_str()).collect();
    assert!(bridge_keys.contains(&"n1") && !bridge_keys.contains(&"n2"), "bridge keys: {bridge_keys:?}");

    let cyc_r = send_http(
        addr,
        "POST",
        "/paths/cycles",
        None,
        Some(
            &json!({"seed": "n0", "minHops": 2, "maxHops": 4, "direction": "outgoing", "namedPredicates": fee_pred})
                .to_string(),
        ),
    )
    .await;
    assert_eq!(cyc_r.status, 200, "{}", cyc_r.body);
    let cj: Value = serde_json::from_str(&cyc_r.body).unwrap();
    let cycles = cj["cycles"].as_array().unwrap();
    assert_eq!(cycles.len(), 1, "expected only n0->n1->n3->n0 cycle: {cj}");
    assert_eq!(cycles[0]["nodes"][1]["key"], "n1");

    let ppr_r = send_http(
        addr,
        "POST",
        "/paths/ppr",
        None,
        Some(&json!({"seeds": ["n0"], "direction": "outgoing", "namedPredicates": tier_pred}).to_string()),
    )
    .await;
    assert_eq!(ppr_r.status, 200, "{}", ppr_r.body);
    let pj: Value = serde_json::from_str(&ppr_r.body).unwrap();
    let ppr_keys: Vec<&str> =
        pj["scores"].as_array().unwrap().iter().filter_map(|s| s["node"]["key"].as_str()).collect();
    assert!(ppr_keys.contains(&"n1") && !ppr_keys.contains(&"n2"), "ppr keys: {ppr_keys:?}");

    // 5. Async POST /jobs/cross honors namedPredicates (and bypasses accelerator).
    let sub = send_http(
        addr,
        "POST",
        "/jobs/cross",
        None,
        Some(&json!({"left": ["n0"], "right": ["n3"], "maxHops": 4, "namedPredicates": fee_pred}).to_string()),
    )
    .await;
    assert_eq!(sub.status, 202, "{}", sub.body);
    let job_id = serde_json::from_str::<Value>(&sub.body).unwrap()["id"].as_str().unwrap().to_string();
    let mut cross_matches = None;
    for _ in 0..100 {
        let poll = send_http(addr, "GET", &format!("/jobs/{job_id}"), None, None).await;
        let pv: Value = serde_json::from_str(&poll.body).unwrap();
        if pv["status"] == "completed" {
            cross_matches = pv["matches"].as_array().cloned();
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let matches = cross_matches.expect("cross job completed");
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0]["path"]["nodes"][1]["key"], "n1");

    // 6. MCP tools/list advertises namedPredicates & MCP tools/call honors it across tools.
    let list_r = send_http(
        addr,
        "POST",
        "/mcp",
        None,
        Some(&json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}).to_string()),
    )
    .await;
    assert_eq!(list_r.status, 200);
    let list_j: Value = serde_json::from_str(&list_r.body).unwrap();
    let sp_tool = list_j["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "shortest_path")
        .expect("shortest_path tool");
    assert!(sp_tool["inputSchema"]["properties"]["namedPredicates"].is_object());

    let mcp_sp = send_http(
        addr,
        "POST",
        "/mcp",
        None,
        Some(
            &json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "shortest_path",
                    "arguments": {
                        "source": "n0",
                        "target": "n3",
                        "maxHops": 4,
                        "namedPredicates": fee_pred
                    }
                }
            })
            .to_string(),
        ),
    )
    .await;
    assert_eq!(mcp_sp.status, 200);
    let mcp_sp_j: Value = serde_json::from_str(&mcp_sp.body).unwrap();
    assert_eq!(mcp_sp_j["result"]["structuredContent"]["found"], true);
    assert_eq!(mcp_sp_j["result"]["structuredContent"]["path"]["nodes"][1]["key"], "n1");

    let mcp_bridges = send_http(
        addr,
        "POST",
        "/mcp",
        None,
        Some(
            &json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "common_bridges",
                    "arguments": {
                        "seeds": ["n0", "n3"],
                        "direction": "undirected",
                        "maxHops": 1,
                        "namedPredicates": tier_pred
                    }
                }
            })
            .to_string(),
        ),
    )
    .await;
    assert_eq!(mcp_bridges.status, 200);
    let mcp_bj: Value = serde_json::from_str(&mcp_bridges.body).unwrap();
    let mcp_bkeys: Vec<&str> = mcp_bj["result"]["structuredContent"]["bridges"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|b| b["node"]["key"].as_str())
        .collect();
    assert!(mcp_bkeys.contains(&"n1") && !mcp_bkeys.contains(&"n2"), "mcp bridges: {mcp_bkeys:?}");

    for (id, tool_name, arguments, check_key) in [
        (4, "k_shortest_paths", json!({"source": "n0", "target": "n3", "k": 3, "namedPredicates": fee_pred}), "paths"),
        (5, "find_cycles", json!({"seed": "n0", "minHops": 2, "maxHops": 4, "namedPredicates": fee_pred}), "cycles"),
        (6, "expand_neighbourhood", json!({"node": "n0", "depth": 1, "namedPredicates": tier_pred}), "nodes"),
        (7, "ppr_neighborhood", json!({"seeds": ["n0"], "namedPredicates": tier_pred}), "scores"),
    ] {
        let resp = send_http(
            addr,
            "POST",
            "/mcp",
            None,
            Some(
                &json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": "tools/call",
                    "params": { "name": tool_name, "arguments": arguments }
                })
                .to_string(),
            ),
        )
        .await;
        assert_eq!(resp.status, 200, "{tool_name}: {}", resp.body);
        let j: Value = serde_json::from_str(&resp.body).unwrap();
        let sc = &j["result"]["structuredContent"];
        let serialized = sc[check_key].to_string();
        assert!(
            serialized.contains("\"n1\"") && !serialized.contains("\"n2\""),
            "mcp {tool_name} failed namedPredicates filter: {serialized}"
        );
    }

    // 7. Boundary values (`i64::MIN`, `i64::MAX`, `u32::MAX`) succeed cleanly.
    let boundary_r = send_http(
        addr,
        "POST",
        "/paths/pair",
        None,
        Some(
            &json!({
                "source": "n0",
                "target": "n3",
                "maxHops": 4,
                "namedPredicates": [
                    {"name": "epoch", "scope": "arc", "type": "i64", "min": i64::MIN, "max": i64::MAX},
                    {"name": "tier", "scope": "node", "type": "u32", "min": 1, "max": u32::MAX}
                ]
            })
            .to_string(),
        ),
    )
    .await;
    assert_eq!(boundary_r.status, 200, "boundary pair failed: {}", boundary_r.body);
    let bj: Value = serde_json::from_str(&boundary_r.body).unwrap();
    assert_eq!(bj["found"], true);

    // 8. Validation rejects bad scope, bad type, inverted bounds, `in` on non-u32, `in` combined
    // with `min`/`max`, u32/f32 overflows, and >32 predicates.
    let bad_payloads = vec![
        json!({"source": "n0", "target": "n3", "namedPredicates": [{"name": "fee", "scope": "graph", "min": 1}]}),
        json!({"source": "n0", "target": "n3", "namedPredicates": [{"name": "fee", "scope": "arc", "type": "str", "min": 1}]}),
        json!({"source": "n0", "target": "n3", "namedPredicates": [{"name": "fee", "scope": "arc", "type": "f64", "in": [1]}]}),
        json!({"source": "n0", "target": "n3", "namedPredicates": [{"name": "tier", "scope": "node", "type": "u32", "in": [1], "min": 1}]}),
        json!({"source": "n0", "target": "n3", "namedPredicates": [{"name": "tier", "scope": "node", "in": [1], "max": 5}]}),
        json!({"source": "n0", "target": "n3", "namedPredicates": [{"name": "tier", "scope": "node", "type": "u32", "max": 4_294_967_296_u64}]}),
        json!({"source": "n0", "target": "n3", "namedPredicates": [{"name": "trust", "scope": "node", "type": "f32", "max": 1e39_f64}]}),
        json!({"source": "n0", "target": "n3", "namedPredicates": [{"name": "fee", "scope": "arc", "type": "f64", "min": 10.0, "max": 2.0}]}),
        json!({"source": "n0", "target": "n3", "namedPredicates": [{"name": " ", "scope": "arc", "type": "f64", "min": 1.0}]}),
        json!({"source": "n0", "target": "n3", "namedPredicates": vec![json!({"name": "fee", "scope": "arc", "max": 5.0}); 33]}),
    ];
    for bad in &bad_payloads {
        let br = send_http(addr, "POST", "/paths/pair", None, Some(&bad.to_string())).await;
        assert_eq!(br.status, 400, "expected 400 for {bad}, got {} {}", br.status, br.body);
    }

    srv.abort();
    drop(state);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn named_predicates_dense_spill_and_cross_default_profile() {
    use rgraph_core::attrs::{EdgeAttrsBuilder, NodeAttrsBuilder};
    use rgraph_core::graph::build_csr_with_named_hot_cols;
    use rgraph_core::hot_cols::{NamedEdgeHotInput, NamedHotCol};
    use rgraph_core::schema::Schema;
    use rgraph_core::snapshot::{Provenance, Snapshot};

    let dir = std::env::temp_dir().join(format!("rgraph_named_dense_spill_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    // Schema intentionally has NO explicit "default" profile to also exercise cross-surface
    // `profile: "default"` resolution parity on POST /jobs/cross.
    let mut schema = Schema::new(0.0);
    let acct = schema.add_label("Account", false).unwrap();
    let wire = schema.add_edge_type("WIRE", 1.0, true).unwrap();

    // Build a 40-node graph:
    // - n0 fans out to 18 cheap-weight / high-fee decoys (n2..=n19, tier=9, fee=50.0) that connect to n39.
    // - n0 also connects to a 3-hop allowed corridor n0 -> n20 -> n21 -> n39 (tier=1, fee=2.0, weight=2.0)
    //   plus a second allowed corridor n0 -> n22 -> n23 -> n39 (tier=1, fee=3.0, weight=3.0),
    //   and 15 extra allowed leaves n24..=n38 off n20 so sparse_max_cap=4 is guaranteed to spill!
    let n = 40usize;
    let mut edges = Vec::new();
    let mut fees = Vec::new();
    let mut tiers = vec![1u32; n];

    for d in 2..20u32 {
        tiers[d as usize] = 9;
        edges.push((0, d, wire, Some(0.5)));
        fees.push(50.0);
        edges.push((d, 39, wire, Some(0.5)));
        fees.push(50.0);
    }
    for (u, v, w, f) in [
        (0u32, 20u32, 2.0f32, 2.0f64),
        (20, 21, 2.0, 2.0),
        (21, 39, 2.0, 2.0),
        (0, 22, 3.0, 3.0),
        (22, 23, 3.0, 3.0),
        (23, 39, 3.0, 3.0),
    ] {
        edges.push((u, v, wire, Some(w)));
        fees.push(f);
    }
    for leaf in 24..39u32 {
        edges.push((20, leaf, wire, Some(1.0)));
        fees.push(1.0);
    }

    let g = build_csr_with_named_hot_cols(
        &schema,
        n,
        vec![acct; n],
        &edges,
        None,
        None,
        None,
        None,
        None,
        &[NamedEdgeHotInput::F64 { name: "fee".into(), values: fees }],
        vec![NamedHotCol::node_u32("tier", tiers)],
    );
    let keys: Vec<String> = (0..n).map(|i| format!("n{i}")).collect();
    let names: Vec<String> = (0..n).map(|i| format!("Node{i}")).collect();
    let snap = Snapshot::from_parts(
        schema,
        Provenance {
            node_count: u32::try_from(n).unwrap(),
            edge_count: edges.len() as u64,
            created_at: 1_700_000_000,
            dataset: "spill-v2".into(),
        },
        g,
        NodeAttrsBuilder::new().finish(),
        EdgeAttrsBuilder::new().finish(),
        &keys,
        &names,
    );
    let snap_path = dir.join("spill.rgraph");
    write_snapshot(&snap, &snap_path).expect("write spill snapshot");

    let mut cfg = Config::new("127.0.0.1:0".parse().unwrap(), snap_path, Vec::new());
    cfg.allow_anonymous = true;
    cfg.audit = AuditSink::Discard;
    let state = State::load(cfg).expect("load state");
    // Force sparse-to-dense arena promotion on every multi-node query!
    state.arenas.set_sparse_max_cap(4);
    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn({
        let s = Arc::clone(&state);
        async move {
            let _ = serve(s, listener).await;
        }
    });

    let preds = json!([
        {"name": "fee", "scope": "arc", "type": "f64", "max": 5.0},
        {"name": "tier", "scope": "node", "type": "u32", "in": [1]}
    ]);

    // 1. HTTP /paths/pair under forced dense spill.
    let pair_r = send_http(
        addr,
        "POST",
        "/paths/pair",
        None,
        Some(&json!({"source": "n0", "target": "n39", "direction": "outgoing", "maxHops": 4, "costCap": 20.0, "namedPredicates": preds}).to_string()),
    )
    .await;
    assert_eq!(pair_r.status, 200, "{}", pair_r.body);
    let pj: Value = serde_json::from_str(&pair_r.body).unwrap();
    assert_eq!(pj["found"], true, "{pj}");
    assert_eq!(pj["path"]["nodes"][1]["key"], "n20", "{pj}");

    // 2. HTTP /paths/yens under forced dense spill.
    let yens_r = send_http(
        addr,
        "POST",
        "/paths/yens",
        None,
        Some(&json!({"source": "n0", "target": "n39", "k": 3, "direction": "outgoing", "maxHops": 4, "costCap": 20.0, "namedPredicates": preds}).to_string()),
    )
    .await;
    assert_eq!(yens_r.status, 200, "{}", yens_r.body);
    let yj: Value = serde_json::from_str(&yens_r.body).unwrap();
    assert_eq!(yj["paths"].as_array().unwrap().len(), 2, "{yj}");
    assert_eq!(yj["paths"][0]["nodes"][1]["key"], "n20");
    assert_eq!(yj["paths"][1]["nodes"][1]["key"], "n22");

    // 3. HTTP /paths/reach under forced dense spill.
    let reach_r = send_http(
        addr,
        "POST",
        "/paths/reach",
        None,
        Some(
            &json!({"seed": "n0", "direction": "outgoing", "maxHops": 3, "costCap": 20.0, "namedPredicates": preds})
                .to_string(),
        ),
    )
    .await;
    assert_eq!(reach_r.status, 200, "{}", reach_r.body);
    let rj: Value = serde_json::from_str(&reach_r.body).unwrap();
    let rkeys: Vec<&str> = rj["entries"].as_array().unwrap().iter().filter_map(|e| e["node"]["key"].as_str()).collect();
    assert!(rkeys.contains(&"n20") && rkeys.contains(&"n39") && !rkeys.contains(&"n2"), "reach keys: {rkeys:?}");

    // 4. HTTP /paths/meet under forced dense spill.
    let meet_r = send_http(
        addr,
        "POST",
        "/paths/meet",
        None,
        Some(&json!({"seeds": ["n0", "n39"], "direction": "undirected", "maxHops": 2, "costCap": 20.0, "namedPredicates": preds}).to_string()),
    )
    .await;
    assert_eq!(meet_r.status, 200, "{}", meet_r.body);
    let mj: Value = serde_json::from_str(&meet_r.body).unwrap();
    let mkeys: Vec<&str> = mj["bridges"].as_array().unwrap().iter().filter_map(|b| b["node"]["key"].as_str()).collect();
    assert!(mkeys.contains(&"n20") && !mkeys.contains(&"n2"), "meet keys: {mkeys:?}");

    // 5. Async POST /jobs/cross with explicit `profile: "default"` (when schema has no explicit
    // "default" profile) under forced dense spill.
    let sub = send_http(
        addr,
        "POST",
        "/jobs/cross",
        None,
        Some(&json!({"left": ["n0"], "right": ["n39"], "profile": "default", "direction": "outgoing", "maxHops": 4, "costCap": 20.0, "namedPredicates": preds}).to_string()),
    )
    .await;
    assert_eq!(sub.status, 202, "cross submit failed: {}", sub.body);
    let job_id = serde_json::from_str::<Value>(&sub.body).unwrap()["id"].as_str().unwrap().to_string();
    let mut matches = None;
    for _ in 0..100 {
        let poll = send_http(addr, "GET", &format!("/jobs/{job_id}"), None, None).await;
        let pv: Value = serde_json::from_str(&poll.body).unwrap();
        if pv["status"] == "completed" {
            matches = pv["matches"].as_array().cloned();
            break;
        }
        assert_ne!(pv["status"], "failed", "cross job failed: {pv}");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let m = matches.expect("cross job completed");
    assert_eq!(m.len(), 1);
    assert_eq!(m[0]["path"]["nodes"][1]["key"], "n20");

    // 6. MCP shortest_path, k_shortest_paths, and common_bridges under forced dense spill.
    for (id, tool_name, arguments) in [
        (
            1,
            "shortest_path",
            json!({"source": "n0", "target": "n39", "direction": "outgoing", "maxHops": 4, "costCap": 20.0, "namedPredicates": preds}),
        ),
        (
            2,
            "k_shortest_paths",
            json!({"source": "n0", "target": "n39", "k": 3, "direction": "outgoing", "maxHops": 4, "costCap": 20.0, "namedPredicates": preds}),
        ),
        (
            3,
            "common_bridges",
            json!({"seeds": ["n0", "n39"], "direction": "undirected", "maxHops": 2, "costCap": 20.0, "namedPredicates": preds}),
        ),
    ] {
        let resp = send_http(
            addr,
            "POST",
            "/mcp",
            None,
            Some(
                &json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": "tools/call",
                    "params": { "name": tool_name, "arguments": arguments }
                })
                .to_string(),
            ),
        )
        .await;
        assert_eq!(resp.status, 200, "mcp {tool_name}: {}", resp.body);
        let j: Value = serde_json::from_str(&resp.body).unwrap();
        let sc = j["result"]["structuredContent"].to_string();
        assert!(sc.contains("\"n20\"") && !sc.contains("\"n2\""), "mcp {tool_name} dense spill filter failed: {sc}");
    }

    // 7. Confirm Prometheus metrics actually recorded dense spills across all 8 queries!
    let metrics_r = send_http(addr, "GET", "/metrics", None, None).await;
    assert_eq!(metrics_r.status, 200);
    let spills: u64 = metrics_r
        .body
        .lines()
        .find_map(|line| line.strip_prefix("rgraph_dense_spills_total "))
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0);
    assert_eq!(spills, 8, "expected 8 dense spills across HTTP/Jobs/MCP, got {spills}:\n{}", metrics_r.body);

    srv.abort();
    drop(state);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn milestone_1c_trusted_open_hybrid_evict_then_warm_dense_zero_and_components_507() {
    use rgraph_core::ingest::{SynthConfig, generate_synthetic};
    use rgraph_service::{MemoryPlan, ReloadStrategy, StorageMode};

    let dir = std::env::temp_dir().join(format!("rgraph_m1c_http_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("mkdir");

    // 1. Write two synthetic snapshots with non-trivial hot_bytes (~1-2 MiB) so 1x fits a tight
    //    memory_limit while 2x double_buffer exceeds it!
    let snap1 = generate_synthetic(&SynthConfig {
        node_count: 40_000,
        avg_degree: 8.0,
        hub_count: 0,
        seed: 101,
        include_attrs: false,
        dataset: "m1c-v1".into(),
        schema: None,
    });
    let snap2 = generate_synthetic(&SynthConfig {
        node_count: 40_000,
        avg_degree: 8.0,
        hub_count: 0,
        seed: 202,
        include_attrs: false,
        dataset: "m1c-v2".into(),
        schema: None,
    });
    let hot1 = snap1.hot_bytes() as u64;
    assert!(hot1 >= (1 << 20), "expected >= 1 MiB hot CSR, got {hot1}");

    let v1_path = dir.join("v1.rgraph");
    let v2_path = dir.join("v2.rgraph");
    write_snapshot(&snap1, &v1_path).expect("write v1");
    write_snapshot(&snap2, &v2_path).expect("write v2");

    // 2. O(1) pre-open check rejects oversized memory_limit before opening pages.
    let mut oom_cfg = Config::new("127.0.0.1:0".parse().unwrap(), v1_path.clone(), Vec::new());
    oom_cfg.allow_anonymous = true;
    oom_cfg.trusted_open = true;
    oom_cfg.memory_limit = Some(64 << 20);
    let err = State::load(oom_cfg).expect_err("64 MiB limit must fail O(1) pre-open check");
    assert_eq!(err.kind(), std::io::ErrorKind::OutOfMemory, "{err}");

    // 3. Trusted open + tight memory_limit where 1x fits, 2x double_buffer fails with 507,
    //    and evict_then_warm succeeds with 200!
    let base_plan = MemoryPlan::estimate_configured(hot1, 40_000, 4, 0, Some(1024), None, 16 << 20, false);
    let tight_limit = base_plan.total_bytes() + (hot1 / 2);
    assert!(base_plan.total_bytes() <= tight_limit);
    assert!(base_plan.total_bytes() + hot1 > tight_limit);

    let admin_tok = "m1c_admin_token_0123456789";
    let make_reload_cfg = |strategy: ReloadStrategy, mode: StorageMode, limit: u64| {
        let mut cfg = Config::new(
            "127.0.0.1:0".parse().unwrap(),
            v1_path.clone(),
            vec![Client {
                name: "ops".into(),
                token: admin_tok.into(),
                admin: true,
                max_searches: Some(4),
                interactive: true,
                allowed_graphs: None,
            }],
        );
        cfg.allow_anonymous = true;
        cfg.audit = AuditSink::Discard;
        cfg.snapshot_dir = dir.clone();
        cfg.trusted_open = true;
        cfg.storage_mode = mode;
        cfg.reload_strategy = strategy;
        cfg.sparse_permits = Some(4);
        cfg.dense_permits = Some(0);
        cfg.sparse_max_cap = Some(1024);
        cfg.set_max_results_bytes(16 << 20);
        cfg.memory_limit = Some(limit);
        cfg
    };

    // 3a. DoubleBuffer rejects reload with 507 out_of_memory on tight_limit.
    {
        let st = State::load(make_reload_cfg(ReloadStrategy::DoubleBuffer, StorageMode::Ram, tight_limit))
            .expect("load double_buffer");
        let listener = bind(&st).await.expect("bind");
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn({
            let s = Arc::clone(&st);
            async move {
                let _ = serve(s, listener).await;
            }
        });
        let r = send_http(addr, "POST", "/admin/reload", Some(admin_tok), Some(r#"{"path":"v2.rgraph"}"#)).await;
        assert_eq!(r.status, 507, "double_buffer should fail with 507 on tight limit: {}", r.body);
        assert!(r.body.contains("out_of_memory"), "{}", r.body);
        srv.abort();
        drop(st);
    }

    // 3b. EvictThenWarm succeeds with 200 OK on the exact same tight_limit and serves v2!
    {
        let st = State::load(make_reload_cfg(ReloadStrategy::EvictThenWarm, StorageMode::Ram, tight_limit))
            .expect("load evict_then_warm");
        let listener = bind(&st).await.expect("bind");
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn({
            let s = Arc::clone(&st);
            async move {
                let _ = serve(s, listener).await;
            }
        });
        let r = send_http(addr, "POST", "/admin/reload", Some(admin_tok), Some(r#"{"path":"v2.rgraph"}"#)).await;
        assert_eq!(r.status, 200, "evict_then_warm must succeed on tight limit: {}", r.body);
        let j: Value = serde_json::from_str(&r.body).unwrap();
        assert_eq!(j["dataset"], "m1c-v2", "{j}");
        srv.abort();
        drop(st);
    }

    // 4. Hybrid NVMe mode: ignores CSR hot_bytes in MemoryPlan, enforces >=25% page-cache headroom,
    //    and warms via warm_hybrid() on load and reload!
    {
        let hyb_plan = MemoryPlan::estimate_configured(
            MemoryPlan::hybrid_index_bytes_for_snapshot(&snap1),
            40_000,
            4,
            0,
            Some(1024),
            None,
            16 << 20,
            true,
        );
        // Limit barely above total_bytes() fails hybrid 25% headroom check, while 2x succeeds.
        let no_headroom_limit = hyb_plan.total_bytes() + (4 << 20);
        let err = State::load(make_reload_cfg(ReloadStrategy::EvictThenWarm, StorageMode::Hybrid, no_headroom_limit))
            .expect_err("hybrid mode without 25% page-cache headroom must fail");
        assert_eq!(err.kind(), std::io::ErrorKind::OutOfMemory, "{err}");

        let ok_hybrid_limit = (hyb_plan.total_bytes() * 2).max(256 << 20);
        let st = State::load(make_reload_cfg(ReloadStrategy::EvictThenWarm, StorageMode::Hybrid, ok_hybrid_limit))
            .expect("load hybrid");
        let listener = bind(&st).await.expect("bind");
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn({
            let s = Arc::clone(&st);
            async move {
                let _ = serve(s, listener).await;
            }
        });
        let r = send_http(addr, "POST", "/admin/reload", Some(admin_tok), Some(r#"{"path":"v2.rgraph"}"#)).await;
        assert_eq!(r.status, 200, "hybrid reload failed: {}", r.body);
        let comp = send_http(addr, "GET", "/components?top=5", None, None).await;
        assert_eq!(comp.status, 200, "hybrid components failed: {}", comp.body);
        let cj: Value = serde_json::from_str(&comp.body).unwrap();
        assert!(cj["componentCount"].as_u64().unwrap() >= 1, "{cj}");
        assert_eq!(st.components_reserved_bytes(), 0);
        srv.abort();
        drop(st);
    }

    // 5. Global `/components` 507 memory guard (when planned_bytes + 4 * N > memory_limit):
    {
        // Set memory_limit = base_plan.total_bytes() + 1024 (fits startup, < 4 * 40_000 = 160_000 bytes!).
        let comp_tight_limit = base_plan.total_bytes() + 1024;
        let st = State::load(make_reload_cfg(ReloadStrategy::EvictThenWarm, StorageMode::Ram, comp_tight_limit))
            .expect("load for components 507 test");
        let listener = bind(&st).await.expect("bind");
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn({
            let s = Arc::clone(&st);
            async move {
                let _ = serve(s, listener).await;
            }
        });
        let comp = send_http(addr, "GET", "/components?top=5", None, None).await;
        assert_eq!(comp.status, 507, "expected 507 out_of_memory for /components: {}", comp.body);
        assert!(comp.body.contains("out_of_memory"), "{}", comp.body);
        assert_eq!(st.components_reserved_bytes(), 0, "components reservation must stay 0 on rejection");
        srv.abort();
        drop(st);
    }

    // 6. `dense_permits = 0` graceful handling across ALL THREE callers: HTTP, MCP, AND cross jobs!
    {
        let small = generate_synthetic(&SynthConfig {
            node_count: 80,
            avg_degree: 6.0,
            hub_count: 0,
            seed: 77,
            include_attrs: false,
            dataset: "dense-zero".into(),
            schema: None,
        });
        let small_path = dir.join("small.rgraph");
        write_snapshot(&small, &small_path).expect("write small");

        let mut cfg = Config::new("127.0.0.1:0".parse().unwrap(), small_path, Vec::new());
        cfg.allow_anonymous = true;
        cfg.audit = AuditSink::Discard;
        cfg.sparse_permits = Some(4);
        cfg.dense_permits = Some(0);
        cfg.sparse_max_cap = Some(16); // triggers sparse spill at >8 settled nodes!
        let st = State::load(cfg).expect("load dense_permits = 0");
        assert_eq!(st.arenas.dense_total(), 0);
        assert_eq!(st.arenas.sparse_total(), 4);

        let listener = bind(&st).await.expect("bind");
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn({
            let s = Arc::clone(&st);
            async move {
                let _ = serve(s, listener).await;
            }
        });

        // 6a. Self-loop / tiny sparse query still returns 200 OK.
        let ok_pair = send_http(
            addr,
            "POST",
            "/paths/pair",
            None,
            Some(r##"{"source":"#0","target":"#0","maxHops":2,"costCap":5.0}"##),
        )
        .await;
        assert_eq!(ok_pair.status, 200, "sparse self-loop must succeed: {}", ok_pair.body);

        // 6b. Wide queries across HTTP endpoints cleanly return 422 `dense_disabled` (zero panic!).
        for (path, body) in [
            ("/paths/pair", r##"{"source":"#0","target":"#79","maxHops":6,"costCap":50.0}"##),
            ("/paths/yens", r##"{"source":"#0","target":"#79","k":3,"maxHops":6,"costCap":50.0}"##),
            ("/paths/reach", r##"{"seed":"#0","maxHops":4,"costCap":50.0}"##),
            ("/paths/meet", r##"{"seeds":["#0","#79"],"maxHops":4,"costCap":50.0}"##),
        ] {
            let r = send_http(addr, "POST", path, None, Some(body)).await;
            assert_eq!(r.status, 422, "{path} expected 422 dense_disabled, got {}: {}", r.status, r.body);
            assert!(r.body.contains("dense_disabled"), "{path}: {}", r.body);
        }

        // 6c. MCP tools cleanly return `isError: true` mentioning `dense_permits = 0` (zero panic!).
        for (id, tool_name, arguments) in [
            (1, "shortest_path", json!({"source": "#0", "target": "#79", "maxHops": 6, "costCap": 50.0})),
            (2, "k_shortest_paths", json!({"source": "#0", "target": "#79", "k": 3, "maxHops": 6, "costCap": 50.0})),
            (3, "common_bridges", json!({"seeds": ["#0", "#79"], "maxHops": 4, "costCap": 50.0})),
        ] {
            let resp = send_http(
                addr,
                "POST",
                "/mcp",
                None,
                Some(
                    &json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "method": "tools/call",
                        "params": { "name": tool_name, "arguments": arguments }
                    })
                    .to_string(),
                ),
            )
            .await;
            assert_eq!(resp.status, 200, "mcp {tool_name}: {}", resp.body);
            let j: Value = serde_json::from_str(&resp.body).unwrap();
            assert_eq!(j["result"]["isError"], true, "mcp {tool_name} expected isError=true: {j}");
            let msg = j["result"]["content"][0]["text"].as_str().unwrap_or("");
            assert!(msg.contains("dense_permits = 0"), "mcp {tool_name}: {msg}");
        }

        // 6d. Async cross job cleanly transitions to `failed` mentioning `dense_permits = 0`!
        let sub = send_http(
            addr,
            "POST",
            "/jobs/cross",
            None,
            Some(r##"{"left":["#0","#1"],"right":["#78","#79"],"maxHops":6,"costCap":50.0}"##),
        )
        .await;
        assert_eq!(sub.status, 202, "cross submit: {}", sub.body);
        let job_id = serde_json::from_str::<Value>(&sub.body).unwrap()["id"].as_str().unwrap().to_string();
        let mut final_job = Value::Null;
        for _ in 0..100 {
            let poll = send_http(addr, "GET", &format!("/jobs/{job_id}"), None, None).await;
            let pv: Value = serde_json::from_str(&poll.body).unwrap();
            if pv["status"] == "failed" || pv["status"] == "completed" {
                final_job = pv;
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert_eq!(final_job["status"], "failed", "cross job expected failed: {final_job}");
        assert!(
            final_job["error"].as_str().unwrap_or("").contains("dense_permits = 0"),
            "cross job error: {final_job}"
        );

        srv.abort();
        drop(st);
    }

    // 7. `dense_arena_max_mb` wired to Arenas + dense budget exceeded returns clean 422!
    {
        let small = generate_synthetic(&SynthConfig {
            node_count: 80,
            avg_degree: 6.0,
            hub_count: 0,
            seed: 88,
            include_attrs: false,
            dataset: "dense-cap".into(),
            schema: None,
        });
        let small_path = dir.join("small_cap.rgraph");
        write_snapshot(&small, &small_path).expect("write small_cap");

        let mut cfg = Config::new("127.0.0.1:0".parse().unwrap(), small_path, Vec::new());
        cfg.allow_anonymous = true;
        cfg.audit = AuditSink::Discard;
        cfg.sparse_permits = Some(2);
        cfg.dense_permits = Some(1);
        cfg.sparse_max_cap = Some(16);
        cfg.dense_arena_max_bytes = Some(1 << 20);
        let st = State::load(cfg).expect("load dense_arena_max_mb");
        // Verify tight dense budget triggers clean 422 `dense_budget_exceeded` and never panics.
        st.arenas.set_max_dense_bytes(64);
        let listener = bind(&st).await.expect("bind");
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn({
            let s = Arc::clone(&st);
            async move {
                let _ = serve(s, listener).await;
            }
        });
        let r = send_http(
            addr,
            "POST",
            "/paths/pair",
            None,
            Some(r##"{"source":"#0","target":"#79","maxHops":6,"costCap":50.0}"##),
        )
        .await;
        assert_eq!(r.status, 422, "expected 422 dense_budget_exceeded: {}", r.body);
        assert!(r.body.contains("dense_budget_exceeded"), "{}", r.body);
        srv.abort();
        drop(st);
    }

    // 8. O(1) pre-open rejection on POST /admin/reload: even with `verifyChecksums: true` and a
    //    corrupted payload byte past the header/directory, an oversized snapshot MUST fail with
    //    507 `out_of_memory` from the O(1) `inspect_snapshot` pre-check BEFORE checksum scanning!
    {
        let mut corrupt_v2 = fs::read(&v2_path).expect("read v2");
        let last_idx = corrupt_v2.len() - 1;
        corrupt_v2[last_idx] ^= 0xFF;
        let corrupt_v2_path = dir.join("corrupt_v2.rgraph");
        fs::write(&corrupt_v2_path, &corrupt_v2).expect("write corrupt_v2");

        let st = State::load(make_reload_cfg(ReloadStrategy::DoubleBuffer, StorageMode::Ram, tight_limit))
            .expect("load double_buffer for pre-open reload check");
        let listener = bind(&st).await.expect("bind");
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn({
            let s = Arc::clone(&st);
            async move {
                let _ = serve(s, listener).await;
            }
        });
        let r = send_http(
            addr,
            "POST",
            "/admin/reload",
            Some(admin_tok),
            Some(r#"{"path":"corrupt_v2.rgraph","verifyChecksums":true}"#),
        )
        .await;
        assert_eq!(
            r.status, 507,
            "O(1) pre-open MemoryPlan check must reject with 507 before full CRC scan: {}",
            r.body
        );
        assert!(r.body.contains("out_of_memory"), "{}", r.body);
        srv.abort();
        drop(st);
    }

    let _ = fs::remove_dir_all(&dir);
}
