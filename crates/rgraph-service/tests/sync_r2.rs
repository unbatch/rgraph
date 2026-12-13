//! End-to-end live integration tests for R2 / S3 `manifest.json` sync puller:
//! - Mock R2 HTTP server serving `manifest.json` + v1 `.rgraph.gz` -> v2 `.rgraph.gz`
//! - Unchanged SHA-256 skip without re-downloading
//! - Background periodic watcher zero-downtime hot-reload + delta overlay reset
//! - Tampered SHA-256 rejection without disrupting the live snapshot or leaking temp files
//! - `file://` manifest URL sync on a named dataset (`/v1/graphs/{dataset}/admin/sync`)

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "integration test harness helpers panic on setup and assertion failures"
)]

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs;
use std::io::Write as _;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use axum::Router;
use axum::extract::{Path as AxumPath, State as AxumState};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use flate2::Compression;
use flate2::write::GzEncoder;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use rgraph_core::ingest::{CsvImportConfig, SynthConfig, generate_synthetic, import_csv};
use rgraph_core::pack::write_snapshot;
use rgraph_service::{Client, Config, GraphConfig, State, bind, serve};

struct HttpResp {
    status: u16,
    body: String,
}

async fn send_http(addr: SocketAddr, method: &str, path: &str, token: Option<&str>, body: Option<&str>) -> HttpResp {
    let stream = TcpStream::connect(addr).await.expect("connect");
    let payload = body.unwrap_or("");
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if let Some(tok) = token {
        let _ = write!(req, "Authorization: Bearer {tok}\r\n");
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
    HttpResp { status, body }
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

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn gzip_bytes(raw: &[u8]) -> Vec<u8> {
    let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
    enc.write_all(raw).expect("gzip write");
    enc.finish().expect("gzip finish")
}

fn build_snapshot_bytes(dir: &Path, dataset: &str, nodes_csv: &str, edges_csv: &str) -> Vec<u8> {
    let npath = dir.join(format!("{dataset}_nodes.csv"));
    let epath = dir.join(format!("{dataset}_edges.csv"));
    let spath = dir.join(format!("{dataset}.src.rgraph"));
    fs::write(&npath, nodes_csv).unwrap();
    fs::write(&epath, edges_csv).unwrap();
    let cfg = CsvImportConfig { dataset: dataset.to_string(), ..CsvImportConfig::default() };
    let snap = import_csv(&npath, &epath, None, &cfg).expect("import csv");
    write_snapshot(&snap, &spath).expect("write snapshot");
    fs::read(&spath).expect("read snapshot bytes")
}

struct MockR2State {
    files: RwLock<HashMap<String, Vec<u8>>>,
    artifact_downloads: AtomicUsize,
}

async fn mock_r2_get(
    AxumState(st): AxumState<Arc<MockR2State>>,
    AxumPath(name): AxumPath<String>,
) -> impl IntoResponse {
    if name.ends_with(".rgraph") || name.ends_with(".rgraph.gz") {
        st.artifact_downloads.fetch_add(1, Ordering::Relaxed);
    }
    let guard = st.files.read().unwrap();
    match guard.get(&name) {
        Some(bytes) => (StatusCode::OK, bytes.clone()).into_response(),
        None => (StatusCode::NOT_FOUND, b"not found".to_vec()).into_response(),
    }
}

fn build_manifest_json(dataset: &str, raw_name: &str, raw_bytes: &[u8], gz_name: &str, gz_bytes: &[u8]) -> Vec<u8> {
    let manifest = json!({
        "schemaVersion": 1,
        "dataset": dataset,
        "builtAt": "2026-12-07T00:00:00Z",
        "files": {
            raw_name: {
                "sizeBytes": raw_bytes.len(),
                "sha256": sha256_hex(raw_bytes),
            },
            gz_name: {
                "sizeBytes": gz_bytes.len(),
                "sha256": sha256_hex(gz_bytes),
            }
        }
    });
    serde_json::to_vec_pretty(&manifest).unwrap()
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn mock_r2_manifest_sync_hot_reload_watcher_and_tamper_rejection() {
    let dir = std::env::temp_dir().join(format!("rgraph_sync_r2_test_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let build_dir = dir.join("build");
    let snap_dir = dir.join("snaps");
    let file_bundle_dir = dir.join("file_bundle");
    fs::create_dir_all(&build_dir).unwrap();
    fs::create_dir_all(&snap_dir).unwrap();
    fs::create_dir_all(&file_bundle_dir).unwrap();

    // Build v0 (initial local), v1, v2, and local file:// snapshot bytes.
    let v0_raw = build_snapshot_bytes(
        &build_dir,
        "demo-v0",
        "id,label,name\nn0,Entity,Initial Zero\nn1,Entity,Initial One\n",
        "src,dst,type,weight\nn0,n1,LINK,1.0\n",
    );
    let v0_path = snap_dir.join("initial-v0.rgraph");
    fs::write(&v0_path, &v0_raw).unwrap();

    let v1_raw = build_snapshot_bytes(
        &build_dir,
        "demo-v1",
        "id,label,name\nv1_a,Entity,V1 Alpha\nv1_b,Entity,V1 Beta\nv1_c,Entity,V1 Gamma\n",
        "src,dst,type,weight\nv1_a,v1_b,LINK,1.0\nv1_b,v1_c,LINK,1.0\n",
    );
    let v1_gz = gzip_bytes(&v1_raw);

    let v2_raw = build_snapshot_bytes(
        &build_dir,
        "demo-v2",
        "id,label,name\nv2_a,Entity,V2 Alpha\nv2_b,Entity,V2 Beta\nv2_c,Entity,V2 Gamma\nv2_d,Entity,V2 Delta\n",
        "src,dst,type,weight\nv2_a,v2_b,LINK,1.0\nv2_b,v2_c,LINK,1.0\nv2_c,v2_d,LINK,1.0\n",
    );
    let v2_gz = gzip_bytes(&v2_raw);
    let v2_raw_sha = sha256_hex(&v2_raw);

    // Prepare file:// bundle for second dataset ("local").
    let local_v0_path = snap_dir.join("local-v0.rgraph");
    fs::write(&local_v0_path, &v0_raw).unwrap();
    let local_v1_raw = build_snapshot_bytes(
        &build_dir,
        "local-v1",
        "id,label,name\nloc_x,Entity,Local X\nloc_y,Entity,Local Y\n",
        "src,dst,type,weight\nloc_x,loc_y,LINK,1.0\n",
    );
    let local_v1_gz = gzip_bytes(&local_v1_raw);
    fs::write(file_bundle_dir.join("local.rgraph.gz"), &local_v1_gz).unwrap();
    let local_manifest =
        build_manifest_json("local-v1", "local.rgraph", &local_v1_raw, "local.rgraph.gz", &local_v1_gz);
    let local_manifest_path = file_bundle_dir.join("manifest.json");
    fs::write(&local_manifest_path, local_manifest).unwrap();
    let file_manifest_url =
        format!("file:///{}", local_manifest_path.to_string_lossy().replace('\\', "/").trim_start_matches('/'));

    // Start local mock R2 HTTP server initially publishing v1.
    let mock_r2 = Arc::new(MockR2State { files: RwLock::new(HashMap::new()), artifact_downloads: AtomicUsize::new(0) });
    {
        let mut f = mock_r2.files.write().unwrap();
        f.insert("demo.rgraph.gz".into(), v1_gz.clone());
        f.insert(
            "manifest.json".into(),
            build_manifest_json("demo-v1", "demo.rgraph", &v1_raw, "demo.rgraph.gz", &v1_gz),
        );
    }
    let r2_router = Router::new().route("/bundle/{name}", get(mock_r2_get)).with_state(Arc::clone(&mock_r2));
    let r2_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock R2");
    let r2_addr = r2_listener.local_addr().unwrap();
    let r2_server = tokio::spawn(async move {
        let _ = axum::serve(r2_listener, r2_router).await;
    });
    let manifest_url = format!("http://{r2_addr}/bundle/manifest.json");

    // Start rgraphd with default dataset ("default") + second dataset ("local").
    let app_tok = "0123456789abcdef_sync_app_";
    let admin_tok = "0123456789abcdef_sync_adm_";
    let mut cfg = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        v0_path.clone(),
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
    cfg.snapshot_dir = snap_dir.clone();
    cfg.allow_file_sync = true;
    cfg.allow_private_sync_urls = true;
    let mut gc_def = GraphConfig::new("default", v0_path);
    gc_def.snapshot_dir = snap_dir.clone();
    gc_def.manifest_url = Some(manifest_url.clone());
    // Watcher polls every 1s so we test both manual POST /admin/sync and automatic background hot-reload!
    gc_def.sync_interval = Some(Duration::from_secs(1));

    let mut gc_local = GraphConfig::new("local", local_v0_path);
    gc_local.snapshot_dir = snap_dir.clone();
    gc_local.manifest_url = Some(file_manifest_url);

    cfg.graphs.insert("default".into(), gc_def);
    cfg.graphs.insert("local".into(), gc_local);

    let state = State::load(cfg).expect("load state");
    // Apply a CDC delta edge on v0 so we confirm sync hot-reload resets stale delta overlay.
    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let s2 = Arc::clone(&state);
    let server = tokio::spawn(async move {
        let _ = serve(s2, listener).await;
    });

    // 1. Non-admin rejected with 403 on GET/POST /admin/sync.
    assert_eq!(send_http(addr, "GET", "/admin/sync", Some(app_tok), None).await.status, 403);
    assert_eq!(send_http(addr, "POST", "/admin/sync", Some(app_tok), Some("{}")).await.status, 403);

    // 2. Wait for initial v1 sync (either triggered by background watcher at t=0 or manual POST /admin/sync).
    let mut v1_ready = false;
    for _ in 0..40 {
        let rz = send_http(addr, "GET", "/readyz", Some(app_tok), None).await;
        let rj: Value = serde_json::from_str(&rz.body).unwrap();
        if rj["snapshot"]["dataset"] == "demo-v1" {
            v1_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(v1_ready, "initial v1 manifest sync did not complete");
    assert_eq!(send_http(addr, "GET", "/nodes/v1_c", Some(app_tok), None).await.status, 200);

    // 3. Manual POST /admin/sync when SHA-256 is unchanged MUST skip without re-downloading!
    let dl_before_skip = mock_r2.artifact_downloads.load(Ordering::Relaxed);
    let skip_resp = send_http(addr, "POST", "/admin/sync", Some(admin_tok), Some("{}")).await;
    assert_eq!(skip_resp.status, 200, "{}", skip_resp.body);
    let skip_j: Value = serde_json::from_str(&skip_resp.body).unwrap();
    assert_eq!(skip_j["reloaded"], false);
    assert_eq!(skip_j["skipped"], true);
    assert_eq!(
        mock_r2.artifact_downloads.load(Ordering::Relaxed),
        dl_before_skip,
        "unchanged manifest must not re-download"
    );

    // Add a delta patch on v1 to confirm v2 sync clears stale delta overlay.
    let delta_add = send_http(
        addr,
        "POST",
        "/admin/delta",
        Some(admin_tok),
        Some(r#"{"addEdges":[{"from":"v1_c","to":"v1_a","type":"LINK"}]}"#),
    )
    .await;
    assert_eq!(delta_add.status, 200, "{}", delta_add.body);

    // 4. Publish v2 `.rgraph.gz` on mock R2 -> background watcher detects SHA-256 change & hot-reloads!
    {
        let mut f = mock_r2.files.write().unwrap();
        f.insert("demo.rgraph.gz".into(), v2_gz.clone());
        f.insert(
            "manifest.json".into(),
            build_manifest_json("demo-v2", "demo.rgraph", &v2_raw, "demo.rgraph.gz", &v2_gz),
        );
    }

    let mut v2_ready = false;
    for _ in 0..80 {
        let rz = send_http(addr, "GET", "/readyz", Some(app_tok), None).await;
        let rj: Value = serde_json::from_str(&rz.body).unwrap();
        if rj["snapshot"]["dataset"] == "demo-v2" {
            v2_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(v2_ready, "background sync watcher did not hot-reload v2");
    assert_eq!(send_http(addr, "GET", "/nodes/v2_d", Some(app_tok), None).await.status, 200);

    // Delta overlay must be cleared automatically on sync hot-reload.
    let delta_after: Value =
        serde_json::from_str(&send_http(addr, "GET", "/admin/delta", Some(admin_tok), None).await.body).unwrap();
    assert_eq!(delta_after["addedEdges"], 0);

    let st_v2: Value =
        serde_json::from_str(&send_http(addr, "GET", "/admin/sync", Some(admin_tok), None).await.body).unwrap();
    assert_eq!(st_v2["currentSha256"], v2_raw_sha);
    assert!(st_v2["syncCount"].as_u64().unwrap() >= 2);

    // 5. Tampered SHA-256 manifest on mock R2 MUST be rejected cleanly without breaking live v2!
    let tampered_manifest = json!({
        "schemaVersion": 1,
        "dataset": "demo-v3-tampered",
        "files": {
            "demo.rgraph.gz": {
                "sizeBytes": v1_gz.len(),
                "sha256": "0".repeat(64)
            }
        }
    });
    {
        let mut f = mock_r2.files.write().unwrap();
        f.insert("demo.rgraph.gz".into(), v1_gz.clone());
        f.insert("manifest.json".into(), serde_json::to_vec(&tampered_manifest).unwrap());
    }

    let bad_sync = send_http(addr, "POST", "/admin/sync", Some(admin_tok), Some("{}")).await;
    assert_eq!(bad_sync.status, 400, "tampered SHA-256 must fail with 400: {}", bad_sync.body);
    assert!(bad_sync.body.contains("SHA-256 mismatch"), "unexpected error: {}", bad_sync.body);
    let actual_v1_gz_sha = sha256_hex(&v1_gz);
    assert!(
        !bad_sync.body.contains(&actual_v1_gz_sha),
        "sync SHA-256 error must NOT leak computed digest (oracle): {}",
        bad_sync.body
    );

    // Live v2 snapshot must remain completely intact!
    let rz_after_tamper: Value =
        serde_json::from_str(&send_http(addr, "GET", "/readyz", Some(app_tok), None).await.body).unwrap();
    assert_eq!(rz_after_tamper["snapshot"]["dataset"], "demo-v2");
    assert_eq!(send_http(addr, "GET", "/nodes/v2_d", Some(app_tok), None).await.status, 200);

    // No `.part` or `.tmp` temp files left behind in snapshot_dir.
    for entry in fs::read_dir(&snap_dir).unwrap() {
        let path = entry.unwrap().path();
        let is_tmp =
            path.extension().is_some_and(|ext| ext.eq_ignore_ascii_case("part") || ext.eq_ignore_ascii_case("tmp"));
        assert!(!is_tmp, "leaked temp file: {}", path.display());
    }

    // 6. Test `file://` URL sync on named dataset `/v1/graphs/local/admin/sync`.
    let local_sync = send_http(addr, "POST", "/v1/graphs/local/admin/sync", Some(admin_tok), None).await;
    assert_eq!(local_sync.status, 200, "file:// sync failed: {}", local_sync.body);
    let local_j: Value = serde_json::from_str(&local_sync.body).unwrap();
    assert_eq!(local_j["dataset"], "local");
    assert_eq!(local_j["reloaded"], true);
    assert_eq!(local_j["snapshot"]["dataset"], "local-v1");
    assert_eq!(send_http(addr, "GET", "/v1/graphs/local/nodes/loc_y", Some(app_tok), None).await.status, 200);

    // 7. Corrupt gzip payload with VALID SHA-256 -> 400, live v2 intact, zero leaked files.
    let bad_gz = b"definitely-not-a-gzip-stream".to_vec();
    let bad_gz_manifest = json!({
        "schemaVersion": 1,
        "dataset": "corrupt-gz",
        "files": {
            "corrupt.rgraph.gz": { "sizeBytes": bad_gz.len(), "sha256": sha256_hex(&bad_gz) }
        }
    });
    {
        let mut f = mock_r2.files.write().unwrap();
        f.insert("corrupt.rgraph.gz".into(), bad_gz);
        f.insert("manifest.json".into(), serde_json::to_vec(&bad_gz_manifest).unwrap());
    }
    let bad_gz_resp = send_http(addr, "POST", "/admin/sync", Some(admin_tok), Some("{}")).await;
    assert_eq!(bad_gz_resp.status, 400, "corrupt gzip must return 400: {}", bad_gz_resp.body);
    assert!(bad_gz_resp.body.contains("gzip"), "unexpected error: {}", bad_gz_resp.body);

    // 8. Valid gzip wrapping INVALID RGRAPH01 magic with VALID SHA-256 -> 400, live v2 intact,
    //    and NO versioned `default-<sha12>.rgraph` file persisted on disk!
    let bad_rgraph_raw = b"NOT_RGRAPH01_MAGIC_PAYLOAD_BYTES".to_vec();
    let bad_rgraph_sha12 = sha256_hex(&bad_rgraph_raw)[..12].to_string();
    let bad_rgraph_gz = gzip_bytes(&bad_rgraph_raw);
    let bad_magic_manifest =
        build_manifest_json("bad-magic", "bad.rgraph", &bad_rgraph_raw, "bad.rgraph.gz", &bad_rgraph_gz);
    {
        let mut f = mock_r2.files.write().unwrap();
        f.insert("bad.rgraph.gz".into(), bad_rgraph_gz);
        f.insert("manifest.json".into(), bad_magic_manifest);
    }
    let bad_magic_resp = send_http(addr, "POST", "/admin/sync", Some(admin_tok), Some("{}")).await;
    assert_eq!(bad_magic_resp.status, 400, "invalid RGRAPH01 must return 400: {}", bad_magic_resp.body);
    assert!(bad_magic_resp.body.contains("RGRAPH01"), "unexpected error: {}", bad_magic_resp.body);
    assert!(
        !snap_dir.join(format!("default-{bad_rgraph_sha12}.rgraph")).exists(),
        "invalid snapshot must never be persisted to versioned filename"
    );

    // 9. Missing artifact (HTTP 404) -> 400, live v2 intact.
    let missing_manifest = json!({
        "schemaVersion": 1,
        "dataset": "missing-art",
        "files": {
            "does-not-exist.rgraph.gz": { "sizeBytes": 123, "sha256": "f".repeat(64) }
        }
    });
    {
        let mut f = mock_r2.files.write().unwrap();
        f.insert("manifest.json".into(), serde_json::to_vec(&missing_manifest).unwrap());
    }
    let missing_resp = send_http(addr, "POST", "/admin/sync", Some(admin_tok), Some("{}")).await;
    assert_eq!(missing_resp.status, 400, "404 artifact must return 400: {}", missing_resp.body);
    assert!(missing_resp.body.contains("404"), "expected 404 detail: {}", missing_resp.body);

    // Verify live v2 remained intact across all fault injections and zero temp files leaked.
    let rz_final: Value =
        serde_json::from_str(&send_http(addr, "GET", "/readyz", Some(app_tok), None).await.body).unwrap();
    assert_eq!(rz_final["snapshot"]["dataset"], "demo-v2");
    for entry in fs::read_dir(&snap_dir).unwrap() {
        let path = entry.unwrap().path();
        let is_tmp =
            path.extension().is_some_and(|ext| ext.eq_ignore_ascii_case("part") || ext.eq_ignore_ascii_case("tmp"));
        assert!(!is_tmp, "leaked temp file: {}", path.display());
    }

    server.abort();
    r2_server.abort();
    drop(state);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn sync_skips_matching_startup_snapshot_and_enforces_max_hot_quota() {
    let dir = std::env::temp_dir().join(format!("rgraph_sync_startup_quota_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let build_dir = dir.join("build");
    let snap_dir = dir.join("snaps");
    fs::create_dir_all(&build_dir).unwrap();
    fs::create_dir_all(&snap_dir).unwrap();

    let v1_raw = build_snapshot_bytes(
        &build_dir,
        "already-fresh",
        "id,label,name\na,Entity,Alpha\nb,Entity,Beta\n",
        "src,dst,type,weight\na,b,LINK,1.0\n",
    );
    let v1_gz = gzip_bytes(&v1_raw);
    let v1_path = snap_dir.join("already-fresh.rgraph");
    fs::write(&v1_path, &v1_raw).unwrap();

    // Oversized snapshot to verify HTTP 507 on sync when exceeding per-dataset `max_hot_bytes`.
    let big_snap = generate_synthetic(&SynthConfig {
        node_count: 4000,
        avg_degree: 8.0,
        hub_count: 1,
        seed: 55,
        include_attrs: false,
        dataset: "too-big-sync".into(),
        schema: None,
    });
    let big_path = build_dir.join("big.rgraph");
    write_snapshot(&big_snap, &big_path).unwrap();
    let big_raw = fs::read(&big_path).unwrap();
    let big_gz = gzip_bytes(&big_raw);

    let mock_r2 = Arc::new(MockR2State { files: RwLock::new(HashMap::new()), artifact_downloads: AtomicUsize::new(0) });
    {
        let mut f = mock_r2.files.write().unwrap();
        f.insert("already-fresh.rgraph.gz".into(), v1_gz.clone());
        f.insert(
            "manifest.json".into(),
            build_manifest_json("already-fresh", "already-fresh.rgraph", &v1_raw, "already-fresh.rgraph.gz", &v1_gz),
        );
    }
    let r2_router = Router::new().route("/bundle/{name}", get(mock_r2_get)).with_state(Arc::clone(&mock_r2));
    let r2_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock R2");
    let r2_addr = r2_listener.local_addr().unwrap();
    let r2_server = tokio::spawn(async move {
        let _ = axum::serve(r2_listener, r2_router).await;
    });
    let manifest_url = format!("http://{r2_addr}/bundle/manifest.json");

    let admin_tok = "0123456789abcdef_quota_adm";
    let mut cfg = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        v1_path,
        vec![Client {
            name: "ops".into(),
            token: admin_tok.into(),
            admin: true,
            max_searches: Some(4),
            interactive: true,
            allowed_graphs: None,
        }],
    );
    cfg.snapshot_dir = snap_dir.clone();
    cfg.manifest_url = Some(manifest_url);
    cfg.allow_private_sync_urls = true;
    // Allow tiny v1, reject 4000-node big_snap.
    cfg.max_hot_bytes = Some(16_384);

    let state = State::load(cfg).expect("load state");
    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let s2 = Arc::clone(&state);
    let server = tokio::spawn(async move {
        let _ = serve(s2, listener).await;
    });

    // 1. Fresh startup with identical local snapshot MUST skip download (0 artifact GETs)!
    let skip_resp = send_http(addr, "POST", "/admin/sync", Some(admin_tok), Some("{}")).await;
    assert_eq!(skip_resp.status, 200, "{}", skip_resp.body);
    let skip_j: Value = serde_json::from_str(&skip_resp.body).unwrap();
    assert_eq!(skip_j["reloaded"], false);
    assert_eq!(skip_j["skipped"], true);
    assert_eq!(
        mock_r2.artifact_downloads.load(Ordering::Relaxed),
        0,
        "startup snapshot matching manifest SHA-256 must skip download completely"
    );

    // 2. Oversized snapshot published to manifest -> 507 out_of_memory, live snapshot intact,
    //    no versioned file persisted!
    let big_sha12 = sha256_hex(&big_raw)[..12].to_string();
    {
        let mut f = mock_r2.files.write().unwrap();
        f.insert("big.rgraph.gz".into(), big_gz.clone());
        f.insert("manifest.json".into(), build_manifest_json("big", "big.rgraph", &big_raw, "big.rgraph.gz", &big_gz));
    }
    let oom_resp = send_http(addr, "POST", "/admin/sync", Some(admin_tok), Some("{}")).await;
    assert_eq!(oom_resp.status, 507, "oversized synced snapshot must return 507: {}", oom_resp.body);
    assert!(!snap_dir.join(format!("default-{big_sha12}.rgraph")).exists());
    let rz: Value = serde_json::from_str(&send_http(addr, "GET", "/readyz", Some(admin_tok), None).await.body).unwrap();
    assert_eq!(rz["snapshot"]["dataset"], "already-fresh");

    server.abort();
    r2_server.abort();
    drop(state);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn sync_security_blocks_file_ssrf_gzip_bomb_and_redacts_secrets() {
    let dir = std::env::temp_dir().join(format!("rgraph_sync_sec_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let build_dir = dir.join("build");
    let snap_dir = dir.join("snaps");
    fs::create_dir_all(&build_dir).unwrap();
    fs::create_dir_all(&snap_dir).unwrap();

    let v0_raw = build_snapshot_bytes(
        &build_dir,
        "sec-v0",
        "id,label,name\na,Entity,Alpha\nb,Entity,Beta\n",
        "src,dst,type,weight\na,b,LINK,1.0\n",
    );
    let v0_path = snap_dir.join("sec-v0.rgraph");
    fs::write(&v0_path, &v0_raw).unwrap();

    // Create a 2 MiB all-zero gzip bomb (~2 KiB compressed).
    let bomb_raw = vec![0u8; 2 << 20];
    let bomb_gz = gzip_bytes(&bomb_raw);
    let bomb_manifest = json!({
        "schemaVersion": 1,
        "dataset": "bomb",
        "files": {
            "bomb.rgraph.gz": {
                "sizeBytes": bomb_gz.len(),
                "sha256": sha256_hex(&bomb_gz)
            }
        }
    });

    let mock_r2 = Arc::new(MockR2State { files: RwLock::new(HashMap::new()), artifact_downloads: AtomicUsize::new(0) });
    {
        let mut f = mock_r2.files.write().unwrap();
        f.insert("bomb.rgraph.gz".into(), bomb_gz);
        f.insert("manifest.json".into(), serde_json::to_vec(&bomb_manifest).unwrap());
    }
    let r2_router = Router::new().route("/bundle/{name}", get(mock_r2_get)).with_state(Arc::clone(&mock_r2));
    let r2_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock R2");
    let r2_addr = r2_listener.local_addr().unwrap();
    let r2_server = tokio::spawn(async move {
        let _ = axum::serve(r2_listener, r2_router).await;
    });

    // 1. Default secure Config (allow_file_sync=false, allow_private_sync_urls=false) rejects both file:// and loopback SSRF.
    let admin_tok = "0123456789abcdef_sec_adm__";
    let mut sec_cfg = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        v0_path.clone(),
        vec![Client {
            name: "ops".into(),
            token: admin_tok.into(),
            admin: true,
            max_searches: Some(4),
            interactive: true,
            allowed_graphs: None,
        }],
    );
    sec_cfg.snapshot_dir = snap_dir.clone();
    sec_cfg.max_body_bytes = 512;
    let sec_state = State::load(sec_cfg).expect("load sec state");
    let sec_listener = bind(&sec_state).await.expect("bind");
    let sec_addr = sec_listener.local_addr().unwrap();
    let s1 = Arc::clone(&sec_state);
    let sec_server = tokio::spawn(async move {
        let _ = serve(s1, sec_listener).await;
    });

    // file:// disabled by default.
    let file_url = format!("file:///{}", v0_path.to_string_lossy().replace('\\', "/").trim_start_matches('/'));
    let file_rej = send_http(
        sec_addr,
        "POST",
        "/admin/sync",
        Some(admin_tok),
        Some(&json!({ "manifestUrl": file_url }).to_string()),
    )
    .await;
    assert_eq!(file_rej.status, 400, "file:// must be disabled by default: {}", file_rej.body);
    assert!(file_rej.body.contains("allow_file_sync"), "{}", file_rej.body);

    // Loopback HTTP URL blocked by SSRF check AND query token redacted from status + error!
    let secret_url = format!("http://user:topsecret@{r2_addr}/bundle/manifest.json?token=supersecret123");
    let ssrf_rej = send_http(
        sec_addr,
        "POST",
        "/admin/sync",
        Some(admin_tok),
        Some(&json!({ "manifestUrl": secret_url }).to_string()),
    )
    .await;
    assert_eq!(ssrf_rej.status, 400, "loopback SSRF must be rejected: {}", ssrf_rej.body);
    assert!(!ssrf_rej.body.contains("topsecret"), "error leaked password: {}", ssrf_rej.body);
    assert!(!ssrf_rej.body.contains("supersecret123"), "error leaked query token: {}", ssrf_rej.body);

    let sync_status = send_http(sec_addr, "GET", "/admin/sync", Some(admin_tok), None).await;
    assert_eq!(sync_status.status, 200);
    assert!(!sync_status.body.contains("topsecret"), "SyncStatus leaked password: {}", sync_status.body);
    assert!(!sync_status.body.contains("supersecret123"), "SyncStatus leaked query token: {}", sync_status.body);

    // Oversized POST /admin/sync returns JSON ErrorResponse 413 (not plain text).
    let huge_sync = format!("{{\"manifestUrl\":\"https://example.com/{}\"}}", "a".repeat(800));
    let sync_413 = send_http(sec_addr, "POST", "/admin/sync", Some(admin_tok), Some(&huge_sync)).await;
    assert_eq!(sync_413.status, 413, "expected 413: {}", sync_413.body);
    let sync_413_j: Value = serde_json::from_str(&sync_413.body).expect("413 must be JSON ErrorResponse");
    assert_eq!(sync_413_j["error"], "payload_too_large");

    sec_server.abort();
    drop(sec_state);

    // 2. Gzip bomb cap: with max_sync_download_bytes = 64 KiB, 2 MiB decompressed output fails immediately
    //    and leaves zero leaked temp files.
    let mut bomb_cfg = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        v0_path,
        vec![Client {
            name: "ops".into(),
            token: admin_tok.into(),
            admin: true,
            max_searches: Some(4),
            interactive: true,
            allowed_graphs: None,
        }],
    );
    bomb_cfg.snapshot_dir = snap_dir.clone();
    bomb_cfg.allow_private_sync_urls = true;
    bomb_cfg.max_sync_download_bytes = 64 * 1024;
    bomb_cfg.manifest_url = Some(format!("http://{r2_addr}/bundle/manifest.json"));

    let bomb_state = State::load(bomb_cfg).expect("load bomb state");
    let bomb_listener = bind(&bomb_state).await.expect("bind");
    let bomb_addr = bomb_listener.local_addr().unwrap();
    let s2 = Arc::clone(&bomb_state);
    let bomb_server = tokio::spawn(async move {
        let _ = serve(s2, bomb_listener).await;
    });

    let bomb_resp = send_http(bomb_addr, "POST", "/admin/sync", Some(admin_tok), Some("{}")).await;
    assert_eq!(bomb_resp.status, 400, "gzip bomb must fail with 400: {}", bomb_resp.body);
    assert!(bomb_resp.body.contains("exceeds maximum allowed size"), "{}", bomb_resp.body);

    for entry in fs::read_dir(&snap_dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy();
        assert!(!name.starts_with(".sync-"), "leaked temp file after gzip bomb: {}", path.display());
    }

    bomb_server.abort();
    r2_server.abort();
    drop(bomb_state);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn sync_supports_evict_then_warm_and_hybrid_mode() {
    use rgraph_service::{ReloadStrategy, StorageMode};

    let dir = std::env::temp_dir().join(format!("rgraph_sync_m1c_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let snap_dir = dir.join("snaps");
    fs::create_dir_all(&snap_dir).expect("mkdir snaps");

    let snap_v0 = generate_synthetic(&SynthConfig {
        node_count: 20,
        avg_degree: 3.0,
        hub_count: 0,
        seed: 11,
        include_attrs: false,
        dataset: "v0-hyb".into(),
        schema: None,
    });
    let snap_v1 = generate_synthetic(&SynthConfig {
        node_count: 30,
        avg_degree: 3.0,
        hub_count: 0,
        seed: 22,
        include_attrs: false,
        dataset: "v1-hyb".into(),
        schema: None,
    });
    let v0_path = snap_dir.join("v0.rgraph");
    write_snapshot(&snap_v0, &v0_path).expect("write v0");
    let v1_src_path = dir.join("v1.src.rgraph");
    write_snapshot(&snap_v1, &v1_src_path).expect("write v1");
    let v1_raw = fs::read(&v1_src_path).expect("read v1");
    let v1_gz = gzip_bytes(&v1_raw);
    let manifest = build_manifest_json("v1-hyb", "v1.rgraph", &v1_raw, "v1.rgraph.gz", &v1_gz);

    let mut files = HashMap::new();
    files.insert("manifest.json".to_string(), manifest);
    files.insert("v1.rgraph.gz".to_string(), v1_gz);
    let r2_state = Arc::new(MockR2State { files: RwLock::new(files), artifact_downloads: AtomicUsize::new(0) });
    let r2_app = Router::new().route("/bundle/{name}", get(mock_r2_get)).with_state(Arc::clone(&r2_state));
    let r2_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock r2");
    let r2_addr = r2_listener.local_addr().unwrap();
    let r2_server = tokio::spawn(async move {
        let _ = axum::serve(r2_listener, r2_app).await;
    });

    let admin_tok = "sync_m1c_admin_token_012345";
    let mut cfg = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        v0_path,
        vec![Client {
            name: "ops".into(),
            token: admin_tok.into(),
            admin: true,
            max_searches: Some(4),
            interactive: true,
            allowed_graphs: None,
        }],
    );
    cfg.snapshot_dir = snap_dir.clone();
    cfg.allow_private_sync_urls = true;
    cfg.trusted_open = true;
    cfg.storage_mode = StorageMode::Hybrid;
    cfg.reload_strategy = ReloadStrategy::EvictThenWarm;
    cfg.dense_permits = Some(0);
    cfg.manifest_url = Some(format!("http://{r2_addr}/bundle/manifest.json"));

    let state = State::load(cfg).expect("load hybrid evict_then_warm sync state");
    let listener = bind(&state).await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn({
        let s = Arc::clone(&state);
        async move {
            let _ = serve(s, listener).await;
        }
    });

    let r = send_http(addr, "POST", "/admin/sync", Some(admin_tok), Some("{}")).await;
    assert_eq!(r.status, 200, "sync failed: {}", r.body);
    let j: Value = serde_json::from_str(&r.body).unwrap();
    assert_eq!(j["reloaded"], true, "{j}");
    assert_eq!(j["snapshot"]["dataset"], "v1-hyb", "{j}");

    srv.abort();
    r2_server.abort();
    drop(state);
    let _ = fs::remove_dir_all(&dir);
}
