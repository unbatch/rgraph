//! Contract tests for Web Graph Explorer v2 (`GET /`).

use std::error::Error;
use std::net::SocketAddr;
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use rgraph_core::ingest::{SynthConfig, generate_synthetic};
use rgraph_service::{AuditSink, Config, State, bind, serve};

struct HttpResp {
    status: u16,
    headers: String,
    body: String,
}

async fn send_get(addr: SocketAddr, path: &str) -> Result<HttpResp, Box<dyn Error>> {
    let mut stream = TcpStream::connect(addr).await?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await?;
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body_raw) = text.split_once("\r\n\r\n").ok_or("missing HTTP header/body separator")?;
    let status_str =
        head.lines().next().and_then(|line| line.split_whitespace().nth(1)).ok_or("missing HTTP status code")?;
    let status: u16 = status_str.parse()?;
    let body = if head.to_ascii_lowercase().contains("transfer-encoding: chunked") {
        decode_chunked(body_raw)
    } else {
        body_raw.to_string()
    };
    Ok(HttpResp { status, headers: head.to_string(), body })
}

fn decode_chunked(mut s: &str) -> String {
    let mut out = String::new();
    while let Some((len_hex, rest)) = s.split_once("\r\n") {
        let len = usize::from_str_radix(len_hex.trim(), 16).unwrap_or(0);
        if len == 0 {
            break;
        }
        if rest.len() < len + 2 {
            break;
        }
        out.push_str(&rest[..len]);
        s = &rest[len + 2..];
    }
    out
}

async fn start_test_server() -> Result<(SocketAddr, tokio::task::JoinHandle<()>), Box<dyn Error>> {
    let snap = generate_synthetic(&SynthConfig {
        node_count: 32,
        avg_degree: 4.0,
        hub_count: 1,
        seed: 42,
        include_attrs: true,
        dataset: "explorer-v2-test".into(),
        schema: None,
    });
    let bind_addr: SocketAddr = "127.0.0.1:0".parse()?;
    let mut cfg = Config::new(bind_addr, "explorer_v2.rgraph".into(), Vec::new());
    cfg.allow_anonymous = true;
    cfg.audit = AuditSink::Discard;
    let state = State::from_snapshot(cfg, snap, None)?;
    let listener = bind(&state).await?;
    let addr = listener.local_addr()?;
    let server_state = Arc::clone(&state);
    let handle = tokio::spawn(async move {
        let _ = serve(server_state, listener).await;
    });
    Ok((addr, handle))
}

#[tokio::test]
async fn explorer_v2_serves_strict_security_headers_and_zero_external_urls() -> Result<(), Box<dyn Error>> {
    let (addr, server) = start_test_server().await?;
    let resp = send_get(addr, "/").await?;
    server.abort();

    assert_eq!(resp.status, 200, "GET / must return 200 OK");
    let hdrs = resp.headers.to_ascii_lowercase();
    assert!(hdrs.contains("content-type: text/html; charset=utf-8"), "headers: {}", resp.headers);
    assert!(hdrs.contains("content-security-policy:"), "missing CSP: {}", resp.headers);
    assert!(hdrs.contains("default-src 'none'"), "CSP must lock default-src 'none': {}", resp.headers);
    assert!(hdrs.contains("script-src 'unsafe-inline'"), "CSP missing script-src: {}", resp.headers);
    assert!(hdrs.contains("style-src 'unsafe-inline'"), "CSP missing style-src: {}", resp.headers);
    assert!(hdrs.contains("img-src 'self' data: blob:"), "CSP missing img-src blob support: {}", resp.headers);
    assert!(hdrs.contains("connect-src 'self'"), "CSP missing connect-src 'self': {}", resp.headers);
    assert!(hdrs.contains("frame-ancestors 'none'"), "CSP missing frame-ancestors 'none': {}", resp.headers);
    assert!(hdrs.contains("base-uri 'none'"), "CSP missing base-uri 'none': {}", resp.headers);
    assert!(hdrs.contains("object-src 'none'"), "CSP missing object-src 'none': {}", resp.headers);
    assert!(hdrs.contains("form-action 'none'"), "CSP missing form-action 'none': {}", resp.headers);
    assert!(hdrs.contains("x-content-type-options: nosniff"), "missing nosniff: {}", resp.headers);
    assert!(hdrs.contains("x-frame-options: deny"), "missing X-Frame-Options DENY: {}", resp.headers);
    assert!(hdrs.contains("referrer-policy: no-referrer"), "missing Referrer-Policy: {}", resp.headers);

    let lower = resp.body.to_ascii_lowercase();
    assert!(resp.body.contains("<!DOCTYPE html>"));
    assert!(resp.body.contains("<title>rgraph Explorer</title>"));
    assert!(!lower.contains("http://"), "explorer.html must contain zero http:// external URLs");
    assert!(!lower.contains("https://"), "explorer.html must contain zero https:// external URLs");
    assert!(!lower.contains("<script src="), "explorer.html must contain zero external <script> tags");
    let link_tags: Vec<&str> = lower
        .split("<link")
        .skip(1)
        .filter(|rest| rest.starts_with(|c: char| c.is_ascii_whitespace() || c == '>'))
        .map(|rest| rest.split_once('>').map_or(rest, |(tag, _)| tag))
        .collect();
    assert!(!link_tags.is_empty(), "explorer.html must include an inline SVG favicon <link rel=\"icon\"> tag");
    for tag in &link_tags {
        assert!(
            tag.matches("rel=").count() == 1
                && tag.matches("href=").count() == 1
                && tag.contains("rel=\"icon\"")
                && tag.contains("href=\"data:image/svg+xml,"),
            "every <link> tag in explorer.html must be an inline SVG data-URI favicon (no external <link> tags), found: <link{tag}>"
        );
    }
    assert!(!lower.contains("@import"), "explorer.html must contain zero CSS @import rules");

    let script = resp
        .body
        .split_once("<script>")
        .and_then(|(_, rest)| rest.rsplit_once("</script>"))
        .map(|(s, _)| s)
        .ok_or("missing inline <script> block")?;
    assert!(!script.contains(".innerHTML"), "inline script must not use innerHTML (use textContent/DOM helpers)");
    Ok(())
}

#[tokio::test]
async fn explorer_v2_exposes_export_filter_temporal_inspector_and_auth_controls() -> Result<(), Box<dyn Error>> {
    let (addr, server) = start_test_server().await?;
    let resp = send_get(addr, "/").await?;
    let auth_me = send_get(addr, "/auth/me").await?;
    server.abort();

    assert_eq!(resp.status, 200);
    assert_eq!(auth_me.status, 404, "default rgraphd without auth feature returns 404 for /auth/me");
    let html = &resp.body;

    // 1. Subgraph Export Toolbar (PNG / SVG / CSV / JSON) + CSV formula-injection & XML/PNG guards
    for marker in [
        "id=\"exportPngBtn\"",
        "id=\"exportSvgBtn\"",
        "id=\"exportCsvBtn\"",
        "id=\"exportJsonBtn\"",
        "rgraph-subgraph-",
        "MAX_EXPORT_DIM = 2048",
        "off.width = 0;",
        "image/png",
        "image/svg+xml;charset=utf-8",
        "text/csv;charset=utf-8",
        "application/json;charset=utf-8",
        "function sanitizeCsvCell(",
        "if (typeof val === 'number')",
        "/^[\\t\\r\\n]|^\\s*[=+\\-@|]/",
        "function escapeXml(",
        "\\u0000-\\u0008",
        "function safeCoord(",
        ".replace(/\\.{2,}/g, '.')",
    ] {
        assert!(html.contains(marker), "missing export/sanitization marker: {marker}");
    }

    // 2. Client-side Visual Filter Bar & Dual-Thumb Temporal Range Slider (incl. zIndex deadlock & components guard)
    for marker in [
        "id=\"visualFilterBar\"",
        "id=\"vfEdgeTypes\"",
        "id=\"vfTsMin\"",
        "id=\"vfTsMax\"",
        "id=\"vfTsReadout\"",
        "id=\"vfApplyTsBtn\"",
        "id=\"vfMinAmt\"",
        "id=\"vfAmtReadout\"",
        "id=\"vfModeBtn\"",
        "id=\"restoreHiddenBtn\"",
        "id=\"vfResetBtn\"",
        "function calibrateVisualFilters(",
        "minEl.style.zIndex = '4'",
        "state.mode === 'components'",
    ] {
        assert!(html.contains(marker), "missing visual filter marker: {marker}");
    }

    // 3. Temporal Cycles inputs (matching pair/yens)
    for marker in [
        "TEMPORAL_MODES = new Set(['pair', 'yens', 'cycles'])",
        "id=\"fMonotonic\"",
        "id=\"fMaxGap\"",
        "function attachTemporal(",
        "graphApi('/paths/cycles'",
    ] {
        assert!(html.contains(marker), "missing temporal cycles marker: {marker}");
    }

    // 4. Inspector v2 (filtered degree breakdown + live refresh + pivot actions + Unhide toggle + edge UTC/amount/weight)
    for marker in [
        "function computeNodeDegreeBreakdown(",
        "vis.matchingEdgeKeys.has(e.key)",
        "function refreshInspectorIfNodeSelected(",
        "id: 'actPinNode'",
        "id: 'actHideNode'",
        "Unhide Node",
        "id: 'actCopyRef'",
        "id: 'actCopyJson'",
        "id: 'actAddMeet'",
        "id: 'actRunPpr'",
        "id: 'actCopyEdgeJson'",
        "function formatUtcTimestamp(",
        "Visible Degree Breakdown",
    ] {
        assert!(html.contains(marker), "missing inspector v2 marker: {marker}");
    }

    // 5. Graceful unbatch-auth session indicator (/auth/me + /auth/logout error check + CSRF header on api())
    for marker in [
        "id=\"authUserWrap\"",
        "id=\"authUserBadge\"",
        "id=\"authLogoutBtn\"",
        "function probeAuthSession(",
        "fetch('/auth/me'",
        "credentials: 'same-origin'",
        "fetch('/auth/logout'",
        "const headers = { 'X-Requested-With': 'fetch' };",
        "if (!resp.ok)",
        "Logout failed",
    ] {
        assert!(html.contains(marker), "missing auth/CSRF marker: {marker}");
    }

    // 6. Preserved v1 UX (10 tabs, theme toggle, bearer token, DOT/Mermaid)
    for mode in ["expand", "pair", "yens", "shortest", "pattern", "reach", "meet", "cycles", "ppr", "components"] {
        let attr = format!("data-mode=\"{mode}\"");
        assert!(html.contains(&attr), "missing query tab {attr}");
    }
    for marker in ["id=\"themeBtn\"", "id=\"tokenInput\"", "id=\"copyDotBtn\"", "id=\"copyMmdBtn\""] {
        assert!(html.contains(marker), "missing preserved v1 control: {marker}");
    }
    assert!(html.contains("grid-template-columns: minmax(0, 1fr) minmax(0, 1fr);"), "missing .row minmax(0, 1fr)");

    Ok(())
}
