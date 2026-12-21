//! End-to-end integration tests for `rgraph_service::auth` (`--features auth`).

#![cfg(feature = "auth")]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration test harness helpers panic on setup and assertion failures"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use unbatch_auth::crypto::now_unix_secs;
use unbatch_auth::providers::local::hash_password;
use unbatch_auth::{Amr, AuthMethod, MasterKey, Principal, RequestContext, SecretString, UserRecord};

use rgraph_service::auth::{
    AclPolicy, AuthSectionConfig, ResolvedAuthIdentity, ResolvedAuthMethod, RgraphAuthRuntime, map_principal_acl,
};

static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(1);

fn temp_file_path(label: &str, ext: &str) -> PathBuf {
    let id = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    std::env::temp_dir().join(format!("rgraph-auth-test-{pid}-{id}-{label}.{ext}"))
}

struct HttpResp {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl HttpResp {
    fn cookie_value(&self, cookie_name: &str) -> Option<String> {
        let prefix = format!("{cookie_name}=");
        for (k, v) in &self.headers {
            if k.eq_ignore_ascii_case("set-cookie")
                && let Some(rest) = v.strip_prefix(&prefix)
            {
                let val = rest.split(';').next().unwrap_or("");
                if !val.is_empty() {
                    return Some(val.to_string());
                }
            }
        }
        None
    }
}

async fn send_http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    extra_headers: &[(&str, &str)],
    body: Option<&str>,
) -> HttpResp {
    let stream = TcpStream::connect(addr).await.expect("connect to test auth server");
    let payload = body.unwrap_or("");
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    for (k, v) in extra_headers {
        let _ = write!(req, "{k}: {v}\r\n");
    }
    if body.is_some() {
        req.push_str("Content-Type: application/json\r\n");
        let _ = write!(req, "Content-Length: {}\r\n", payload.len());
    }
    req.push_str("\r\n");
    req.push_str(payload);

    let (mut rd, mut wr) = stream.into_split();
    let write_fut = async {
        wr.write_all(req.as_bytes()).await.expect("write request");
    };
    let mut raw = Vec::new();
    let read_fut = async {
        rd.read_to_end(&mut raw).await.expect("read response");
    };
    tokio::join!(write_fut, read_fut);

    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body_raw) = text.split_once("\r\n\r\n").expect("valid HTTP response");
    let mut lines = head.lines();
    let status_line = lines.next().expect("status line");
    let status: u16 = status_line.split_whitespace().nth(1).expect("status code").parse().expect("u16 status");
    let mut headers = Vec::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.push((k.trim().to_string(), v.trim().to_string()));
        }
    }
    HttpResp { status, headers, body: body_raw.to_string() }
}

async fn spawn_auth_server(runtime: &RgraphAuthRuntime) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local_addr");
    let router = runtime.mount_routes(axum::Router::new());
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await;
    });
    (addr, handle)
}

fn base_auth_config(store_path: Option<PathBuf>, cef_file: Option<PathBuf>) -> AuthSectionConfig {
    let mut group_graphs = BTreeMap::new();
    group_graphs.insert("analysts".to_string(), vec!["procurement".to_string()]);
    group_graphs.insert("all-readers".to_string(), vec!["*".to_string()]);

    AuthSectionConfig {
        enabled: true,
        mount_prefix: "/auth".to_string(),
        store_path,
        cookie_secure: false,
        cookie_name: "rgraph_session".to_string(),
        idle_timeout_secs: 3_600,
        absolute_timeout_secs: 43_200,
        allowed_origins: vec!["http://localhost".to_string()],
        allow_any_origin_insecure: false,
        master_key_env: None,
        bootstrap_admin_username: None,
        bootstrap_admin_password_env: None,
        api_token_prefix: "rg_".to_string(),
        oidc_providers: Vec::new(),
        ldap_providers: Vec::new(),
        cef_audit_file: cef_file,
        acl: AclPolicy {
            admin_groups: vec!["graph-admins".to_string()],
            admin_roles: vec!["admin".to_string()],
            group_graphs,
            default_graphs: Vec::new(),
            allow_cookie_sessions: true,
        },
    }
}

async fn create_local_user(
    runtime: &RgraphAuthRuntime,
    id: &str,
    username: &str,
    password: &str,
    roles: &[&str],
    groups: &[&str],
) {
    let mut user = UserRecord::new(id, username, now_unix_secs());
    user.password_hash = Some(hash_password(SecretString::new(password)).await.expect("hash password"));
    for r in roles {
        user.roles.insert((*r).to_string());
    }
    for g in groups {
        user.groups.insert((*g).to_string());
    }
    runtime.service().users().create_user(user).await.expect("create user");
}

async fn verify_session_and_csrf_flow(
    runtime: &RgraphAuthRuntime,
    addr: SocketAddr,
    peer_ip: Option<IpAddr>,
) -> String {
    let login_body = r#"{"username":"admin","password":"AdminBootstrap!2026"}"#;
    let login_resp = send_http(
        addr,
        "POST",
        "/auth/login",
        &[("Origin", "http://localhost"), ("X-Requested-With", "rgraph-test")],
        Some(login_body),
    )
    .await;
    assert_eq!(login_resp.status, 200, "bootstrap admin login failed: {}", login_resp.body);
    let admin_cookie = login_resp.cookie_value("rgraph_session").expect("rgraph_session cookie must be set");

    let mut ok_headers = HeaderMap::new();
    ok_headers.insert(header::COOKIE, HeaderValue::from_str(&format!("rgraph_session={admin_cookie}")).unwrap());
    ok_headers.insert(header::ORIGIN, HeaderValue::from_static("http://localhost"));
    ok_headers.insert("x-requested-with", HeaderValue::from_static("rgraph-test"));

    let admin_id = runtime
        .authenticate_request(&ok_headers, &Method::POST, true, peer_ip)
        .await
        .expect("cookie + CSRF POST must succeed")
        .expect("identity must be present");
    assert_eq!(admin_id.client_name, "admin");
    assert!(admin_id.admin);
    assert!(!admin_id.is_api_token);
    assert_eq!(admin_id.auth_method, ResolvedAuthMethod::Local);
    assert!(admin_id.session_id.is_some());
    assert!(admin_id.allowed_graphs.is_none());
    assert!(admin_id.can_access_graph("procurement"));
    assert!(admin_id.can_access_graph("secret_graph"));

    // Missing CSRF header on POST -> 403 Forbidden.
    let mut no_csrf_headers = HeaderMap::new();
    no_csrf_headers.insert(header::COOKIE, HeaderValue::from_str(&format!("rgraph_session={admin_cookie}")).unwrap());
    no_csrf_headers.insert(header::ORIGIN, HeaderValue::from_static("http://localhost"));
    let csrf_err = runtime
        .authenticate_request(&no_csrf_headers, &Method::POST, false, peer_ip)
        .await
        .expect_err("missing CSRF header on POST must fail closed");
    assert_eq!(csrf_err.status, StatusCode::FORBIDDEN);

    // Wrong Origin on POST -> 403 Forbidden.
    let mut evil_origin = HeaderMap::new();
    evil_origin.insert(header::COOKIE, HeaderValue::from_str(&format!("rgraph_session={admin_cookie}")).unwrap());
    evil_origin.insert(header::ORIGIN, HeaderValue::from_static("https://evil.example"));
    evil_origin.insert("x-requested-with", HeaderValue::from_static("rgraph-test"));
    let evil_err = runtime
        .authenticate_request(&evil_origin, &Method::POST, false, peer_ip)
        .await
        .expect_err("disallowed Origin must fail closed");
    assert_eq!(evil_err.status, StatusCode::FORBIDDEN);

    // M1 regression: invalid cookie on POST without CSRF returns 403 (CSRF checked BEFORE session lookup).
    let mut forged_no_csrf = HeaderMap::new();
    forged_no_csrf.insert(header::COOKIE, HeaderValue::from_static("rgraph_session=bogus_invalid_cookie"));
    forged_no_csrf.insert(header::ORIGIN, HeaderValue::from_static("http://localhost"));
    let forged_csrf_err = runtime
        .authenticate_request(&forged_no_csrf, &Method::POST, false, peer_ip)
        .await
        .expect_err("CSRF must fail closed before session lookup");
    assert_eq!(forged_csrf_err.status, StatusCode::FORBIDDEN);

    // Safe GET with session cookie works without CSRF header.
    let get_id = runtime
        .authenticate_request(&no_csrf_headers, &Method::GET, false, peer_ip)
        .await
        .expect("safe GET with cookie must succeed")
        .expect("identity present");
    assert_eq!(get_id.client_name, "admin");
    admin_cookie
}

async fn verify_group_acl_fail_closed(
    runtime: &RgraphAuthRuntime,
    addr: SocketAddr,
    peer_ip: Option<IpAddr>,
) -> (String, String) {
    create_local_user(runtime, "u-analyst", "alice", "AnalystPass!2026", &[], &["Analysts"]).await;
    let alice_login = send_http(
        addr,
        "POST",
        "/auth/login",
        &[("Origin", "http://localhost"), ("X-Requested-With", "rgraph-test")],
        Some(r#"{"username":"alice","password":"AnalystPass!2026"}"#),
    )
    .await;
    assert_eq!(alice_login.status, 200, "alice login failed: {}", alice_login.body);
    let alice_cookie = alice_login.cookie_value("rgraph_session").expect("alice session cookie");

    let mut alice_headers = HeaderMap::new();
    alice_headers.insert(header::COOKIE, HeaderValue::from_str(&format!("rgraph_session={alice_cookie}")).unwrap());
    let alice_id = runtime
        .authenticate_request(&alice_headers, &Method::GET, false, peer_ip)
        .await
        .expect("alice GET must succeed")
        .expect("alice identity");
    assert!(!alice_id.admin);
    assert_eq!(alice_id.allowed_graphs, Some(vec!["procurement".to_string()]));
    assert!(alice_id.can_access_graph("procurement"));
    assert!(!alice_id.can_access_graph("secret_graph"));

    let alice_admin_err = runtime
        .authenticate_request(&alice_headers, &Method::GET, true, peer_ip)
        .await
        .expect_err("non-admin must be denied require_admin");
    assert_eq!(alice_admin_err.status, StatusCode::FORBIDDEN);

    create_local_user(runtime, "u-nogroup", "bob", "NoGroupPass!2026", &[], &["unmapped-team"]).await;
    let bob_login = send_http(
        addr,
        "POST",
        "/auth/login",
        &[("Origin", "http://localhost"), ("X-Requested-With", "rgraph-test")],
        Some(r#"{"username":"bob","password":"NoGroupPass!2026"}"#),
    )
    .await;
    assert_eq!(bob_login.status, 200);
    let bob_cookie = bob_login.cookie_value("rgraph_session").expect("bob cookie");
    let mut bob_headers = HeaderMap::new();
    bob_headers.insert(header::COOKIE, HeaderValue::from_str(&format!("rgraph_session={bob_cookie}")).unwrap());
    let bob_id = runtime
        .authenticate_request(&bob_headers, &Method::GET, false, peer_ip)
        .await
        .expect("bob authenticates")
        .expect("bob identity");
    assert!(!bob_id.admin);
    assert_eq!(bob_id.allowed_graphs, Some(Vec::new()));
    assert!(!bob_id.can_access_graph("procurement"));
    assert!(!bob_id.can_access_graph("default"));
    (alice_cookie, bob_cookie)
}

async fn verify_api_token_scopes(
    runtime: &RgraphAuthRuntime,
    admin_cookie: &str,
    alice_cookie: &str,
    peer_ip: Option<IpAddr>,
) -> (ResolvedAuthIdentity, Vec<String>) {
    let admin_principal =
        runtime.service().authenticate_session_token(admin_cookie).await.expect("authenticate admin session");
    let ctx = RequestContext::new(Some("127.0.0.1".to_string()), None);

    let read_tok = runtime
        .service()
        .create_api_token(&admin_principal, "ci-readonly", BTreeSet::from(["read".to_string()]), None, &ctx)
        .await
        .expect("mint read API token");
    assert!(read_tok.token.expose().starts_with("rg_"));

    // Lowercase "bearer " scheme (RFC 7235 case-insensitive auth scheme).
    let mut read_tok_headers = HeaderMap::new();
    read_tok_headers
        .insert(header::AUTHORIZATION, HeaderValue::from_str(&format!("bearer {}", read_tok.token.expose())).unwrap());
    let read_tok_id = runtime
        .authenticate_request(&read_tok_headers, &Method::POST, false, peer_ip)
        .await
        .expect("read token allowed for non-admin POST without CSRF")
        .expect("read token identity");
    assert!(read_tok_id.is_api_token);
    assert_eq!(read_tok_id.auth_method, ResolvedAuthMethod::ApiToken);
    assert!(read_tok_id.session_id.as_deref().is_some_and(|s| s.starts_with("tok:")));
    assert!(!read_tok_id.admin, "read-scoped token must never carry admin=true");
    assert!(read_tok_id.can_access_graph("procurement"));

    let read_tok_admin_err = runtime
        .authenticate_request(&read_tok_headers, &Method::POST, true, peer_ip)
        .await
        .expect_err("read-scoped token must be denied require_admin=true even for admin owner");
    assert_eq!(read_tok_admin_err.status, StatusCode::FORBIDDEN);

    let admin_tok = runtime
        .service()
        .create_api_token(&admin_principal, "ops-admin", BTreeSet::from(["admin".to_string()]), None, &ctx)
        .await
        .expect("mint admin API token");
    let mut admin_tok_headers = HeaderMap::new();
    admin_tok_headers
        .insert(header::AUTHORIZATION, HeaderValue::from_str(&format!("Bearer {}", admin_tok.token.expose())).unwrap());
    let admin_tok_id = runtime
        .authenticate_request(&admin_tok_headers, &Method::POST, true, peer_ip)
        .await
        .expect("admin-scoped token allowed for require_admin=true")
        .expect("admin token identity");
    assert!(admin_tok_id.is_api_token);
    assert!(admin_tok_id.admin);
    assert!(admin_tok_id.allowed_graphs.is_none());

    let other_tok = runtime
        .service()
        .create_api_token(&admin_principal, "metrics-only", BTreeSet::from(["metrics".to_string()]), None, &ctx)
        .await
        .expect("mint metrics-only token");
    let mut other_tok_headers = HeaderMap::new();
    other_tok_headers
        .insert(header::AUTHORIZATION, HeaderValue::from_str(&format!("Bearer {}", other_tok.token.expose())).unwrap());
    let other_err = runtime
        .authenticate_request(&other_tok_headers, &Method::GET, false, peer_ip)
        .await
        .expect_err("token without read/admin scope must fail closed");
    assert_eq!(other_err.status, StatusCode::FORBIDDEN);
    let other_principal =
        runtime.service().authenticate_api_token(other_tok.token.expose()).await.expect("authenticate metrics token");
    let mapped_other = map_principal_acl(&other_principal, runtime.acl_policy());
    assert!(!mapped_other.admin);
    assert_eq!(mapped_other.allowed_graphs, Some(Vec::new()));

    let alice_principal =
        runtime.service().authenticate_session_token(alice_cookie).await.expect("authenticate alice session");
    let alice_admin_tok = runtime
        .service()
        .create_api_token(&alice_principal, "attempted-esc", BTreeSet::from(["admin".to_string()]), None, &ctx)
        .await
        .expect("alice mint token");
    let mut alice_esc_headers = HeaderMap::new();
    alice_esc_headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {}", alice_admin_tok.token.expose())).unwrap(),
    );
    let esc_err = runtime
        .authenticate_request(&alice_esc_headers, &Method::POST, true, peer_ip)
        .await
        .expect_err("non-admin must never escalate via admin token scope");
    assert_eq!(esc_err.status, StatusCode::FORBIDDEN);

    let minted_secrets = vec![
        read_tok.token.expose().to_string(),
        admin_tok.token.expose().to_string(),
        other_tok.token.expose().to_string(),
        alice_admin_tok.token.expose().to_string(),
    ];
    (admin_tok_id, minted_secrets)
}

async fn verify_legacy_coexistence_and_cef(
    runtime: &RgraphAuthRuntime,
    admin_tok_id: &ResolvedAuthIdentity,
    secrets_that_must_not_leak: &[String],
    peer_ip: Option<IpAddr>,
    cef_path: &std::path::Path,
) {
    // Unrecognized Bearer token (not starting with rg_) falls through cleanly.
    let mut legacy_headers = HeaderMap::new();
    legacy_headers.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer legacy_static_client_token_12345"));
    let legacy_res = runtime
        .authenticate_request(&legacy_headers, &Method::POST, false, peer_ip)
        .await
        .expect("non-prefix Bearer token must fall through cleanly");
    assert!(legacy_res.is_none());

    // M2 regression: duplicate Authorization headers MUST fail closed with 401.
    let mut dup_auth = HeaderMap::new();
    dup_auth.append(header::AUTHORIZATION, HeaderValue::from_static("Bearer legacy_static_client_token_12345"));
    dup_auth.append(header::AUTHORIZATION, HeaderValue::from_static("Bearer rg_second_header_token"));
    let dup_err = runtime
        .authenticate_request(&dup_auth, &Method::GET, false, peer_ip)
        .await
        .expect_err("duplicate Authorization headers must fail closed");
    assert_eq!(dup_err.status, StatusCode::UNAUTHORIZED);

    // Invalid rg_-prefixed Bearer token -> 401 Unauthorized.
    let mut bad_rg_headers = HeaderMap::new();
    bad_rg_headers.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer rg_forged_invalid_token_xyz"));
    let bad_rg_err = runtime
        .authenticate_request(&bad_rg_headers, &Method::GET, false, peer_ip)
        .await
        .expect_err("invalid rg_ token must return 401");
    assert_eq!(bad_rg_err.status, StatusCode::UNAUTHORIZED);

    runtime.audit_admin_action(admin_tok_id, "reload_snapshot", true, Some("127.0.0.1".to_string())).await;

    let cef_contents = std::fs::read_to_string(cef_path).expect("read CEF audit file");
    let cef_lines: Vec<&str> = cef_contents.lines().collect();
    assert!(!cef_lines.is_empty(), "expected CEF audit lines to be written");
    for line in &cef_lines {
        assert!(line.starts_with("CEF:0|Unbatch|rgraphd|"), "malformed CEF line: {line}");
    }
    assert!(
        cef_lines.iter().any(|l| l.contains("|AUTH_ACCESS_DENIED|") && l.contains("csrf_check_failed")),
        "expected CSRF denial CEF line in:\n{cef_contents}"
    );
    assert!(
        cef_lines.iter().any(|l| l.contains("|AUTH_ACCESS_DENIED|") && l.contains("api_token_missing_admin_scope")),
        "expected API token scope denial CEF line in:\n{cef_contents}"
    );
    assert!(
        cef_lines.iter().any(|l| l.contains("|AUTH_ACCESS_DENIED|") && l.contains("invalid_api_token")),
        "expected invalid API token CEF line in:\n{cef_contents}"
    );
    assert!(
        cef_lines.iter().any(|l| l.contains("|AUTH_ACCESS_DENIED|") && l.contains("duplicate_authorization_header")),
        "expected duplicate Authorization CEF line in:\n{cef_contents}"
    );
    let expected_sid = admin_tok_id.session_id.as_deref().expect("token session_id");
    assert!(
        cef_lines.iter().any(|l| l.contains("admin_action:reload_snapshot") && l.contains(expected_sid)),
        "expected admin_action:reload_snapshot with session_id in CEF:\n{cef_contents}"
    );
    for secret in secrets_that_must_not_leak {
        assert!(!cef_contents.contains(secret), "raw secret leaked into CEF audit log!");
    }
}

async fn exercise_full_auth_contract(runtime: &RgraphAuthRuntime, cef_path: &std::path::Path) {
    let (addr, server_handle) = spawn_auth_server(runtime).await;
    let peer_ip = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    let admin_cookie = verify_session_and_csrf_flow(runtime, addr, peer_ip).await;
    let (alice_cookie, bob_cookie) = verify_group_acl_fail_closed(runtime, addr, peer_ip).await;
    let (admin_tok_id, mut secrets) = verify_api_token_scopes(runtime, &admin_cookie, &alice_cookie, peer_ip).await;
    secrets.push(admin_cookie);
    secrets.push(alice_cookie);
    secrets.push(bob_cookie);
    verify_legacy_coexistence_and_cef(runtime, &admin_tok_id, &secrets, peer_ip, cef_path).await;

    server_handle.abort();
    runtime.shutdown().await;
}

#[tokio::test]
async fn memory_store_end_to_end_auth_csrf_acl_tokens_and_cef() {
    let cef_path = temp_file_path("mem", "cef");
    let cfg = base_auth_config(None, Some(cef_path.clone()));
    let runtime = RgraphAuthRuntime::from_config(&cfg).await.expect("init memory runtime");

    runtime
        .service()
        .ensure_bootstrap_admin(
            unbatch_auth::BootstrapAdminConfig::new("admin", SecretString::new("AdminBootstrap!2026"))
                .with_must_change_password(false),
        )
        .await
        .expect("bootstrap admin");

    exercise_full_auth_contract(&runtime, &cef_path).await;
    let _ = std::fs::remove_file(&cef_path);
}

#[tokio::test]
async fn redb_persistent_store_end_to_end_and_restart_survival() {
    let db_path = temp_file_path("persist", "redb");
    let cef_path = temp_file_path("persist", "cef");
    let cfg = base_auth_config(Some(db_path.clone()), Some(cef_path.clone()));

    // H3 regression: persistent store_path without master_key_env MUST fail fast in from_config.
    let no_mk_err = RgraphAuthRuntime::from_config(&cfg)
        .await
        .expect_err("persistent store_path without master_key_env must fail fast");
    assert!(no_mk_err.contains("master_key_env"), "{no_mk_err}");

    let master_key = MasterKey::generate();
    let minted_token: String;
    {
        let runtime = RgraphAuthRuntime::from_config_with_master_key(&cfg, master_key.clone())
            .await
            .expect("init redb runtime with explicit master key");
        runtime
            .service()
            .ensure_bootstrap_admin(
                unbatch_auth::BootstrapAdminConfig::new("admin", SecretString::new("AdminBootstrap!2026"))
                    .with_must_change_password(false),
            )
            .await
            .expect("bootstrap admin in redb");

        exercise_full_auth_contract(&runtime, &cef_path).await;

        let ctx = RequestContext::new(Some("127.0.0.1".to_string()), None);
        let issued = runtime
            .service()
            .login_local("admin", SecretString::new("AdminBootstrap!2026"), &ctx)
            .await
            .expect("login admin");
        let api_tok = runtime
            .service()
            .create_api_token(&issued.principal, "restart-surviving", BTreeSet::from(["admin".to_string()]), None, &ctx)
            .await
            .expect("mint persistent token");
        minted_token = api_tok.token.expose().to_string();
    }

    let reopened = RgraphAuthRuntime::from_config_with_master_key(&cfg, master_key).await.expect("reopen redb runtime");
    let mut headers = HeaderMap::new();
    headers.insert(header::AUTHORIZATION, HeaderValue::from_str(&format!("Bearer {minted_token}")).unwrap());
    let id = reopened
        .authenticate_request(&headers, &Method::POST, true, Some(IpAddr::V4(Ipv4Addr::LOCALHOST)))
        .await
        .expect("persisted API token must survive redb restart")
        .expect("identity present");
    assert_eq!(id.client_name, "admin");
    assert!(id.admin);
    assert!(id.is_api_token);

    reopened.shutdown().await;
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(&cef_path);
}

#[tokio::test]
async fn must_change_password_fails_closed_for_cookie_sessions_and_api_tokens() {
    let cef_path = temp_file_path("mcpw", "cef");
    let cfg = base_auth_config(None, Some(cef_path.clone()));
    let runtime = RgraphAuthRuntime::from_config(&cfg).await.expect("init runtime");
    let peer_ip = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let ctx = RequestContext::new(Some("127.0.0.1".to_string()), None);

    // Create an admin user initially without must_change_password so we can mint an API token,
    // then flip must_change_password = true on the persisted UserRecord.
    create_local_user(&runtime, "u-forcepw", "erin", "ErinInitial!2026", &["admin"], &[]).await;
    let sess =
        runtime.service().login_local("erin", SecretString::new("ErinInitial!2026"), &ctx).await.expect("erin login");
    let tok = runtime
        .service()
        .create_api_token(&sess.principal, "erin-admin", BTreeSet::from(["admin".to_string()]), None, &ctx)
        .await
        .expect("mint token before forced password reset");

    let mut user = runtime.service().users().find_by_id("u-forcepw").await.expect("lookup").expect("exists");
    user.must_change_password = true;
    runtime.service().users().update_user(user).await.expect("set must_change_password");

    // Cookie session MUST be rejected with 403 Forbidden.
    let mut ck_headers = HeaderMap::new();
    ck_headers
        .insert(header::COOKIE, HeaderValue::from_str(&format!("rgraph_session={}", sess.token.expose())).unwrap());
    let ck_err = runtime
        .authenticate_request(&ck_headers, &Method::GET, false, peer_ip)
        .await
        .expect_err("must_change_password cookie session must be denied");
    assert_eq!(ck_err.status, StatusCode::FORBIDDEN);

    // API token MUST also be rejected with 403 Forbidden.
    let mut tok_headers = HeaderMap::new();
    tok_headers
        .insert(header::AUTHORIZATION, HeaderValue::from_str(&format!("Bearer {}", tok.token.expose())).unwrap());
    let tok_err = runtime
        .authenticate_request(&tok_headers, &Method::GET, false, peer_ip)
        .await
        .expect_err("must_change_password API token must be denied");
    assert_eq!(tok_err.status, StatusCode::FORBIDDEN);

    // map_principal_acl defense-in-depth also fails closed when must_change_password == true.
    let mut principal =
        runtime.service().authenticate_session_token(sess.token.expose()).await.expect("session exists");
    assert!(principal.must_change_password);
    let mapped = map_principal_acl(&principal, runtime.acl_policy());
    assert!(!mapped.admin);
    assert_eq!(mapped.allowed_graphs, Some(Vec::new()));

    // Verify CEF logged password_change_required and did not leak tokens.
    let cef = std::fs::read_to_string(&cef_path).expect("read CEF");
    let pw_denials = cef.lines().filter(|l| l.contains("password_change_required")).count();
    assert!(pw_denials >= 2, "expected >= 2 password_change_required CEF lines, got:\n{cef}");
    assert!(!cef.contains(tok.token.expose()));
    assert!(!cef.contains(sess.token.expose()));

    // L1 check: OIDC/LDAP auth_method preservation on ResolvedAuthIdentity + audit_admin_action.
    principal.must_change_password = false;
    let oidc_p = Principal::new(
        "u-oidc",
        "sub-1",
        "oidc-admin",
        AuthMethod::Oidc,
        vec![Amr::Sso],
        "sid-oidc-42",
        now_unix_secs(),
        now_unix_secs() + 3600,
    );
    let mut oidc_p = oidc_p;
    oidc_p.roles.insert("admin".to_string());
    let oidc_id = map_principal_acl(&oidc_p, runtime.acl_policy());
    assert_eq!(oidc_id.auth_method, ResolvedAuthMethod::Oidc);
    assert_eq!(oidc_id.session_id.as_deref(), Some("sid-oidc-42"));
    runtime.audit_admin_action(&oidc_id, "delta_apply", true, Some("127.0.0.1".to_string())).await;
    let cef_after = std::fs::read_to_string(&cef_path).expect("read CEF");
    assert!(
        cef_after.lines().any(|l| l.contains("cs1=oidc") && l.contains("externalId=sid-oidc-42")),
        "expected OIDC method & session_id in CEF:\n{cef_after}"
    );

    runtime.shutdown().await;
    let _ = std::fs::remove_file(&cef_path);
}

#[tokio::test]
async fn acl_admin_groups_wildcard_empty_origins_cookie_disable_and_startup_failures() {
    let cef_path = temp_file_path("policy", "cef");
    let mut cfg = base_auth_config(None, Some(cef_path.clone()));
    cfg.acl.allow_cookie_sessions = false;
    let runtime = RgraphAuthRuntime::from_config(&cfg).await.expect("init runtime");

    create_local_user(&runtime, "u-gadmin", "carol", "CarolAdmin!2026", &[], &["Graph-Admins"]).await;
    let ctx = RequestContext::new(Some("127.0.0.1".to_string()), None);
    let carol_sess =
        runtime.service().login_local("carol", SecretString::new("CarolAdmin!2026"), &ctx).await.expect("carol login");
    let carol_acl = map_principal_acl(&carol_sess.principal, runtime.acl_policy());
    assert!(carol_acl.admin);
    assert!(carol_acl.allowed_graphs.is_none());

    create_local_user(&runtime, "u-reader", "dave", "DaveReader!2026", &[], &["ALL-READERS"]).await;
    let dave_sess =
        runtime.service().login_local("dave", SecretString::new("DaveReader!2026"), &ctx).await.expect("dave login");
    let dave_acl = map_principal_acl(&dave_sess.principal, runtime.acl_policy());
    assert!(!dave_acl.admin);
    assert!(dave_acl.allowed_graphs.is_none());
    assert!(dave_acl.can_access_graph("any_dataset"));

    let mut ck_headers = HeaderMap::new();
    ck_headers.insert(
        header::COOKIE,
        HeaderValue::from_str(&format!("rgraph_session={}", carol_sess.token.expose())).unwrap(),
    );
    let ck_err = runtime
        .authenticate_request(&ck_headers, &Method::GET, false, Some(IpAddr::V4(Ipv4Addr::LOCALHOST)))
        .await
        .expect_err("cookie session must be rejected when allow_cookie_sessions = false");
    assert_eq!(ck_err.status, StatusCode::FORBIDDEN);

    let cef_contents = std::fs::read_to_string(&cef_path).expect("read CEF file");
    assert!(cef_contents.contains("cookie_sessions_disabled"), "expected CEF cookie disable log:\n{cef_contents}");

    // Empty allowed_origins with allow_any_origin_insecure = false MUST fail closed (403) on POST.
    let mut empty_origin_cfg = base_auth_config(None, None);
    empty_origin_cfg.allowed_origins.clear();
    let empty_origin_rt = RgraphAuthRuntime::from_config(&empty_origin_cfg).await.expect("init empty-origin runtime");
    create_local_user(&empty_origin_rt, "u-eo", "frank", "FrankOrigin!2026", &["admin"], &[]).await;
    let frank_sess = empty_origin_rt
        .service()
        .login_local("frank", SecretString::new("FrankOrigin!2026"), &ctx)
        .await
        .expect("frank login");
    let mut post_headers = HeaderMap::new();
    post_headers.insert(
        header::COOKIE,
        HeaderValue::from_str(&format!("rgraph_session={}", frank_sess.token.expose())).unwrap(),
    );
    post_headers.insert(header::ORIGIN, HeaderValue::from_static("http://localhost"));
    post_headers.insert("x-requested-with", HeaderValue::from_static("rgraph-test"));
    let empty_origin_err = empty_origin_rt
        .authenticate_request(&post_headers, &Method::POST, false, Some(IpAddr::V4(Ipv4Addr::LOCALHOST)))
        .await
        .expect_err("empty allowed_origins must fail closed on mutating cookie requests");
    assert_eq!(empty_origin_err.status, StatusCode::FORBIDDEN);
    empty_origin_rt.shutdown().await;

    // Missing env var for master_key_env fails fast.
    let mut missing_mk_cfg = base_auth_config(None, None);
    missing_mk_cfg.master_key_env = Some("RGRAPH_TEST_UNSET_MASTER_KEY_99999".to_string());
    let mk_err = RgraphAuthRuntime::from_config(&missing_mk_cfg).await.expect_err("unset master_key_env must fail");
    assert!(mk_err.contains("RGRAPH_TEST_UNSET_MASTER_KEY_99999"), "{mk_err}");

    // Missing env var for bootstrap_admin_password_env fails fast.
    let mut missing_pw_cfg = base_auth_config(None, None);
    missing_pw_cfg.bootstrap_admin_username = Some("admin".to_string());
    missing_pw_cfg.bootstrap_admin_password_env = Some("RGRAPH_TEST_UNSET_ADMIN_PW_99999".to_string());
    let pw_err = RgraphAuthRuntime::from_config(&missing_pw_cfg).await.expect_err("unset admin pw env must fail");
    assert!(pw_err.contains("RGRAPH_TEST_UNSET_ADMIN_PW_99999"), "{pw_err}");

    // M3 regression: directory path passed as cef_audit_file fails fast at startup.
    let mut dir_cef_cfg = base_auth_config(None, Some(std::env::temp_dir()));
    dir_cef_cfg.allowed_origins = vec!["http://localhost".to_string()];
    let dir_err = RgraphAuthRuntime::from_config(&dir_cef_cfg)
        .await
        .expect_err("directory path as cef_audit_file must fail fast at startup");
    assert!(dir_err.contains("directory"), "{dir_err}");

    runtime.shutdown().await;
    let _ = std::fs::remove_file(&cef_path);
}
