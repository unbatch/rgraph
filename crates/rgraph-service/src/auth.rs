//! Optional `unbatch-auth` enterprise authentication runtime for `rgraphd` (`feature = "auth"`).
//!
//! Provides:
//! - Strict TOML configuration DTOs ([`AuthSectionConfig`], [`AclPolicy`], [`OidcProviderSection`],
//!   [`LdapProviderSection`]) compiled unconditionally so `rgraphd` can fail fast when `[auth]` is
//!   enabled in a binary built without `--features auth`.
//! - Fail-closed principal-to-dataset ACL resolution ([`ResolvedAuthIdentity`],
//!   [`ResolvedAuthMethod`], `map_principal_acl`).
//! - Pure-Rust single-file (`redb`) or in-memory `RgraphAuthRuntime` with local accounts,
//!   OIDC, LDAP/AD, scoped API tokens (`rg_*`), CSRF-protected cookie sessions, and CEF SIEM audit.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::PathBuf;

use axum::Json;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;

use crate::dto::ErrorResponse;
use crate::is_valid_graph_name;

#[cfg(feature = "auth")]
mod runtime {
    use std::collections::BTreeSet;
    use std::fmt;
    use std::future::Future;
    use std::net::IpAddr;
    use std::pin::Pin;
    use std::sync::Arc;

    use axum::Router;
    use axum::http::{HeaderMap, Method, header};
    use unbatch_auth::audit::cef::{CefFormatter, FileAuditFormat, FileAuditSink};
    use unbatch_auth::http_axum::{
        AuthHttpConfig, AuthHttpState, auth_router as build_auth_router, extract_bearer_token, extract_cookie_value,
        verify_csrf,
    };
    use unbatch_auth::providers::ldap::{LdapConfig, LdapProvider};
    use unbatch_auth::providers::oidc::{OidcProvider, OidcProviderConfig};
    use unbatch_auth::{
        ApiTokenConfig, ApiTokenStore, AuditDispatcher, AuditEvent, AuditEventType, AuditOutcome, AuditSink,
        AuthConfig, AuthError, AuthMethod, AuthService, BootstrapAdminConfig, ChallengeStore, MasterKey,
        MemoryAuthStore, NoopAuditSink, Principal, RedbAuthStore, SecretString, SessionConfig, SessionStore, UserStore,
    };

    use super::{AclPolicy, AuthRejection, AuthSectionConfig, ResolvedAuthIdentity, ResolvedAuthMethod};

    impl From<AuthMethod> for ResolvedAuthMethod {
        fn from(method: AuthMethod) -> Self {
            match method {
                AuthMethod::Oidc => Self::Oidc,
                AuthMethod::Ldap => Self::Ldap,
                AuthMethod::Saml => Self::Saml,
                AuthMethod::WebAuthn => Self::WebAuthn,
                AuthMethod::KzEds => Self::KzEds,
                AuthMethod::ApiToken => Self::ApiToken,
                // Covers `AuthMethod::Local` and any future `#[non_exhaustive]` variants.
                _ => Self::Local,
            }
        }
    }

    impl From<ResolvedAuthMethod> for AuthMethod {
        fn from(method: ResolvedAuthMethod) -> Self {
            match method {
                ResolvedAuthMethod::Local => Self::Local,
                ResolvedAuthMethod::Oidc => Self::Oidc,
                ResolvedAuthMethod::Ldap => Self::Ldap,
                ResolvedAuthMethod::Saml => Self::Saml,
                ResolvedAuthMethod::WebAuthn => Self::WebAuthn,
                ResolvedAuthMethod::KzEds => Self::KzEds,
                ResolvedAuthMethod::ApiToken => Self::ApiToken,
            }
        }
    }

    /// Synchronous fan-out sink combining two durable [`AuditSink`]s (for example `redb`
    /// persistence + CEF file emission) without spawning background tasks.
    struct CompositeAuditSink {
        primary: Arc<dyn AuditSink>,
        secondary: Arc<dyn AuditSink>,
    }

    impl fmt::Debug for CompositeAuditSink {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("CompositeAuditSink").finish_non_exhaustive()
        }
    }

    impl AuditSink for CompositeAuditSink {
        fn emit<'life0, 'async_trait>(
            &'life0 self,
            event: AuditEvent,
        ) -> Pin<Box<dyn Future<Output = Result<(), AuthError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                let primary_res = self.primary.emit(event.clone()).await;
                let secondary_res = self.secondary.emit(event).await;
                primary_res.and(secondary_res)
            })
        }
    }

    fn token_has_scope(principal: &Principal, required: &str) -> bool {
        principal
            .token_scopes
            .as_ref()
            .is_some_and(|scopes| scopes.iter().any(|scope| scope.eq_ignore_ascii_case(required)))
    }

    /// Map an authenticated [`Principal`] onto a fail-closed [`ResolvedAuthIdentity`] using
    /// `policy`.
    ///
    /// Security invariants:
    /// - Accounts with `must_change_password == true` fail closed (`admin = false`,
    ///   `allowed_graphs = Some(Vec::new())`) until the password is changed.
    /// - Roles are matched case-insensitively against [`AclPolicy::admin_roles`], and groups
    ///   against [`AclPolicy::admin_groups`].
    /// - For API tokens (`principal.is_api_token()`), admin access requires **both** an admin
    ///   role/group on the owning user **and** the `"admin"` scope on the token (non-admins
    ///   cannot escalate via token scopes; admin users' read-only tokens cannot perform admin
    ///   actions).
    /// - API tokens lacking both `"read"` and `"admin"` scopes fail closed with `admin = false`
    ///   and `allowed_graphs = Some(Vec::new())` (deny all datasets).
    /// - Authenticated non-admin users whose groups match no [`AclPolicy::group_graphs`] entry
    ///   receive only [`AclPolicy::default_graphs`] (empty by default -> fail closed).
    #[must_use]
    pub fn map_principal_acl(principal: &Principal, policy: &AclPolicy) -> ResolvedAuthIdentity {
        let client_name =
            if principal.username.trim().is_empty() { principal.user_id.clone() } else { principal.username.clone() };
        let is_api_token = principal.is_api_token();
        let auth_method = ResolvedAuthMethod::from(principal.auth_method);
        let session_id = (!principal.session_id.is_empty()).then(|| principal.session_id.clone());

        if principal.must_change_password {
            return ResolvedAuthIdentity {
                client_name,
                user_id: principal.user_id.clone(),
                admin: false,
                allowed_graphs: Some(Vec::new()),
                is_api_token,
                auth_method,
                session_id,
            };
        }

        let role_is_admin =
            principal.roles.iter().any(|r| policy.admin_roles.iter().any(|ar| r.eq_ignore_ascii_case(ar)));
        let group_is_admin =
            principal.groups.iter().any(|g| policy.admin_groups.iter().any(|ag| g.eq_ignore_ascii_case(ag)));
        let user_is_admin = role_is_admin || group_is_admin;

        let token_has_admin_scope = !is_api_token || token_has_scope(principal, "admin");
        let token_has_read_scope =
            !is_api_token || token_has_scope(principal, "read") || token_has_scope(principal, "admin");

        if !token_has_read_scope {
            return ResolvedAuthIdentity {
                client_name,
                user_id: principal.user_id.clone(),
                admin: false,
                allowed_graphs: Some(Vec::new()),
                is_api_token,
                auth_method,
                session_id,
            };
        }

        let admin = user_is_admin && token_has_admin_scope;
        if user_is_admin {
            return ResolvedAuthIdentity {
                client_name,
                user_id: principal.user_id.clone(),
                admin,
                allowed_graphs: None,
                is_api_token,
                auth_method,
                session_id,
            };
        }

        let mut wildcard = false;
        let mut graphs = BTreeSet::new();
        for g in &policy.default_graphs {
            if g == "*" {
                wildcard = true;
                break;
            }
            graphs.insert(g.clone());
        }

        if !wildcard {
            for (policy_group, allowed) in &policy.group_graphs {
                if principal.groups.iter().any(|ug| ug.eq_ignore_ascii_case(policy_group)) {
                    for g in allowed {
                        if g == "*" {
                            wildcard = true;
                            break;
                        }
                        graphs.insert(g.clone());
                    }
                    if wildcard {
                        break;
                    }
                }
            }
        }

        let allowed_graphs = if wildcard { None } else { Some(graphs.into_iter().collect()) };
        ResolvedAuthIdentity {
            client_name,
            user_id: principal.user_id.clone(),
            admin,
            allowed_graphs,
            is_api_token,
            auth_method,
            session_id,
        }
    }

    /// Enterprise authentication runtime backed by `unbatch-auth` (`feature = "auth"`).
    pub struct RgraphAuthRuntime {
        service: Arc<AuthService>,
        http_state: AuthHttpState,
        acl_policy: AclPolicy,
        audit: Arc<dyn AuditSink>,
        dispatcher: Arc<AuditDispatcher>,
        api_token_prefix: String,
    }

    impl fmt::Debug for RgraphAuthRuntime {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("RgraphAuthRuntime")
                .field("mount_prefix", &self.http_state.http_config.mount_prefix)
                .field("api_token_prefix", &self.api_token_prefix)
                .field("acl_policy", &self.acl_policy)
                .finish_non_exhaustive()
        }
    }

    fn read_required_secret_env(var_name: &str, context: &str) -> Result<SecretString, String> {
        let name = var_name.trim();
        if name.is_empty() {
            return Err(format!("{context}: environment variable name cannot be empty"));
        }
        let val =
            std::env::var(name).map_err(|_| format!("{context}: required environment variable '{name}' is not set"))?;
        if val.is_empty() {
            return Err(format!("{context}: environment variable '{name}' is empty"));
        }
        Ok(SecretString::new(val))
    }

    fn resolve_master_key(cfg: &AuthSectionConfig) -> Result<MasterKey, String> {
        if let Some(env_name) = cfg.master_key_env.as_deref() {
            let secret = read_required_secret_env(env_name, "auth.master_key_env")?;
            MasterKey::parse(secret.expose()).map_err(|_| {
                format!(
                    "auth.master_key_env '{env_name}': invalid master key format (expected 64-char hex or base64 of 32 non-zero bytes)"
                )
            })
        } else {
            if cfg.store_path.is_some() {
                return Err(
                    "auth.master_key_env is required when auth.store_path is set so encrypted secrets survive restarts"
                        .to_string(),
                );
            }
            Ok(MasterKey::generate())
        }
    }

    fn ensure_parent_dir(path: &std::path::Path, label: &str) -> Result<(), String> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
            && !parent.exists()
        {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("failed to create parent directory for {label} '{}': {e}", path.display()))?;
        }
        Ok(())
    }

    fn probe_cef_audit_file(path: &std::path::Path) -> Result<(), String> {
        if path.is_dir() {
            return Err(format!("auth.cef_audit_file '{}' is a directory, expected a file path", path.display()));
        }
        ensure_parent_dir(path, "auth.cef_audit_file")?;
        let mut opts = std::fs::OpenOptions::new();
        opts.create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            opts.mode(0o600);
        }
        opts.open(path)
            .map_err(|e| format!("failed to open auth.cef_audit_file '{}' for append: {e}", path.display()))?;
        Ok(())
    }

    fn map_auth_error(err: &AuthError) -> AuthRejection {
        match err {
            AuthError::Unauthorized | AuthError::InvalidCredentials | AuthError::InvalidChallenge => {
                AuthRejection::unauthorized("authentication required")
            }
            AuthError::Forbidden(msg) => AuthRejection::forbidden(msg.clone()),
            AuthError::RateLimited { .. } | AuthError::AccountLocked { .. } => {
                AuthRejection::rate_limited("authentication rate limit exceeded")
            }
            _ => AuthRejection::internal("authentication backend error"),
        }
    }

    struct AuthStoreBundle {
        users: Arc<dyn UserStore>,
        sessions: Arc<dyn SessionStore>,
        challenges: Arc<dyn ChallengeStore>,
        api_tokens: Arc<dyn ApiTokenStore>,
        audit: Option<Arc<dyn AuditSink>>,
    }

    fn open_auth_stores(store_path: Option<&std::path::Path>) -> Result<AuthStoreBundle, String> {
        if let Some(path) = store_path {
            if path.is_dir() {
                return Err(format!("auth.store_path '{}' is a directory, expected a file path", path.display()));
            }
            ensure_parent_dir(path, "auth.store_path")?;
            let redb = Arc::new(
                RedbAuthStore::open(path)
                    .map_err(|e| format!("failed to open auth redb store '{}': {e}", path.display()))?,
            );
            Ok(AuthStoreBundle {
                users: Arc::clone(&redb) as Arc<dyn UserStore>,
                sessions: Arc::clone(&redb) as Arc<dyn SessionStore>,
                challenges: Arc::clone(&redb) as Arc<dyn ChallengeStore>,
                api_tokens: Arc::clone(&redb) as Arc<dyn ApiTokenStore>,
                audit: Some(redb as Arc<dyn AuditSink>),
            })
        } else {
            let mem = Arc::new(MemoryAuthStore::new());
            Ok(AuthStoreBundle {
                users: Arc::clone(&mem) as Arc<dyn UserStore>,
                sessions: Arc::clone(&mem) as Arc<dyn SessionStore>,
                challenges: Arc::clone(&mem) as Arc<dyn ChallengeStore>,
                api_tokens: mem as Arc<dyn ApiTokenStore>,
                audit: None,
            })
        }
    }

    impl RgraphAuthRuntime {
        /// Construct and initialize an [`RgraphAuthRuntime`] from a validated [`AuthSectionConfig`].
        ///
        /// Opens `RedbAuthStore` when `store_path` is configured (requiring `master_key_env`), or
        /// `MemoryAuthStore` otherwise; attaches optional CEF SIEM file auditing (eagerly verifying
        /// the file path is writable), configures OIDC and LDAP providers, and idempotently ensures
        /// any configured bootstrap administrator account exists.
        ///
        /// # Errors
        ///
        /// Returns a descriptive error string (never leaking secrets) if configuration validation,
        /// environment secret loading, store/CEF initialization, provider setup, or admin bootstrap
        /// fails.
        pub async fn from_config(cfg: &AuthSectionConfig) -> Result<Self, String> {
            cfg.validate()?;
            let master_key = resolve_master_key(cfg)?;
            Self::init_with_master_key(cfg, master_key).await
        }

        /// Construct and initialize an [`RgraphAuthRuntime`] using an explicitly provided
        /// [`MasterKey`] (useful for embedded harnesses and persistent `redb` tests without mutating
        /// process environment variables).
        ///
        /// Enforces all [`AuthSectionConfig::validate`] checks except requiring `master_key_env`
        /// when `store_path` is set.
        ///
        /// # Errors
        ///
        /// Returns a descriptive error string if configuration validation, store/CEF initialization,
        /// provider setup, or admin bootstrap fails.
        pub async fn from_config_with_master_key(
            cfg: &AuthSectionConfig,
            master_key: MasterKey,
        ) -> Result<Self, String> {
            cfg.validate_inner(false)?;
            Self::init_with_master_key(cfg, master_key).await
        }

        async fn init_with_master_key(cfg: &AuthSectionConfig, master_key: MasterKey) -> Result<Self, String> {
            let cef_sink: Option<Arc<dyn AuditSink>> = if let Some(cef_path) = &cfg.cef_audit_file {
                probe_cef_audit_file(cef_path)?;
                let formatter = CefFormatter::new("rgraphd", rgraph_core::VERSION);
                Some(Arc::new(FileAuditSink::new(cef_path.clone(), FileAuditFormat::Cef, formatter)))
            } else {
                None
            };

            let stores = open_auth_stores(cfg.store_path.as_deref())?;

            let durable_sink: Arc<dyn AuditSink> = match (stores.audit, cef_sink) {
                (Some(primary), Some(secondary)) => Arc::new(CompositeAuditSink { primary, secondary }),
                (Some(primary), None) => primary,
                (None, Some(cef)) => cef,
                (None, None) => Arc::new(NoopAuditSink),
            };

            let dispatcher = Arc::new(AuditDispatcher::new(Some(durable_sink), Vec::new(), 256));
            let audit: Arc<dyn AuditSink> = Arc::clone(&dispatcher) as Arc<dyn AuditSink>;

            let session_cfg = SessionConfig::default()
                .with_cookie_name(cfg.cookie_name.clone())
                .with_cookie_secure(cfg.cookie_secure)
                .with_timeouts(cfg.idle_timeout_secs, cfg.absolute_timeout_secs);
            let api_token_cfg = ApiTokenConfig::default().with_prefix(cfg.api_token_prefix.clone());
            let auth_cfg = AuthConfig::default().with_session(session_cfg).with_api_tokens(api_token_cfg);

            let mut service =
                AuthService::try_new(auth_cfg, stores.users, stores.sessions, stores.challenges, Arc::clone(&audit))
                    .map_err(|e| format!("invalid auth service configuration: {e}"))?
                    .with_master_key(master_key)
                    .with_api_token_store(stores.api_tokens);

            for oidc in &cfg.oidc_providers {
                let mut ocfg =
                    OidcProviderConfig::new(&oidc.name, &oidc.issuer_url, &oidc.client_id, &oidc.redirect_uri)
                        .with_allow_insecure_http(oidc.allow_insecure_http);
                if !oidc.scopes.is_empty() {
                    ocfg.scopes.clone_from(&oidc.scopes);
                }
                if !oidc.groups_claim.trim().is_empty() {
                    ocfg.groups_claim.clone_from(&oidc.groups_claim);
                }
                if let Some(secret_env) = oidc.client_secret_env.as_deref() {
                    let secret = read_required_secret_env(
                        secret_env,
                        &format!("auth.oidc_providers[{}].client_secret_env", oidc.name),
                    )?;
                    ocfg = ocfg.with_client_secret(secret);
                }
                let provider =
                    OidcProvider::new(ocfg).map_err(|e| format!("invalid OIDC provider '{}': {e}", oidc.name))?;
                service = service.with_oidc_provider(provider);
            }

            for ldap in &cfg.ldap_providers {
                let bind_pw = read_required_secret_env(
                    &ldap.bind_password_env,
                    &format!("auth.ldap_providers[{}].bind_password_env", ldap.name),
                )?;
                let mut lcfg = LdapConfig::active_directory(&ldap.url, &ldap.bind_dn, bind_pw, &ldap.user_base_dn)
                    .with_name(&ldap.name);
                lcfg.user_filter.clone_from(&ldap.user_filter);
                lcfg.group_member_attribute.clone_from(&ldap.group_attribute);
                lcfg.use_starttls = ldap.use_starttls;
                lcfg.allow_insecure_plaintext = ldap.allow_insecure_plaintext;
                let provider =
                    LdapProvider::new(lcfg).map_err(|e| format!("invalid LDAP provider '{}': {e}", ldap.name))?;
                service = service.with_ldap_provider(provider);
            }

            if let (Some(username), Some(pw_env)) =
                (cfg.bootstrap_admin_username.as_deref(), cfg.bootstrap_admin_password_env.as_deref())
            {
                let password = read_required_secret_env(pw_env, "auth.bootstrap_admin_password_env")?;
                let boot_cfg = BootstrapAdminConfig::new(username, password).with_must_change_password(false);
                service
                    .ensure_bootstrap_admin(boot_cfg)
                    .await
                    .map_err(|e| format!("failed to bootstrap auth admin '{username}': {e}"))?;
            }

            let service = Arc::new(service);
            let http_config = AuthHttpConfig::new()
                .with_mount_prefix(cfg.mount_prefix.clone())
                .with_allowed_origins(cfg.allowed_origins.iter().cloned())
                .with_allow_any_origin_insecure(cfg.allow_any_origin_insecure)
                .with_require_csrf_header(true);
            let http_state = AuthHttpState::new(Arc::clone(&service), http_config);

            Ok(Self {
                service,
                http_state,
                acl_policy: cfg.acl.clone(),
                audit,
                dispatcher,
                api_token_prefix: cfg.api_token_prefix.clone(),
            })
        }

        /// Access the underlying `unbatch-auth` [`AuthService`].
        #[must_use]
        pub fn service(&self) -> &Arc<AuthService> {
            &self.service
        }

        /// Access the shared [`AuthHttpState`] for custom Axum extractors or middleware.
        #[must_use]
        pub fn http_state(&self) -> &AuthHttpState {
            &self.http_state
        }

        /// Access the active [`AclPolicy`].
        #[must_use]
        pub fn acl_policy(&self) -> &AclPolicy {
            &self.acl_policy
        }

        /// Access the configured [`AuditSink`].
        #[must_use]
        pub fn audit_sink(&self) -> &Arc<dyn AuditSink> {
            &self.audit
        }

        /// Access the configured API token prefix (default `"rg_"`).
        #[must_use]
        pub fn api_token_prefix(&self) -> &str {
            &self.api_token_prefix
        }

        /// Build a standalone Axum [`Router`] serving all `unbatch-auth` endpoints mounted at the
        /// configured `mount_prefix` (default `"/auth"`).
        pub fn auth_router(&self) -> Router {
            build_auth_router(self.http_state.clone())
        }

        /// Merge the `unbatch-auth` endpoints into an existing host [`Router`].
        pub fn mount_routes(&self, router: Router) -> Router {
            router.merge(self.auth_router())
        }

        /// Flush and gracefully shut down the underlying [`AuditDispatcher`].
        pub async fn shutdown(&self) {
            self.dispatcher.shutdown().await;
        }

        /// Authenticate an incoming HTTP request using either a scoped API token (`Bearer <prefix>...`)
        /// or a browser session cookie (with CSRF verification before session lookup on non-safe methods).
        ///
        /// Return semantics:
        /// - `Ok(Some(identity))`: caller authenticated and authorized by `unbatch-auth`.
        /// - `Ok(None)`: no `unbatch-auth` credentials present (or a single `Authorization: Bearer ...`
        ///   header does not start with `api_token_prefix`), allowing callers to fall through cleanly
        ///   to legacy static `[clients.*]` Bearer tokens or `allow_anonymous`.
        /// - `Err(AuthRejection)`: credentials were invalid, duplicate `Authorization` headers were
        ///   supplied, CSRF failed, `must_change_password` is active, API token lacked required scope,
        ///   or admin privileges were required (CEF `AUTH_ACCESS_DENIED` emitted).
        ///
        /// # Errors
        ///
        /// Returns [`AuthRejection`] (`401`, `403`, `429`, or `500`) on authentication, CSRF, scope,
        /// password-change, or authorization failure.
        pub async fn authenticate_request(
            &self,
            headers: &HeaderMap,
            method: &Method,
            require_admin: bool,
            peer_ip: Option<IpAddr>,
        ) -> Result<Option<ResolvedAuthIdentity>, AuthRejection> {
            let ip_str = peer_ip.map(|ip| ip.to_string());
            if headers.contains_key(header::AUTHORIZATION) {
                return self.authenticate_bearer_api_token(headers, require_admin, ip_str).await;
            }
            self.authenticate_cookie_session(headers, method, require_admin, ip_str).await
        }

        async fn authenticate_bearer_api_token(
            &self,
            headers: &HeaderMap,
            require_admin: bool,
            ip_str: Option<String>,
        ) -> Result<Option<ResolvedAuthIdentity>, AuthRejection> {
            if headers.get_all(header::AUTHORIZATION).iter().count() > 1 {
                self.emit_denial(None, None, None, None, ip_str, "duplicate_authorization_header").await;
                return Err(AuthRejection::unauthorized("duplicate Authorization headers"));
            }
            let Some(token) = extract_bearer_token(headers) else {
                return Ok(None);
            };
            if !token.starts_with(&self.api_token_prefix) {
                return Ok(None);
            }

            let principal = match self.service.authenticate_api_token(&token).await {
                Ok(p) => p,
                Err(err) => {
                    self.emit_denial(None, None, Some(AuthMethod::ApiToken), None, ip_str, "invalid_api_token").await;
                    return Err(map_auth_error(&err));
                }
            };

            if principal.must_change_password {
                self.emit_denial(
                    Some(principal.user_id),
                    Some(principal.username),
                    Some(AuthMethod::ApiToken),
                    Some(principal.session_id),
                    ip_str,
                    "password_change_required",
                )
                .await;
                return Err(AuthRejection::forbidden("password change required before accessing API endpoints"));
            }

            let has_admin_scope = token_has_scope(&principal, "admin");
            let has_read_scope = has_admin_scope || token_has_scope(&principal, "read");

            if require_admin && !has_admin_scope {
                self.emit_denial(
                    Some(principal.user_id.clone()),
                    Some(principal.username.clone()),
                    Some(AuthMethod::ApiToken),
                    Some(principal.session_id.clone()),
                    ip_str,
                    "api_token_missing_admin_scope",
                )
                .await;
                return Err(AuthRejection::forbidden("API token lacks required 'admin' scope"));
            }
            if !has_read_scope {
                self.emit_denial(
                    Some(principal.user_id.clone()),
                    Some(principal.username.clone()),
                    Some(AuthMethod::ApiToken),
                    Some(principal.session_id.clone()),
                    ip_str,
                    "api_token_missing_read_scope",
                )
                .await;
                return Err(AuthRejection::forbidden("API token lacks required 'read' or 'admin' scope"));
            }

            let identity = map_principal_acl(&principal, &self.acl_policy);
            if require_admin && !identity.admin {
                self.emit_denial(
                    Some(identity.user_id),
                    Some(identity.client_name),
                    Some(AuthMethod::ApiToken),
                    identity.session_id,
                    ip_str,
                    "admin_privileges_required",
                )
                .await;
                return Err(AuthRejection::forbidden("admin privileges required"));
            }
            Ok(Some(identity))
        }

        async fn authenticate_cookie_session(
            &self,
            headers: &HeaderMap,
            method: &Method,
            require_admin: bool,
            ip_str: Option<String>,
        ) -> Result<Option<ResolvedAuthIdentity>, AuthRejection> {
            let cookie_name = &self.service.config().session.cookie_name;
            let Some(session_token) = extract_cookie_value(headers, cookie_name) else {
                return Ok(None);
            };

            if !self.acl_policy.allow_cookie_sessions {
                self.emit_denial(None, None, None, None, ip_str, "cookie_sessions_disabled").await;
                return Err(AuthRejection::forbidden("cookie session authentication is disabled"));
            }

            // Enforce CSRF BEFORE authenticating/touching the session to avoid idle-timeout
            // extension and 401/403 status-code oracles on cross-site mutating requests.
            if !matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
                && let Err(err) = verify_csrf(headers, &self.http_state.http_config)
            {
                self.emit_denial(None, None, None, None, ip_str, "csrf_check_failed").await;
                return Err(map_auth_error(&err));
            }

            let principal = match self.service.authenticate_session_token(&session_token).await {
                Ok(p) => p,
                Err(err) => {
                    self.emit_denial(None, None, None, None, ip_str, "invalid_or_expired_session").await;
                    return Err(map_auth_error(&err));
                }
            };

            if principal.must_change_password {
                self.emit_denial(
                    Some(principal.user_id),
                    Some(principal.username),
                    Some(principal.auth_method),
                    Some(principal.session_id),
                    ip_str,
                    "password_change_required",
                )
                .await;
                return Err(AuthRejection::forbidden("password change required before accessing API endpoints"));
            }

            let identity = map_principal_acl(&principal, &self.acl_policy);
            if require_admin && !identity.admin {
                self.emit_denial(
                    Some(identity.user_id),
                    Some(identity.client_name),
                    Some(principal.auth_method),
                    identity.session_id,
                    ip_str,
                    "admin_privileges_required",
                )
                .await;
                return Err(AuthRejection::forbidden("admin privileges required"));
            }

            Ok(Some(identity))
        }

        /// Emit a structured SIEM audit event for an administrative action performed by `identity`.
        pub async fn audit_admin_action(
            &self,
            identity: &ResolvedAuthIdentity,
            action: &str,
            outcome_ok: bool,
            ip: Option<String>,
        ) {
            let (event_type, outcome, severity, reason) = if outcome_ok {
                (AuditEventType::AuthLoginOk, AuditOutcome::Success, 4, format!("admin_action:{action}"))
            } else {
                (AuditEventType::AuthAccessDenied, AuditOutcome::Failure, 6, format!("admin_action_denied:{action}"))
            };
            let method = AuthMethod::from(identity.auth_method);
            let mut ev = AuditEvent::new(event_type, outcome)
                .with_actor(Some(identity.user_id.clone()), Some(identity.client_name.clone()))
                .with_method(method)
                .with_ip(ip)
                .with_reason(reason)
                .with_detail("admin_action", action);
            if let Some(sid) = &identity.session_id {
                ev = ev.with_session_id(sid.clone());
            }
            ev.severity = severity;
            let _ = self.service.emit_audit_event(ev).await;
        }

        async fn emit_denial(
            &self,
            user_id: Option<String>,
            username: Option<String>,
            method: Option<AuthMethod>,
            session_id: Option<String>,
            ip: Option<String>,
            reason: &str,
        ) {
            let mut ev = AuditEvent::new(AuditEventType::AuthAccessDenied, AuditOutcome::Failure)
                .with_actor(user_id, username)
                .with_ip(ip)
                .with_reason(reason);
            if let Some(m) = method {
                ev = ev.with_method(m);
            }
            if let Some(sid) = session_id {
                ev = ev.with_session_id(sid);
            }
            let _ = self.service.emit_audit_event(ev).await;
        }
    }
}

#[cfg(feature = "auth")]
pub use runtime::{RgraphAuthRuntime, map_principal_acl};

const RESERVED_MOUNT_ROOTS: &[&str] = &[
    "v1",
    "admin",
    "paths",
    "nodes",
    "jobs",
    "mcp",
    "schema",
    "components",
    "openapi.json",
    "healthz",
    "readyz",
    "metrics",
];

const fn default_true() -> bool {
    true
}

fn default_mount_prefix() -> String {
    "/auth".to_string()
}

fn default_cookie_name() -> String {
    "rgraph_session".to_string()
}

const fn default_idle_timeout_secs() -> i64 {
    3_600
}

const fn default_absolute_timeout_secs() -> i64 {
    43_200
}

fn default_api_token_prefix() -> String {
    "rg_".to_string()
}

fn default_admin_roles() -> Vec<String> {
    vec!["admin".to_string()]
}

fn default_oidc_scopes() -> Vec<String> {
    vec!["openid".to_string(), "profile".to_string(), "email".to_string()]
}

fn default_groups_claim() -> String {
    "groups".to_string()
}

fn default_ldap_user_filter() -> String {
    "(&(objectClass=user)(sAMAccountName={username}))".to_string()
}

fn default_ldap_group_attribute() -> String {
    "memberOf".to_string()
}

/// Returns `true` when this binary was compiled with `--features auth`.
#[must_use]
pub const fn is_auth_feature_enabled() -> bool {
    cfg!(feature = "auth")
}

fn validate_mount_prefix(prefix: &str) -> Result<(), String> {
    if prefix.is_empty() || prefix == "/" {
        return Err("auth.mount_prefix must be a non-root path starting with '/' (e.g. '/auth')".to_string());
    }
    if !prefix.starts_with('/') {
        return Err(format!("auth.mount_prefix '{prefix}' must start with '/'"));
    }
    if prefix.ends_with('/') {
        return Err(format!("auth.mount_prefix '{prefix}' must not end with '/'"));
    }
    if prefix.contains("//") {
        return Err(format!("auth.mount_prefix '{prefix}' must not contain empty segments ('//')"));
    }
    if prefix.chars().any(|c| c.is_whitespace() || c.is_control() || matches!(c, '?' | '#' | '\\' | '{' | '}' | '*')) {
        return Err(format!(
            "auth.mount_prefix '{prefix}' contains forbidden characters (whitespace, control, query, fragment, backslash, or Axum route capture)"
        ));
    }

    let mut segments = prefix[1..].split('/');
    let Some(first) = segments.next() else {
        return Err("auth.mount_prefix must contain at least one path segment".to_string());
    };
    if RESERVED_MOUNT_ROOTS.iter().any(|r| first.eq_ignore_ascii_case(r)) {
        return Err(format!("auth.mount_prefix '{prefix}' collides with reserved rgraphd route root '/{first}'"));
    }

    for seg in std::iter::once(first).chain(segments) {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(format!("auth.mount_prefix '{prefix}' contains invalid path segment '{seg}'"));
        }
        if !seg.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')) {
            return Err(format!(
                "auth.mount_prefix '{prefix}': segment '{seg}' must contain only ASCII [A-Za-z0-9._-]"
            ));
        }
    }
    Ok(())
}

fn validate_host_port(authority: &str, context: &str) -> Result<(), String> {
    if authority.is_empty() {
        return Err(format!("{context}: missing host"));
    }
    if authority.contains('@') {
        return Err(format!("{context}: embedded userinfo ('@') is forbidden"));
    }
    if let Some(rest) = authority.strip_prefix('[') {
        let Some((ipv6, after)) = rest.split_once(']') else {
            return Err(format!("{context}: unclosed IPv6 host bracket"));
        };
        if ipv6.is_empty() {
            return Err(format!("{context}: empty IPv6 host"));
        }
        if !after.is_empty() {
            let Some(port_str) = after.strip_prefix(':') else {
                return Err(format!("{context}: invalid trailing characters after IPv6 host"));
            };
            let port: u16 = port_str.parse().map_err(|_| format!("{context}: invalid port '{port_str}'"))?;
            if port == 0 {
                return Err(format!("{context}: port must be >= 1"));
            }
        }
        return Ok(());
    }

    let (host, maybe_port) = match authority.rsplit_once(':') {
        Some((h, p)) => (h, Some(p)),
        None => (authority, None),
    };
    if host.is_empty() || host.contains(':') {
        return Err(format!("{context}: invalid host '{authority}'"));
    }
    if let Some(port_str) = maybe_port {
        let port: u16 = port_str.parse().map_err(|_| format!("{context}: invalid port '{port_str}'"))?;
        if port == 0 {
            return Err(format!("{context}: port must be >= 1"));
        }
    }
    Ok(())
}

fn validate_allowed_origin(origin: &str) -> Result<(), String> {
    if origin.is_empty() || origin != origin.trim() {
        return Err("auth.allowed_origins entries must be non-empty without leading or trailing whitespace".to_string());
    }
    if origin == "*" || origin.eq_ignore_ascii_case("null") {
        return Err(format!("auth.allowed_origins entry '{origin}' is forbidden"));
    }
    if origin.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(format!("auth.allowed_origins entry '{origin}' contains whitespace or control characters"));
    }
    let Some((scheme, rest)) = origin.split_once("://") else {
        return Err(format!("auth.allowed_origins entry '{origin}' must start with http:// or https://"));
    };
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return Err(format!("auth.allowed_origins entry '{origin}' must use http:// or https://"));
    }
    if rest.chars().any(|c| matches!(c, '/' | '?' | '#' | '\\')) {
        return Err(format!(
            "auth.allowed_origins entry '{origin}' must be a bare origin without path, query, or fragment"
        ));
    }
    validate_host_port(rest, &format!("auth.allowed_origins['{origin}']"))
}

fn validate_http_url(raw: &str, allow_insecure_http: bool, forbid_query: bool, context: &str) -> Result<(), String> {
    if raw.is_empty() || raw != raw.trim() {
        return Err(format!("{context}: URL must be non-empty without leading or trailing whitespace"));
    }
    if raw.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(format!("{context}: URL must not contain whitespace or control characters"));
    }
    let Some((scheme, rest)) = raw.split_once("://") else {
        return Err(format!("{context}: URL must include http:// or https:// scheme"));
    };
    if scheme.eq_ignore_ascii_case("https") {
        // Always permitted.
    } else if scheme.eq_ignore_ascii_case("http") {
        if !allow_insecure_http {
            return Err(format!("{context}: URL must use https:// unless allow_insecure_http = true"));
        }
    } else {
        return Err(format!("{context}: unsupported URL scheme '{scheme}://'"));
    }
    if forbid_query && (rest.contains('?') || rest.contains('#')) {
        return Err(format!("{context}: URL must not contain query or fragment"));
    }
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    validate_host_port(authority, context)
}

fn validate_ldap_url(
    raw: &str,
    use_starttls: bool,
    allow_insecure_plaintext: bool,
    context: &str,
) -> Result<(), String> {
    if raw.is_empty() || raw != raw.trim() {
        return Err(format!("{context}: URL must be non-empty without leading or trailing whitespace"));
    }
    if raw.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(format!("{context}: URL must not contain whitespace or control characters"));
    }
    let Some((scheme, rest)) = raw.split_once("://") else {
        return Err(format!("{context}: URL must start with ldaps:// or ldap://"));
    };
    let is_ldaps = scheme.eq_ignore_ascii_case("ldaps");
    let is_ldap = scheme.eq_ignore_ascii_case("ldap");
    if !is_ldaps && !is_ldap {
        return Err(format!("{context}: URL must start with ldaps:// or ldap://"));
    }
    if is_ldap && !use_starttls && !allow_insecure_plaintext {
        return Err(format!(
            "{context}: plaintext ldap:// requires use_starttls = true or allow_insecure_plaintext = true"
        ));
    }
    let authority = rest.split('/').next().unwrap_or("");
    validate_host_port(authority, context)
}

fn validate_non_empty_path(path: &std::path::Path, label: &str) -> Result<(), String> {
    if path.as_os_str().is_empty() || path.to_str().is_some_and(|s| s.trim().is_empty()) {
        return Err(format!("{label} cannot be empty"));
    }
    Ok(())
}

/// Role- and group-based fail-closed dataset ACL policy for `[auth.acl]`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AclPolicy {
    /// Case-insensitive group names granting `admin = true` and wildcard dataset access.
    #[serde(default)]
    pub admin_groups: Vec<String>,
    /// Case-insensitive role names granting `admin = true` and wildcard dataset access (default `["admin"]`).
    #[serde(default = "default_admin_roles")]
    pub admin_roles: Vec<String>,
    /// Maps a group name (matched case-insensitively) to allowed dataset names (`"*"` grants all).
    #[serde(default)]
    pub group_graphs: BTreeMap<String, Vec<String>>,
    /// Datasets granted to any authenticated user (default empty -> fail closed!).
    #[serde(default)]
    pub default_graphs: Vec<String>,
    /// Allow browser cookie sessions in addition to scoped API tokens (default `true`).
    #[serde(default = "default_true")]
    pub allow_cookie_sessions: bool,
}

impl Default for AclPolicy {
    fn default() -> Self {
        Self {
            admin_groups: Vec::new(),
            admin_roles: default_admin_roles(),
            group_graphs: BTreeMap::new(),
            default_graphs: Vec::new(),
            allow_cookie_sessions: true,
        }
    }
}

impl AclPolicy {
    /// Validate all configured role, group, and dataset names.
    ///
    /// # Errors
    ///
    /// Returns an error message if any role/group name is blank or has leading/trailing whitespace,
    /// or if any dataset name is invalid.
    pub fn validate(&self) -> Result<(), String> {
        for role in &self.admin_roles {
            if role.is_empty() || role != role.trim() {
                return Err(
                    "auth.acl.admin_roles entries must be non-empty without leading or trailing whitespace".to_string()
                );
            }
        }
        for group in &self.admin_groups {
            if group.is_empty() || group != group.trim() {
                return Err("auth.acl.admin_groups entries must be non-empty without leading or trailing whitespace"
                    .to_string());
            }
        }
        for g in &self.default_graphs {
            if g != g.trim() || (g != "*" && !is_valid_graph_name(g)) {
                return Err(format!("auth.acl.default_graphs: invalid dataset name '{g}'"));
            }
        }
        for (group, graphs) in &self.group_graphs {
            if group.is_empty() || group != group.trim() {
                return Err(
                    "auth.acl.group_graphs keys must be non-empty without leading or trailing whitespace".to_string()
                );
            }
            for g in graphs {
                if g != g.trim() || (g != "*" && !is_valid_graph_name(g)) {
                    return Err(format!("auth.acl.group_graphs['{group}']: invalid dataset name '{g}'"));
                }
            }
        }
        Ok(())
    }
}

/// OIDC Relying Party section (`[[auth.oidc_providers]]`).
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OidcProviderSection {
    pub name: String,
    pub issuer_url: String,
    pub client_id: String,
    #[serde(default)]
    pub client_secret_env: Option<String>,
    pub redirect_uri: String,
    #[serde(default = "default_oidc_scopes")]
    pub scopes: Vec<String>,
    #[serde(default = "default_groups_claim")]
    pub groups_claim: String,
    /// Allow plain `http://` OIDC endpoints (default `false`; local dev/tests only).
    #[serde(default)]
    pub allow_insecure_http: bool,
}

impl fmt::Debug for OidcProviderSection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OidcProviderSection")
            .field("name", &self.name)
            .field("issuer_url", &self.issuer_url)
            .field("client_id", &self.client_id)
            .field("has_client_secret_env", &self.client_secret_env.is_some())
            .field("redirect_uri", &self.redirect_uri)
            .field("scopes", &self.scopes)
            .field("groups_claim", &self.groups_claim)
            .field("allow_insecure_http", &self.allow_insecure_http)
            .finish()
    }
}

impl OidcProviderSection {
    fn validate(&self) -> Result<(), String> {
        if self.name.is_empty() || self.name != self.name.trim() || self.name.chars().any(char::is_control) {
            return Err(
                "auth.oidc_providers: provider name must be non-empty without whitespace padding or control characters"
                    .to_string(),
            );
        }
        let ctx = format!("auth.oidc_providers[{}]", self.name);
        if self.client_id.trim().is_empty() {
            return Err(format!("{ctx}: client_id cannot be empty"));
        }
        if self.groups_claim.trim().is_empty() {
            return Err(format!("{ctx}: groups_claim cannot be empty"));
        }
        if let Some(env_name) = self.client_secret_env.as_deref()
            && env_name.trim().is_empty()
        {
            return Err(format!("{ctx}: client_secret_env cannot be empty when specified"));
        }
        validate_http_url(&self.issuer_url, self.allow_insecure_http, true, &format!("{ctx}.issuer_url"))?;
        validate_http_url(&self.redirect_uri, self.allow_insecure_http, false, &format!("{ctx}.redirect_uri"))?;
        if !self.scopes.is_empty() {
            if self.scopes.iter().any(|s| s.trim().is_empty()) {
                return Err(format!("{ctx}: scopes entries cannot be empty"));
            }
            if !self.scopes.iter().any(|s| s == "openid") {
                return Err(format!("{ctx}: scopes must include 'openid'"));
            }
        }
        Ok(())
    }
}

/// LDAP / Active Directory provider section (`[[auth.ldap_providers]]`).
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LdapProviderSection {
    pub name: String,
    pub url: String,
    pub bind_dn: String,
    pub bind_password_env: String,
    pub user_base_dn: String,
    #[serde(default = "default_ldap_user_filter")]
    pub user_filter: String,
    #[serde(default = "default_ldap_group_attribute")]
    pub group_attribute: String,
    #[serde(default)]
    pub use_starttls: bool,
    /// Plaintext `ldap://` without `StartTLS` is forbidden by default; set `true` only for isolated dev/tests.
    #[serde(default)]
    pub allow_insecure_plaintext: bool,
}

impl fmt::Debug for LdapProviderSection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LdapProviderSection")
            .field("name", &self.name)
            .field("url", &self.url)
            .field("bind_dn", &self.bind_dn)
            .field("has_bind_password_env", &!self.bind_password_env.trim().is_empty())
            .field("user_base_dn", &self.user_base_dn)
            .field("user_filter", &self.user_filter)
            .field("group_attribute", &self.group_attribute)
            .field("use_starttls", &self.use_starttls)
            .field("allow_insecure_plaintext", &self.allow_insecure_plaintext)
            .finish()
    }
}

impl LdapProviderSection {
    fn validate(&self) -> Result<(), String> {
        if self.name.is_empty() || self.name != self.name.trim() || self.name.chars().any(char::is_control) {
            return Err(
                "auth.ldap_providers: provider name must be non-empty without whitespace padding or control characters"
                    .to_string(),
            );
        }
        if self.name.eq_ignore_ascii_case("local") {
            return Err("auth.ldap_providers: provider name 'local' is reserved".to_string());
        }
        let ctx = format!("auth.ldap_providers[{}]", self.name);
        validate_ldap_url(&self.url, self.use_starttls, self.allow_insecure_plaintext, &format!("{ctx}.url"))?;
        if self.bind_dn.trim().is_empty() {
            return Err(format!("{ctx}: bind_dn cannot be empty"));
        }
        if self.bind_password_env.trim().is_empty() {
            return Err(format!("{ctx}: bind_password_env cannot be empty"));
        }
        if self.user_base_dn.trim().is_empty() {
            return Err(format!("{ctx}: user_base_dn cannot be empty"));
        }
        if !self.user_filter.contains("{username}") {
            return Err(format!("{ctx}: user_filter must contain '{{username}}'"));
        }
        if self.group_attribute.trim().is_empty() {
            return Err(format!("{ctx}: group_attribute cannot be empty"));
        }
        Ok(())
    }
}

/// Strict TOML configuration for `[auth]` in `rgraphd.toml`.
///
/// Always compiled so `settings.rs` can deserialize `[auth]` and fail fast with a clear error
/// if `enabled = true` on a binary compiled without `--features auth`.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthSectionConfig {
    /// Master enable switch for `unbatch-auth` enterprise authentication (default `false`).
    #[serde(default)]
    pub enabled: bool,
    /// HTTP route prefix where `/auth/*` endpoints are mounted (default `"/auth"`).
    #[serde(default = "default_mount_prefix")]
    pub mount_prefix: String,
    /// Optional path to a single-file pure-Rust `redb` auth database (`None` = in-memory store).
    /// Requires `master_key_env` when set so encrypted secrets survive restarts.
    #[serde(default)]
    pub store_path: Option<PathBuf>,
    /// Set the `Secure` attribute on session cookies (default `true`).
    #[serde(default = "default_true")]
    pub cookie_secure: bool,
    /// Session cookie name (default `"rgraph_session"`).
    #[serde(default = "default_cookie_name")]
    pub cookie_name: String,
    /// Sliding session idle timeout in seconds (default `3600`).
    #[serde(default = "default_idle_timeout_secs")]
    pub idle_timeout_secs: i64,
    /// Absolute maximum session lifetime in seconds (default `43200`).
    #[serde(default = "default_absolute_timeout_secs")]
    pub absolute_timeout_secs: i64,
    /// Allowed browser origins for CSRF checks on cookie-authenticated mutations.
    #[serde(default)]
    pub allowed_origins: Vec<String>,
    /// Explicitly opt out of `Origin`/`Referer` allowlist enforcement when `allowed_origins` is
    /// empty (default `false`; intended only for local dev or non-browser test harnesses).
    #[serde(default)]
    pub allow_any_origin_insecure: bool,
    /// Environment variable holding a 64-char hex or base64 32-byte `MasterKey`.
    /// Required whenever `store_path` is set.
    #[serde(default)]
    pub master_key_env: Option<String>,
    /// Optional initial local administrator username (idempotently created on startup).
    #[serde(default)]
    pub bootstrap_admin_username: Option<String>,
    /// Environment variable holding the initial administrator password (never stored in TOML).
    #[serde(default)]
    pub bootstrap_admin_password_env: Option<String>,
    /// Prefix for `unbatch-auth` scoped API tokens (default `"rg_"`).
    #[serde(default = "default_api_token_prefix")]
    pub api_token_prefix: String,
    /// Configured OIDC providers (`[[auth.oidc_providers]]`).
    #[serde(default)]
    pub oidc_providers: Vec<OidcProviderSection>,
    /// Configured LDAP/AD providers (`[[auth.ldap_providers]]`).
    #[serde(default)]
    pub ldap_providers: Vec<LdapProviderSection>,
    /// Optional path to an append-only CEF SIEM audit log file.
    #[serde(default)]
    pub cef_audit_file: Option<PathBuf>,
    /// Role- and group-based fail-closed dataset ACL policy (`[auth.acl]`).
    #[serde(default)]
    pub acl: AclPolicy,
}

impl Default for AuthSectionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            mount_prefix: default_mount_prefix(),
            store_path: None,
            cookie_secure: true,
            cookie_name: default_cookie_name(),
            idle_timeout_secs: default_idle_timeout_secs(),
            absolute_timeout_secs: default_absolute_timeout_secs(),
            allowed_origins: Vec::new(),
            allow_any_origin_insecure: false,
            master_key_env: None,
            bootstrap_admin_username: None,
            bootstrap_admin_password_env: None,
            api_token_prefix: default_api_token_prefix(),
            oidc_providers: Vec::new(),
            ldap_providers: Vec::new(),
            cef_audit_file: None,
            acl: AclPolicy::default(),
        }
    }
}

impl fmt::Debug for AuthSectionConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthSectionConfig")
            .field("enabled", &self.enabled)
            .field("mount_prefix", &self.mount_prefix)
            .field("store_path", &self.store_path)
            .field("cookie_secure", &self.cookie_secure)
            .field("cookie_name", &self.cookie_name)
            .field("idle_timeout_secs", &self.idle_timeout_secs)
            .field("absolute_timeout_secs", &self.absolute_timeout_secs)
            .field("allowed_origins", &self.allowed_origins)
            .field("allow_any_origin_insecure", &self.allow_any_origin_insecure)
            .field("has_master_key_env", &self.master_key_env.is_some())
            .field("bootstrap_admin_username", &self.bootstrap_admin_username)
            .field("has_bootstrap_admin_password_env", &self.bootstrap_admin_password_env.is_some())
            .field("api_token_prefix", &self.api_token_prefix)
            .field("oidc_providers", &self.oidc_providers)
            .field("ldap_providers", &self.ldap_providers)
            .field("cef_audit_file", &self.cef_audit_file)
            .field("acl", &self.acl)
            .finish()
    }
}

impl AuthSectionConfig {
    /// Validate static configuration invariants (and fail fast when `[auth]` is enabled in a binary
    /// compiled without `--features auth`).
    ///
    /// # Errors
    ///
    /// Returns a descriptive error string if any field violates invariants or if `enabled = true`
    /// without `feature = "auth"`.
    pub fn validate(&self) -> Result<(), String> {
        self.validate_inner(true)
    }

    fn validate_inner(&self, require_master_key_env_for_store: bool) -> Result<(), String> {
        if self.enabled && !is_auth_feature_enabled() {
            return Err("config enables [auth], but rgraphd was compiled without --features auth".to_string());
        }
        validate_mount_prefix(&self.mount_prefix)?;
        if let Some(path) = &self.store_path {
            validate_non_empty_path(path, "auth.store_path")?;
            if require_master_key_env_for_store && self.master_key_env.is_none() {
                return Err(
                    "auth.master_key_env is required when auth.store_path is set so encrypted secrets survive restarts"
                        .to_string(),
                );
            }
        }
        if let Some(path) = &self.cef_audit_file {
            validate_non_empty_path(path, "auth.cef_audit_file")?;
        }
        if self.idle_timeout_secs < 1 {
            return Err("auth.idle_timeout_secs must be >= 1".to_string());
        }
        if self.absolute_timeout_secs < 1 {
            return Err("auth.absolute_timeout_secs must be >= 1".to_string());
        }
        if self.idle_timeout_secs > self.absolute_timeout_secs {
            return Err("auth.idle_timeout_secs cannot exceed auth.absolute_timeout_secs".to_string());
        }
        if self.cookie_name.trim().is_empty()
            || self
                .cookie_name
                .bytes()
                .any(|b| b <= 0x20 || b == 0x7f || matches!(b, b';' | b',' | b'=' | b'"' | b'\\'))
        {
            return Err("auth.cookie_name must be a valid non-empty HTTP cookie token".to_string());
        }
        let prefix = self.api_token_prefix.as_str();
        if prefix.len() < 2
            || prefix.len() > 16
            || !prefix.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err("auth.api_token_prefix must be 2..=16 ASCII alphanumeric, '_', or '-' characters".to_string());
        }
        for origin in &self.allowed_origins {
            validate_allowed_origin(origin)?;
        }
        if self.bootstrap_admin_username.is_some() != self.bootstrap_admin_password_env.is_some() {
            return Err(
                "auth.bootstrap_admin_username and auth.bootstrap_admin_password_env must both be set or both omitted"
                    .to_string(),
            );
        }
        if let Some(username) = self.bootstrap_admin_username.as_deref()
            && username.trim().is_empty()
        {
            return Err("auth.bootstrap_admin_username cannot be empty".to_string());
        }
        if let Some(env_name) = self.bootstrap_admin_password_env.as_deref()
            && env_name.trim().is_empty()
        {
            return Err("auth.bootstrap_admin_password_env cannot be empty".to_string());
        }
        if let Some(env_name) = self.master_key_env.as_deref()
            && env_name.trim().is_empty()
        {
            return Err("auth.master_key_env cannot be empty".to_string());
        }

        let mut seen_oidc = BTreeSet::new();
        for oidc in &self.oidc_providers {
            oidc.validate()?;
            if !seen_oidc.insert(oidc.name.to_ascii_lowercase()) {
                return Err(format!("auth.oidc_providers: duplicate provider name '{}'", oidc.name));
            }
        }

        let mut seen_ldap = BTreeSet::new();
        for ldap in &self.ldap_providers {
            ldap.validate()?;
            if !seen_ldap.insert(ldap.name.to_ascii_lowercase()) {
                return Err(format!("auth.ldap_providers: duplicate provider name '{}'", ldap.name));
            }
        }

        self.acl.validate()?;
        Ok(())
    }
}

/// Authentication method recorded on a [`ResolvedAuthIdentity`] for accurate SIEM auditing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ResolvedAuthMethod {
    Local,
    Oidc,
    Ldap,
    Saml,
    WebAuthn,
    KzEds,
    ApiToken,
}

impl ResolvedAuthMethod {
    /// Canonical snake-case identifier matching `unbatch-auth` SIEM labels.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Oidc => "oidc",
            Self::Ldap => "ldap",
            Self::Saml => "saml",
            Self::WebAuthn => "webauthn",
            Self::KzEds => "kz_eds",
            Self::ApiToken => "api_token",
        }
    }
}

/// Fail-closed authorization identity resolved from an authenticated `unbatch-auth` principal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedAuthIdentity {
    /// Display/audit client name (principal username, falling back to `user_id`).
    pub client_name: String,
    /// Stable internal user identifier.
    pub user_id: String,
    /// Whether this caller is authorized for `/admin/*` operations.
    pub admin: bool,
    /// Authorized dataset allowlist (`None` = wildcard `*` / all datasets; `Some(vec![])` = DENY ALL).
    pub allowed_graphs: Option<Vec<String>>,
    /// `true` when authenticated via a scoped API token rather than an interactive session.
    pub is_api_token: bool,
    /// Original authentication method (`Local`, `Oidc`, `Ldap`, `ApiToken`, etc.) for SIEM logs.
    pub auth_method: ResolvedAuthMethod,
    /// Session or token identifier (`externalId` in CEF audit logs).
    pub session_id: Option<String>,
}

impl ResolvedAuthIdentity {
    /// Returns `true` if this identity is permitted to query or inspect `dataset`.
    #[must_use]
    pub fn can_access_graph(&self, dataset: &str) -> bool {
        match self.allowed_graphs.as_deref() {
            None => true,
            Some(list) => list.iter().any(|g| g == dataset),
        }
    }
}

/// Structured HTTP rejection emitted by `RgraphAuthRuntime::authenticate_request`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthRejection {
    pub status: StatusCode,
    pub error: &'static str,
    pub detail: String,
}

impl AuthRejection {
    /// Create a `401 Unauthorized` rejection.
    #[must_use]
    pub fn unauthorized(detail: impl Into<String>) -> Self {
        Self { status: StatusCode::UNAUTHORIZED, error: "unauthorized", detail: detail.into() }
    }

    /// Create a `403 Forbidden` rejection.
    #[must_use]
    pub fn forbidden(detail: impl Into<String>) -> Self {
        Self { status: StatusCode::FORBIDDEN, error: "forbidden", detail: detail.into() }
    }

    /// Create a `429 Too Many Requests` rejection.
    #[must_use]
    pub fn rate_limited(detail: impl Into<String>) -> Self {
        Self { status: StatusCode::TOO_MANY_REQUESTS, error: "rate_limited", detail: detail.into() }
    }

    /// Create a `500 Internal Server Error` rejection.
    #[must_use]
    pub fn internal(detail: impl Into<String>) -> Self {
        Self { status: StatusCode::INTERNAL_SERVER_ERROR, error: "auth_error", detail: detail.into() }
    }
}

impl fmt::Display for AuthRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({}): {}", self.status.as_u16(), self.error, self.detail)
    }
}

impl std::error::Error for AuthRejection {}

impl IntoResponse for AuthRejection {
    fn into_response(self) -> Response {
        let body = Json(ErrorResponse { error: self.error.to_string(), detail: self.detail });
        if self.status == StatusCode::UNAUTHORIZED {
            (self.status, [(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"))], body).into_response()
        } else {
            (self.status, body).into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_oidc(name: &str) -> OidcProviderSection {
        OidcProviderSection {
            name: name.to_string(),
            issuer_url: "https://idp.example.com".to_string(),
            client_id: "rgraph".to_string(),
            client_secret_env: Some("OIDC_SECRET_ENV".to_string()),
            redirect_uri: format!("https://graph.example.com/auth/oidc/{name}/callback"),
            scopes: default_oidc_scopes(),
            groups_claim: "groups".to_string(),
            allow_insecure_http: false,
        }
    }

    fn sample_ldap(name: &str) -> LdapProviderSection {
        LdapProviderSection {
            name: name.to_string(),
            url: "ldaps://ad.example.com:636".to_string(),
            bind_dn: "cn=svc,dc=example,dc=com".to_string(),
            bind_password_env: "LDAP_PW_ENV".to_string(),
            user_base_dn: "ou=Users,dc=example,dc=com".to_string(),
            user_filter: default_ldap_user_filter(),
            group_attribute: default_ldap_group_attribute(),
            use_starttls: false,
            allow_insecure_plaintext: false,
        }
    }

    #[test]
    fn auth_section_config_defaults_and_toml_roundtrip() {
        let cfg = AuthSectionConfig::default();
        assert!(!cfg.enabled);
        assert_eq!(cfg.mount_prefix, "/auth");
        assert!(cfg.cookie_secure);
        assert_eq!(cfg.cookie_name, "rgraph_session");
        assert_eq!(cfg.idle_timeout_secs, 3_600);
        assert_eq!(cfg.absolute_timeout_secs, 43_200);
        assert_eq!(cfg.api_token_prefix, "rg_");
        assert_eq!(cfg.acl.default_graphs, Vec::<String>::new());
        assert_eq!(cfg.acl.admin_roles, vec!["admin".to_string()]);
        assert!(cfg.acl.allow_cookie_sessions);
        cfg.validate().expect("disabled default config must validate");

        let parsed: AuthSectionConfig = toml::from_str(
            r#"
enabled = false
mount_prefix = "/auth"
api_token_prefix = "rg_"
allowed_origins = ["https://graph.example.com", "http://localhost:8080"]

[acl]
admin_groups = ["Graph-Admins"]
default_graphs = []

[acl.group_graphs]
analysts = ["procurement", "icij"]
"#,
        )
        .expect("parse auth section");
        parsed.validate().expect("valid auth section");
        assert_eq!(parsed.acl.group_graphs["analysts"], vec!["procurement".to_string(), "icij".to_string()]);
    }

    #[test]
    fn mount_prefix_validation_rejects_traversal_captures_and_reserved_roots() {
        for valid in ["/auth", "/api/auth", "/v2/sso_login", "/_auth-1.0"] {
            assert!(validate_mount_prefix(valid).is_ok(), "expected '{valid}' to be valid");
        }
        let invalid = [
            "",
            "/",
            "auth",
            "/auth/",
            "//auth",
            "/auth//login",
            "/auth/../admin",
            "/./auth",
            "/auth?x=1",
            "/auth#frag",
            r"/auth\x",
            "/auth/{id}",
            "/auth/*",
            "/auth /x",
            "/auth\n",
            "/v1",
            "/V1/auth",
            "/admin",
            "/ADMIN/auth",
            "/mcp",
            "/paths",
            "/nodes",
            "/jobs",
            "/schema",
            "/components",
            "/openapi.json",
            "/healthz",
            "/readyz",
            "/metrics",
        ];
        for bad in invalid {
            assert!(validate_mount_prefix(bad).is_err(), "expected '{bad}' to be rejected");
        }
    }

    #[test]
    fn persistent_store_requires_master_key_env_and_non_empty_paths() {
        let mut cfg = AuthSectionConfig { store_path: Some(PathBuf::from("./data/auth.redb")), ..Default::default() };
        let err = cfg.validate().expect_err("persistent store_path without master_key_env must fail");
        assert!(err.contains("master_key_env"), "{err}");

        cfg.master_key_env = Some("RGRAPH_MASTER_KEY".to_string());
        cfg.validate().expect("persistent store_path with master_key_env must pass");

        let empty_store = AuthSectionConfig {
            store_path: Some(PathBuf::from("   ")),
            master_key_env: Some("RGRAPH_MASTER_KEY".to_string()),
            ..Default::default()
        };
        assert!(empty_store.validate().is_err(), "blank store_path must fail");

        let empty_cef = AuthSectionConfig { cef_audit_file: Some(PathBuf::new()), ..Default::default() };
        assert!(empty_cef.validate().is_err(), "empty cef_audit_file must fail");
    }

    #[test]
    fn validates_oidc_ldap_origins_and_acl_whitespace() {
        // Feature gate + basic invariants.
        let enabled_cfg = AuthSectionConfig { enabled: true, ..AuthSectionConfig::default() };
        if is_auth_feature_enabled() {
            assert!(enabled_cfg.validate().is_ok());
        } else {
            let err = enabled_cfg.validate().expect_err("must fail fast when feature = auth is absent");
            assert!(err.contains("without --features auth"), "{err}");
        }

        // Allowed origins validation.
        for bad_origin in [
            "",
            "*",
            "null",
            "NULL",
            " https://a.example",
            "ftp://a.example",
            "https://user:pw@a.example",
            "https://a.example/path",
            "https://a.example?q=1",
            "https://a.example#frag",
            "https://a.example:0",
            "https://a.example:notaport",
        ] {
            let cfg = AuthSectionConfig { allowed_origins: vec![bad_origin.to_string()], ..Default::default() };
            assert!(cfg.validate().is_err(), "expected origin '{bad_origin}' to fail");
        }
        let ipv6_origin =
            AuthSectionConfig { allowed_origins: vec!["http://[::1]:8080".to_string()], ..Default::default() };
        assert!(ipv6_origin.validate().is_ok());

        // OIDC validation: duplicates, insecure http, missing openid scope, blank secret env.
        let mut oidc_dup = AuthSectionConfig::default();
        oidc_dup.oidc_providers.push(sample_oidc("Corp"));
        oidc_dup.oidc_providers.push(sample_oidc("corp"));
        assert!(oidc_dup.validate().is_err(), "case-insensitive duplicate OIDC name must fail");

        let mut oidc_http = sample_oidc("dev");
        oidc_http.issuer_url = "http://idp.local".to_string();
        assert!(
            AuthSectionConfig { oidc_providers: vec![oidc_http.clone()], ..Default::default() }.validate().is_err()
        );
        oidc_http.allow_insecure_http = true;
        assert!(AuthSectionConfig { oidc_providers: vec![oidc_http], ..Default::default() }.validate().is_ok());

        let mut oidc_no_openid = sample_oidc("corp");
        oidc_no_openid.scopes = vec!["profile".to_string()];
        assert!(AuthSectionConfig { oidc_providers: vec![oidc_no_openid], ..Default::default() }.validate().is_err());

        let mut oidc_blank_env = sample_oidc("corp");
        oidc_blank_env.client_secret_env = Some("  ".to_string());
        assert!(AuthSectionConfig { oidc_providers: vec![oidc_blank_env], ..Default::default() }.validate().is_err());

        // LDAP validation: reserved 'local', duplicates, plaintext ldap://, missing {username}.
        let mut ldap_local = sample_ldap("Local");
        assert!(
            AuthSectionConfig { ldap_providers: vec![ldap_local.clone()], ..Default::default() }.validate().is_err()
        );
        ldap_local.name = "ad".to_string();
        let mut ldap_dup = AuthSectionConfig::default();
        ldap_dup.ldap_providers.push(sample_ldap("AD"));
        ldap_dup.ldap_providers.push(sample_ldap("ad"));
        assert!(ldap_dup.validate().is_err(), "duplicate LDAP name must fail");

        let mut ldap_plain = sample_ldap("ad");
        ldap_plain.url = "ldap://ad.local:389".to_string();
        assert!(
            AuthSectionConfig { ldap_providers: vec![ldap_plain.clone()], ..Default::default() }.validate().is_err()
        );
        ldap_plain.use_starttls = true;
        assert!(AuthSectionConfig { ldap_providers: vec![ldap_plain], ..Default::default() }.validate().is_ok());

        let mut ldap_bad_filter = sample_ldap("ad");
        ldap_bad_filter.user_filter = "(uid=static)".to_string();
        assert!(AuthSectionConfig { ldap_providers: vec![ldap_bad_filter], ..Default::default() }.validate().is_err());

        // ACL leading/trailing whitespace rejected.
        let mut acl_ws = AuthSectionConfig::default();
        acl_ws.acl.admin_groups = vec![" admins".to_string()];
        assert!(acl_ws.validate().is_err(), "leading whitespace in admin_groups must fail");

        let mut acl_role_ws = AuthSectionConfig::default();
        acl_role_ws.acl.admin_roles = vec!["admin ".to_string()];
        assert!(acl_role_ws.validate().is_err(), "trailing whitespace in admin_roles must fail");

        let mut acl_key_ws = AuthSectionConfig::default();
        acl_key_ws.acl.group_graphs.insert(" analysts".to_string(), vec!["default".to_string()]);
        assert!(acl_key_ws.validate().is_err(), "whitespace in group_graphs key must fail");
    }

    #[test]
    fn debug_impls_never_leak_sensitive_env_names_or_secrets() {
        let cfg = AuthSectionConfig {
            master_key_env: Some("SUPER_SECRET_KEY_ENV".to_string()),
            bootstrap_admin_password_env: Some("SUPER_SECRET_PW_ENV".to_string()),
            oidc_providers: vec![sample_oidc("corp")],
            ldap_providers: vec![sample_ldap("ad")],
            ..AuthSectionConfig::default()
        };
        let rendered = format!("{cfg:?}");
        assert!(!rendered.contains("SUPER_SECRET_KEY_ENV"));
        assert!(!rendered.contains("SUPER_SECRET_PW_ENV"));
        assert!(!rendered.contains("OIDC_SECRET_ENV"));
        assert!(!rendered.contains("LDAP_PW_ENV"));
    }
}
