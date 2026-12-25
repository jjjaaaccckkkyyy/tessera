//! First-party identity, OAuth 2.1 authorization server, BFF sessions, and stateless ECDSA P-256 (`ES256`) JWT verification.

mod config;
mod ddb;
mod identity;
mod keys;
mod oauth;
mod session;
mod store;
mod verifier;

use std::sync::{Arc, RwLock};

use axum::Router;
use axum::http::{HeaderMap, header};

pub use config::{
    ACTOR_SCOPE, AuthConfig, DEFAULT_AUTH_TABLE, DEFAULT_SCOPES, GrantType, OAuthClientConfig,
    OPENID_SCOPE, PUBLIC_SCOPES, SigningKeyConfig, is_public_scope,
};
pub use store::{AUTH_SUB_GSI_NAME, ensure_auth_table};
pub use verifier::{
    ID_TOKEN_HEADER, JwtVerifier, VerifiedIdentity, protected_resource_metadata_router,
    www_authenticate_header,
};

use config::ValidatedConfig;
use keys::{KeyRing, now_epoch_secs};
use oauth::{AuthCore, oauth_router};
use session::{authenticate_bff_with_csrf, issue_bff_session_headers};
use store::AuthStore;

/// Decoupled ownership predicate checking whether `agent_id` belongs to
/// `user_id` before `tessera-auth` mints a delegated internal MCP token.
pub trait AgentOwnershipChecker: Send + Sync {
    fn owns_agent<'a>(
        &'a self,
        user_id: &'a str,
        agent_id: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<bool>> + Send + 'a>>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Principal {
    pub sub: String,
    pub client_id: String,
    pub exp: u64,
    pub scopes: Vec<String>,
    pub act_sub: Option<String>,
    pub agent_id: Option<String>,
}

impl Principal {
    pub fn has_scope(&self, scope: &str) -> bool {
        self.scopes.iter().any(|s| s == scope)
    }
}

#[derive(Clone)]
pub struct Auth {
    core: Arc<AuthCore>,
    identity_router: Router,
}

impl Auth {
    /// Constructs an [`Auth`] instance backed by a preprovisioned DynamoDB table.
    ///
    /// The table at `config.table` must already exist with a single string partition
    /// key `pk` (no sort key) and TTL attribute `expires_at`.
    pub fn new(config: AuthConfig, client: aws_sdk_dynamodb::Client) -> anyhow::Result<Self> {
        let store = AuthStore::dynamodb(client.clone(), config.table.clone());
        let validated = ValidatedConfig::parse(&config)?;
        let keyring = KeyRing::from_config(&config.signing_keys)?;
        Self::build(config, validated, keyring, store, Some(client), None)
    }

    /// Constructs an [`Auth`] instance backed by a preprovisioned DynamoDB table
    /// and an AWS KMS client for `kmsKeyId` signing keys.
    pub async fn new_with_kms(
        config: AuthConfig,
        client: aws_sdk_dynamodb::Client,
        kms: aws_sdk_kms::Client,
    ) -> anyhow::Result<Self> {
        let store = AuthStore::dynamodb(client.clone(), config.table.clone());
        let validated = ValidatedConfig::parse(&config)?;
        let keyring = KeyRing::from_config_with_kms(&config.signing_keys, Some(&kms)).await?;
        Self::build(config, validated, keyring, store, Some(client), Some(kms))
    }

    /// Constructs a hermetic in-memory [`Auth`] instance for tests.
    pub fn memory(config: AuthConfig) -> anyhow::Result<Self> {
        let store = AuthStore::memory();
        let validated = ValidatedConfig::parse(&config)?;
        let keyring = KeyRing::from_config(&config.signing_keys)?;
        Self::build(config, validated, keyring, store, None, None)
    }

    /// Constructs a hermetic in-memory [`Auth`] instance for tests with an AWS KMS client.
    pub async fn memory_with_kms(
        config: AuthConfig,
        kms: aws_sdk_kms::Client,
    ) -> anyhow::Result<Self> {
        let store = AuthStore::memory();
        let validated = ValidatedConfig::parse(&config)?;
        let keyring = KeyRing::from_config_with_kms(&config.signing_keys, Some(&kms)).await?;
        Self::build(config, validated, keyring, store, None, Some(kms))
    }

    fn build(
        config: AuthConfig,
        validated: ValidatedConfig,
        keyring: KeyRing,
        store: AuthStore,
        optional_client: Option<aws_sdk_dynamodb::Client>,
        kms_client: Option<aws_sdk_kms::Client>,
    ) -> anyhow::Result<Self> {
        let id = identity::Identity::new(
            config.origin.clone(),
            config.rp_id.clone(),
            config.mail_url.clone(),
            config.mail_token.clone(),
            optional_client,
            config.table.clone(),
        )?;
        let core = Arc::new(AuthCore {
            config: validated,
            store,
            identity_store: id.store(),
            keyring: RwLock::new(keyring),
            kms_client,
            jti_replay: std::sync::Mutex::new(std::collections::HashMap::new()),
            agent_ownership: RwLock::new(None),
        });

        let core_for_session = Arc::clone(&core);
        let session_issuer: identity::SessionIssuer = Arc::new(move |sub: String| {
            let core = Arc::clone(&core_for_session);
            Box::pin(
                async move { issue_bff_session_headers(&core.config, &core.store, &sub).await },
            )
        });

        let core_for_auth = Arc::clone(&core);
        let authenticator: identity::RequestAuthenticator = Arc::new(move |headers: HeaderMap| {
            let core = Arc::clone(&core_for_auth);
            Box::pin(async move { authenticate_request(&core, &headers).await })
        });

        let identity_router = identity::router(id, session_issuer, authenticator);

        Ok(Self {
            core,
            identity_router,
        })
    }

    /// Installs the `agent_id <> user_id` ownership checker used by RFC 8693
    /// delegated token exchange.
    pub fn with_agent_ownership_checker(self, checker: Arc<dyn AgentOwnershipChecker>) -> Self {
        *self
            .core
            .agent_ownership
            .write()
            .expect("agent ownership write lock") = Some(checker);
        self
    }

    /// Returns a state-resolved Axum router serving OAuth discovery, JWKS,
    /// authorization/token/device/revocation/session endpoints, and merged identity routes.
    pub fn router(&self) -> Router {
        oauth_router(Arc::clone(&self.core)).merge(self.identity_router.clone())
    }

    /// Authenticates an incoming request from `headers`.
    ///
    /// - `Authorization: Bearer <jwt>` is verified statelessly with ECDSA P-256 against
    ///   the in-memory JWKS keyring (pinned `iss`, `aud`, `kid`, `exp`, `alg=ES256`)
    ///   without touching DynamoDB.
    /// - BFF cookie sessions require matching `Origin` (or `Referer` origin) and
    ///   double-submit `X-CSRF-Token` bound to the server-side session record.
    pub async fn authenticate(&self, headers: &HeaderMap) -> Option<Principal> {
        authenticate_request(&self.core, headers).await
    }

    /// Installs a new active P-256 signing key while keeping existing verification keys
    /// in the JWKS so non-expired tokens remain valid during rotation.
    pub fn rotate_signing_key(
        &self,
        kid: impl Into<String>,
        private_key_pem: &str,
    ) -> anyhow::Result<()> {
        let kid = kid.into();
        let mut guard = self.core.keyring.write().expect("keyring write lock");
        let res = guard.rotate_signing_key(kid.clone(), private_key_pem);
        if res.is_ok() {
            log::debug!(kid:% = kid; "signing key rotated");
        }
        res
    }

    /// Installs a new active AWS KMS P-256 signing key while keeping existing
    /// verification keys in the JWKS so non-expired tokens remain valid during rotation.
    pub async fn rotate_kms_signing_key(
        &self,
        kid: impl Into<String>,
        kms_key_id: impl Into<String>,
    ) -> anyhow::Result<()> {
        let kid = kid.into();
        let kid_trimmed = kid.trim().to_owned();
        if kid_trimmed.is_empty() {
            anyhow::bail!("new signing key kid must not be empty");
        }
        let kms_key_id = kms_key_id.into();
        let key_id_trimmed = kms_key_id.trim().to_owned();
        if key_id_trimmed.is_empty() {
            anyhow::bail!("signing key {kid_trimmed} kmsKeyId must not be empty");
        }
        let kms_client = self
            .core
            .kms_client
            .clone()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Auth instance has no KMS client configured (use Auth::new_with_kms or Auth::memory_with_kms)"
                )
            })?;
        // Check duplicate kid before remote KMS call; install_rotated_key re-checks under lock.
        if self
            .core
            .keyring
            .read()
            .expect("keyring read lock")
            .has_kid(&kid_trimmed)
        {
            anyhow::bail!("signing key kid {kid_trimmed} already exists in keyring");
        }
        let vk = keys::fetch_kms_verifying_key(&kms_client, &key_id_trimmed).await?;
        let mut guard = self.core.keyring.write().expect("keyring write lock");
        let res = guard.install_rotated_key(
            kid_trimmed.clone(),
            keys::ActiveSigner::Kms {
                client: kms_client,
                key_id: key_id_trimmed,
            },
            vk,
        );
        if res.is_ok() {
            log::debug!(kid:% = kid_trimmed; "kms signing key rotated");
        }
        res
    }

    /// Removes a retired verification key from the JWKS and verification map.
    pub fn retire_verifying_key(&self, kid: &str) -> anyhow::Result<()> {
        let mut guard = self.core.keyring.write().expect("keyring write lock");
        let res = guard.retire_verifying_key(kid);
        if res.is_ok() {
            log::debug!(kid:% = kid; "verifying key retired");
        }
        res
    }

    pub fn active_kid(&self) -> String {
        let guard = self.core.keyring.read().expect("keyring read lock");
        guard.active_kid().to_owned()
    }

    pub fn issuer(&self) -> &str {
        &self.core.config.issuer
    }

    pub fn audience(&self) -> &str {
        &self.core.config.audience
    }

    pub fn origin(&self) -> &str {
        &self.core.config.origin
    }

    pub fn jwks_json(&self) -> serde_json::Value {
        let guard = self.core.keyring.read().expect("keyring read lock");
        guard.jwks_json()
    }

    /// Issues BFF session and CSRF `Set-Cookie` headers for an already-verified `sub`.
    pub async fn issue_session(&self, sub: &str) -> anyhow::Result<HeaderMap> {
        issue_bff_session_headers(&self.core.config, &self.core.store, sub).await
    }
}

pub(crate) async fn authenticate_request(
    core: &AuthCore,
    headers: &HeaderMap,
) -> Option<Principal> {
    let mut credentials = headers.get_all(header::AUTHORIZATION).iter();
    if let Some(authz) = credentials.next() {
        if credentials.next().is_some() {
            log::debug!(
                mode = "bearer",
                reason = "multiple_authorization_headers";
                "auth rejected"
            );
            return None;
        }
        let Some(raw) = authz.to_str().ok().map(str::trim) else {
            log::debug!(
                mode = "bearer",
                reason = "non_utf8_authorization_header";
                "auth rejected"
            );
            return None;
        };
        let Some((scheme, token)) = raw.split_once(' ') else {
            log::debug!(
                mode = "bearer",
                reason = "malformed_authorization_header";
                "auth rejected"
            );
            return None;
        };
        if !scheme.eq_ignore_ascii_case("bearer") {
            log::debug!(
                mode = "bearer",
                reason = "unsupported_scheme";
                "auth rejected"
            );
            return None;
        }
        let token = token.trim();
        if token.is_empty() {
            log::debug!(mode = "bearer", reason = "empty_token"; "auth rejected");
            return None;
        }
        let now = now_epoch_secs();
        let guard = core.keyring.read().expect("keyring read lock");
        let principal =
            guard.verify_access_token(token, &core.config.issuer, &core.config.audience, now);
        if let Some(ref p) = principal {
            log::debug!(
                mode = "bearer",
                subject:% = p.sub,
                client_id:% = p.client_id,
                scope_count = p.scopes.len();
                "auth accepted"
            );
        }
        return principal;
    }

    let now = now_epoch_secs();
    let result = authenticate_bff_with_csrf(&core.config, &core.store, headers, now)
        .await
        .map(|(principal, _)| principal);
    if let Some(ref p) = result {
        log::debug!(
            mode = "bff",
            subject:% = p.sub,
            client_id:% = p.client_id,
            scope_count = p.scopes.len();
            "auth accepted"
        );
    }
    result
}

#[cfg(feature = "test-support")]
mod test_support {
    use p256::ecdsa::SigningKey;
    use p256::pkcs8::EncodePrivateKey;

    use crate::Auth;
    use crate::config::{
        AuthConfig, DEFAULT_AUTH_TABLE, DEFAULT_SCOPES, GrantType, OAuthClientConfig,
        PUBLIC_SCOPES, SigningKeyConfig,
    };
    use crate::keys::{IdTokenSpec, KeyRing, TokenSpec, now_epoch_secs};

    const TEST_ORIGIN: &str = "https://tessera.test";
    const TEST_RP_ID: &str = "tessera.test";
    const TEST_KID: &str = "test-key-1";
    const TEST_SEED: [u8; 32] = [0x42; 32];
    const TEST_COOKIE_SECRET: &str = "tessera-test-cookie-secret-0123456789abcdef";

    fn test_private_key_pem() -> String {
        let sk =
            SigningKey::from_bytes(&TEST_SEED.into()).expect("valid deterministic test P-256 key");
        sk.to_pkcs8_pem(Default::default())
            .expect("encode deterministic test P-256 key")
            .to_string()
    }

    pub fn test_auth_config() -> AuthConfig {
        AuthConfig {
            origin: TEST_ORIGIN.to_owned(),
            rp_id: TEST_RP_ID.to_owned(),
            mail_url: "https://mail.tessera.test/send".to_owned(),
            mail_token: "test-mail-token".to_owned(),
            table: DEFAULT_AUTH_TABLE.to_owned(),
            issuer: None,
            audience: None,
            signing_keys: vec![SigningKeyConfig {
                kid: TEST_KID.to_owned(),
                private_key_pem: Some(test_private_key_pem()),
                kms_key_id: None,
                public_key_pem: None,
                active: true,
            }],
            cookie_secret: TEST_COOKIE_SECRET.to_owned(),
            session_cookie_name: "tessera_session".to_owned(),
            csrf_cookie_name: "tessera_csrf".to_owned(),
            access_token_ttl_secs: 900,
            id_token_ttl_secs: 900,
            refresh_token_ttl_secs: 86_400,
            auth_code_ttl_secs: 120,
            device_code_ttl_secs: 600,
            device_poll_interval_secs: 1,
            session_ttl_secs: 3_600,
            clients: vec![
                OAuthClientConfig {
                    client_id: "tessera-web".to_owned(),
                    name: "Tessera Web".to_owned(),
                    redirect_uris: vec!["https://tessera.test/callback".to_owned()],
                    allowed_grants: vec![GrantType::AuthorizationCode, GrantType::RefreshToken],
                    allowed_scopes: DEFAULT_SCOPES.iter().map(|s| (*s).to_owned()).collect(),
                    client_auth_public_key_pem: None,
                    allowed_resources: Vec::new(),
                    delegated_token_ttl_secs: None,
                },
                OAuthClientConfig {
                    client_id: "tessera-cli".to_owned(),
                    name: "Tessera CLI".to_owned(),
                    redirect_uris: vec!["http://127.0.0.1/callback".to_owned()],
                    allowed_grants: vec![
                        GrantType::AuthorizationCode,
                        GrantType::DeviceCode,
                        GrantType::RefreshToken,
                    ],
                    allowed_scopes: PUBLIC_SCOPES.iter().map(|s| (*s).to_owned()).collect(),
                    client_auth_public_key_pem: None,
                    allowed_resources: Vec::new(),
                    delegated_token_ttl_secs: None,
                },
            ],
        }
    }

    pub fn test_auth() -> Auth {
        Auth::memory(test_auth_config()).expect("construct test Auth")
    }

    pub fn test_token(sub: &str, client_id: &str, scope: &str) -> String {
        let cfg = test_auth_config();
        let keyring = KeyRing::from_config(&cfg.signing_keys).expect("test keyring");
        let scopes: Vec<String> = scope
            .split_whitespace()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        let now = now_epoch_secs();
        keyring
            .mint_access_token_local(TokenSpec {
                issuer: TEST_ORIGIN,
                audience: TEST_ORIGIN,
                sub,
                client_id,
                scopes: &scopes,
                ttl_secs: 900,
                now,
                act_sub: None,
                agent_id: None,
            })
            .expect("sign test token")
    }

    pub fn test_token_with_claims(
        sub: &str,
        client_id: &str,
        audience: &str,
        scope: &str,
        act_sub: Option<&str>,
        agent_id: Option<&str>,
        ttl_secs: u64,
    ) -> String {
        let cfg = test_auth_config();
        let keyring = KeyRing::from_config(&cfg.signing_keys).expect("test keyring");
        let scopes: Vec<String> = scope
            .split_whitespace()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        let now = now_epoch_secs();
        keyring
            .mint_access_token_local(TokenSpec {
                issuer: TEST_ORIGIN,
                audience,
                sub,
                client_id,
                scopes: &scopes,
                ttl_secs,
                now,
                act_sub,
                agent_id,
            })
            .expect("sign test token with claims")
    }

    pub fn test_id_token(
        sub: &str,
        client_id: &str,
        agent_name: Option<&str>,
        nonce: Option<&str>,
    ) -> String {
        let cfg = test_auth_config();
        let keyring = KeyRing::from_config(&cfg.signing_keys).expect("test keyring");
        let now = now_epoch_secs();
        keyring
            .mint_id_token_local(IdTokenSpec {
                issuer: TEST_ORIGIN,
                client_id,
                sub,
                nonce,
                display_name: agent_name,
                ttl_secs: 900,
                now,
            })
            .expect("sign test id_token")
    }

    pub fn test_expired_id_token(sub: &str, client_id: &str) -> String {
        let cfg = test_auth_config();
        let keyring = KeyRing::from_config(&cfg.signing_keys).expect("test keyring");
        let now = now_epoch_secs().saturating_sub(120);
        keyring
            .mint_id_token_local(IdTokenSpec {
                issuer: TEST_ORIGIN,
                client_id,
                sub,
                nonce: None,
                display_name: None,
                ttl_secs: 60,
                now,
            })
            .expect("sign expired test id_token")
    }
}

#[cfg(feature = "test-support")]
pub struct StaticAgentOwnershipChecker {
    allowed: std::collections::HashSet<(String, String)>,
}

#[cfg(feature = "test-support")]
impl StaticAgentOwnershipChecker {
    pub fn new<I, U, A>(pairs: I) -> Self
    where
        I: IntoIterator<Item = (U, A)>,
        U: Into<String>,
        A: Into<String>,
    {
        Self {
            allowed: pairs
                .into_iter()
                .map(|(u, a)| (u.into(), a.into()))
                .collect(),
        }
    }
}

#[cfg(feature = "test-support")]
impl AgentOwnershipChecker for StaticAgentOwnershipChecker {
    fn owns_agent<'a>(
        &'a self,
        user_id: &'a str,
        agent_id: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<bool>> + Send + 'a>>
    {
        let owned = self
            .allowed
            .contains(&(user_id.to_owned(), agent_id.to_owned()));
        Box::pin(async move { Ok(owned) })
    }
}

#[cfg(feature = "test-support")]
pub use test_support::{
    test_auth, test_auth_config, test_expired_id_token, test_id_token, test_token,
    test_token_with_claims,
};
