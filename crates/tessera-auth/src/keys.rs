use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use aws_sdk_kms::primitives::Blob;
use aws_sdk_kms::types::{KeyUsageType, MessageType, SigningAlgorithmSpec};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use p256::ecdsa::signature::{Signer, Verifier};
use p256::ecdsa::{Signature, SigningKey, VerifyingKey};
use p256::pkcs8::{DecodePrivateKey, DecodePublicKey};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::Principal;
use crate::config::SigningKeyConfig;

#[derive(Clone)]
pub(crate) enum ActiveSigner {
    Local(SigningKey),
    Kms {
        client: aws_sdk_kms::Client,
        key_id: String,
    },
}

impl ActiveSigner {
    pub(crate) async fn sign(&self, message: &[u8]) -> anyhow::Result<[u8; 64]> {
        match self {
            Self::Local(sk) => {
                let sig: Signature = sk.sign(message);
                Ok(sig.to_bytes().into())
            }
            Self::Kms { client, key_id } => {
                let resp = client
                    .sign()
                    .key_id(key_id)
                    .message(Blob::new(message))
                    .message_type(MessageType::Raw)
                    .signing_algorithm(SigningAlgorithmSpec::EcdsaSha256)
                    .send()
                    .await
                    .with_context(|| format!("AWS KMS Sign failed for key {key_id}"))?;
                let sig = resp
                    .signature()
                    .with_context(|| format!("AWS KMS Sign returned no signature for {key_id}"))?;
                let parsed = Signature::from_der(sig.as_ref()).with_context(|| {
                    format!(
                        "AWS KMS Sign returned invalid ASN.1 DER P-256 signature for key {key_id}"
                    )
                })?;
                Ok(parsed.to_bytes().into())
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct ActiveKey {
    kid: String,
    signer: ActiveSigner,
}

impl ActiveKey {
    pub async fn mint_access_token(&self, spec: TokenSpec<'_>) -> anyhow::Result<String> {
        let signing_input = build_access_token_input(&self.kid, spec)?;
        let sig_bytes = self.signer.sign(signing_input.as_bytes()).await?;
        let sig_b64 = URL_SAFE_NO_PAD.encode(sig_bytes);
        Ok(format!("{signing_input}.{sig_b64}"))
    }

    pub async fn mint_id_token(&self, spec: IdTokenSpec<'_>) -> anyhow::Result<String> {
        let signing_input = build_id_token_input(&self.kid, spec)?;
        let sig_bytes = self.signer.sign(signing_input.as_bytes()).await?;
        let sig_b64 = URL_SAFE_NO_PAD.encode(sig_bytes);
        Ok(format!("{signing_input}.{sig_b64}"))
    }
}

pub(crate) async fn fetch_kms_verifying_key(
    client: &aws_sdk_kms::Client,
    key_id: &str,
) -> anyhow::Result<VerifyingKey> {
    let resp = client
        .get_public_key()
        .key_id(key_id)
        .send()
        .await
        .with_context(|| format!("AWS KMS GetPublicKey failed for key {key_id}"))?;

    if let Some(usage) = resp.key_usage()
        && *usage != KeyUsageType::SignVerify
    {
        bail!("AWS KMS key {key_id} usage {usage:?} is not SIGN_VERIFY");
    }

    let algorithms = resp.signing_algorithms();
    if !algorithms.is_empty() && !algorithms.contains(&SigningAlgorithmSpec::EcdsaSha256) {
        bail!("AWS KMS key {key_id} does not support ECDSA_SHA_256 (got {algorithms:?})");
    }

    let der = resp
        .public_key()
        .with_context(|| format!("AWS KMS GetPublicKey returned no public key for {key_id}"))?;
    VerifyingKey::from_public_key_der(der.as_ref())
        .with_context(|| format!("invalid P-256 SPKI DER public key from KMS key {key_id}"))
}

#[derive(Clone)]
pub(crate) struct KeyRing {
    active: ActiveKey,
    verifying: HashMap<String, VerifyingKey>,
    order: Vec<String>,
}

pub(crate) struct TokenSpec<'a> {
    pub issuer: &'a str,
    pub audience: &'a str,
    pub sub: &'a str,
    pub client_id: &'a str,
    pub scopes: &'a [String],
    pub ttl_secs: u64,
    pub now: u64,
    pub act_sub: Option<&'a str>,
    pub agent_id: Option<&'a str>,
}

pub(crate) struct IdTokenSpec<'a> {
    pub issuer: &'a str,
    pub client_id: &'a str,
    pub sub: &'a str,
    pub nonce: Option<&'a str>,
    pub display_name: Option<&'a str>,
    pub ttl_secs: u64,
    pub now: u64,
}

#[derive(Debug, Deserialize, Serialize)]
struct JwtHeader {
    alg: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    typ: Option<String>,
    kid: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
enum AudClaim {
    One(String),
    Many(Vec<String>),
}

impl AudClaim {
    fn matches(&self, expected: &str) -> bool {
        match self {
            Self::One(s) => s == expected,
            Self::Many(list) => list.iter().any(|s| s == expected),
        }
    }
}

#[derive(Debug, Deserialize)]
struct ActClaim {
    sub: String,
}

#[derive(Debug, Deserialize)]
struct JwtClaims {
    iss: String,
    aud: AudClaim,
    sub: String,
    client_id: String,
    exp: u64,
    #[serde(default)]
    nbf: Option<u64>,
    #[serde(default)]
    scope: Option<String>,
    #[serde(default)]
    act: Option<ActClaim>,
    #[serde(default)]
    agent_id: Option<String>,
}

enum PendingKey {
    Local {
        kid: String,
        signing: SigningKey,
        explicit_verifying: Option<VerifyingKey>,
        active: bool,
    },
    Kms {
        kid: String,
        key_id: String,
        explicit_verifying: Option<VerifyingKey>,
        active: bool,
    },
    VerifyOnly {
        kid: String,
        verifying: VerifyingKey,
    },
}

fn parse_pending_keys(configs: &[SigningKeyConfig]) -> anyhow::Result<Vec<PendingKey>> {
    if configs.is_empty() {
        bail!("AuthConfig.signing_keys must contain at least one P-256 key");
    }

    let mut seen = HashMap::with_capacity(configs.len());
    let mut entries = Vec::with_capacity(configs.len());
    let mut explicit_active_count = 0usize;
    let mut has_signing = false;

    for cfg in configs {
        let kid = cfg.kid.trim();
        if kid.is_empty() {
            bail!("AuthConfig.signing_keys[].kid must not be empty");
        }
        if seen.insert(kid.to_owned(), ()).is_some() {
            bail!("duplicate signing key kid: {kid}");
        }

        if cfg.kms_key_id.is_some() && cfg.private_key_pem.is_some() {
            bail!("signing key {kid} cannot set both kmsKeyId and privateKeyPem");
        }

        let explicit_verifying = cfg
            .public_key_pem
            .as_deref()
            .map(|pem| {
                VerifyingKey::from_public_key_pem(pem.trim())
                    .with_context(|| format!("invalid P-256 SPKI public key for kid {kid}"))
            })
            .transpose()?;

        if cfg.active {
            explicit_active_count += 1;
        }

        if let Some(raw_kms_id) = cfg.kms_key_id.as_deref() {
            let key_id = raw_kms_id.trim();
            if key_id.is_empty() {
                bail!("signing key {kid} kmsKeyId must not be empty");
            }
            has_signing = true;
            entries.push(PendingKey::Kms {
                kid: kid.to_owned(),
                key_id: key_id.to_owned(),
                explicit_verifying,
                active: cfg.active,
            });
        } else if let Some(pem) = cfg.private_key_pem.as_deref() {
            let signing = SigningKey::from_pkcs8_pem(pem.trim())
                .with_context(|| format!("invalid P-256 PKCS#8 private key for kid {kid}"))?;
            has_signing = true;
            entries.push(PendingKey::Local {
                kid: kid.to_owned(),
                signing,
                explicit_verifying,
                active: cfg.active,
            });
        } else if let Some(verifying) = explicit_verifying {
            if cfg.active {
                bail!("active signing key {kid} must include privateKeyPem or kmsKeyId");
            }
            entries.push(PendingKey::VerifyOnly {
                kid: kid.to_owned(),
                verifying,
            });
        } else {
            bail!("signing key {kid} must set privateKeyPem, kmsKeyId, or publicKeyPem");
        }
    }

    if explicit_active_count > 1 {
        bail!("at most one signing key may be marked active");
    }
    if !has_signing {
        bail!("at least one signing key must provide privateKeyPem or kmsKeyId");
    }

    Ok(entries)
}

fn cross_check_verifying_key(
    kid: &str,
    derived: VerifyingKey,
    explicit: Option<VerifyingKey>,
) -> anyhow::Result<VerifyingKey> {
    if let Some(evk) = explicit
        && derived.to_encoded_point(false).as_bytes() != evk.to_encoded_point(false).as_bytes()
    {
        bail!("private/KMS and public keys do not match for kid {kid}");
    }
    Ok(derived)
}

fn build_keyring(
    entries: Vec<(String, VerifyingKey, Option<ActiveSigner>, bool)>,
) -> anyhow::Result<KeyRing> {
    let mut verifying = HashMap::with_capacity(entries.len());
    let mut order = Vec::with_capacity(entries.len());
    let mut active: Option<ActiveKey> = None;
    let mut first_signing: Option<ActiveKey> = None;

    for (kid, vk, signer, is_active) in entries {
        if let Some(signer) = signer {
            let candidate = ActiveKey {
                kid: kid.clone(),
                signer,
            };
            if is_active {
                active = Some(candidate);
            } else if first_signing.is_none() {
                first_signing = Some(candidate);
            }
        }
        verifying.insert(kid.clone(), vk);
        order.push(kid);
    }

    let active = active
        .or(first_signing)
        .context("at least one signing key must provide privateKeyPem or kmsKeyId")?;

    Ok(KeyRing {
        active,
        verifying,
        order,
    })
}

fn encode_signing_input(header: &JwtHeader, claims: &serde_json::Value) -> anyhow::Result<String> {
    let header_b64 = URL_SAFE_NO_PAD.encode(serde_json::to_vec(header)?);
    let claims_b64 = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims)?);
    Ok(format!("{header_b64}.{claims_b64}"))
}

pub(crate) fn build_access_token_input(kid: &str, spec: TokenSpec<'_>) -> anyhow::Result<String> {
    let header = JwtHeader {
        alg: "ES256".to_owned(),
        typ: Some("at+jwt".to_owned()),
        kid: kid.to_owned(),
    };
    let exp = spec.now.saturating_add(spec.ttl_secs);
    let scope_str = spec.scopes.join(" ");
    let mut claims = json!({
        "iss": spec.issuer,
        "aud": spec.audience,
        "sub": spec.sub,
        "client_id": spec.client_id,
        "scope": scope_str,
        "iat": spec.now,
        "exp": exp,
        "jti": uuid::Uuid::new_v4().to_string(),
    });
    if let Some(act_sub) = spec.act_sub.map(str::trim).filter(|s| !s.is_empty()) {
        claims["act"] = json!({ "sub": act_sub });
    }
    if let Some(agent_id) = spec.agent_id.map(str::trim).filter(|s| !s.is_empty()) {
        claims["agent_id"] = json!(agent_id);
    }
    encode_signing_input(&header, &claims)
}

pub(crate) fn build_id_token_input(kid: &str, spec: IdTokenSpec<'_>) -> anyhow::Result<String> {
    let header = JwtHeader {
        alg: "ES256".to_owned(),
        typ: Some("JWT".to_owned()),
        kid: kid.to_owned(),
    };
    let exp = spec.now.saturating_add(spec.ttl_secs);
    let mut claims = json!({
        "iss": spec.issuer,
        "aud": spec.client_id,
        "sub": spec.sub,
        "agent_id": spec.sub,
        "iat": spec.now,
        "exp": exp,
    });
    if let Some(nonce) = spec.nonce.filter(|s| !s.is_empty()) {
        claims["nonce"] = json!(nonce);
    }
    if let Some(name) = spec.display_name.map(str::trim).filter(|s| !s.is_empty()) {
        claims["name"] = json!(name);
        claims["agent_name"] = json!(name);
    }
    encode_signing_input(&header, &claims)
}

impl KeyRing {
    pub fn from_config(configs: &[SigningKeyConfig]) -> anyhow::Result<Self> {
        let pending = parse_pending_keys(configs)?;
        let mut resolved = Vec::with_capacity(pending.len());
        for entry in pending {
            match entry {
                PendingKey::Kms { kid, .. } => {
                    bail!(
                        "signing key {kid} sets kmsKeyId, which requires a KMS client (use Auth::new_with_kms or Auth::memory_with_kms)"
                    );
                }
                PendingKey::Local {
                    kid,
                    signing,
                    explicit_verifying,
                    active,
                } => {
                    let vk = cross_check_verifying_key(
                        &kid,
                        *signing.verifying_key(),
                        explicit_verifying,
                    )?;
                    resolved.push((kid, vk, Some(ActiveSigner::Local(signing)), active));
                }
                PendingKey::VerifyOnly { kid, verifying } => {
                    resolved.push((kid, verifying, None, false));
                }
            }
        }
        build_keyring(resolved)
    }

    pub async fn from_config_with_kms(
        configs: &[SigningKeyConfig],
        kms: Option<&aws_sdk_kms::Client>,
    ) -> anyhow::Result<Self> {
        let pending = parse_pending_keys(configs)?;
        let mut resolved = Vec::with_capacity(pending.len());
        for entry in pending {
            match entry {
                PendingKey::Kms {
                    kid,
                    key_id,
                    explicit_verifying,
                    active,
                } => {
                    let client = kms.with_context(|| {
                        format!(
                            "signing key {kid} sets kmsKeyId, which requires a KMS client (use Auth::new_with_kms or Auth::memory_with_kms)"
                        )
                    })?;
                    let derived = fetch_kms_verifying_key(client, &key_id).await?;
                    let vk = cross_check_verifying_key(&kid, derived, explicit_verifying)?;
                    resolved.push((
                        kid,
                        vk,
                        Some(ActiveSigner::Kms {
                            client: client.clone(),
                            key_id,
                        }),
                        active,
                    ));
                }
                PendingKey::Local {
                    kid,
                    signing,
                    explicit_verifying,
                    active,
                } => {
                    let vk = cross_check_verifying_key(
                        &kid,
                        *signing.verifying_key(),
                        explicit_verifying,
                    )?;
                    resolved.push((kid, vk, Some(ActiveSigner::Local(signing)), active));
                }
                PendingKey::VerifyOnly { kid, verifying } => {
                    resolved.push((kid, verifying, None, false));
                }
            }
        }
        build_keyring(resolved)
    }

    pub fn active_kid(&self) -> &str {
        &self.active.kid
    }

    pub fn active_key(&self) -> ActiveKey {
        self.active.clone()
    }

    #[cfg(feature = "test-support")]
    pub fn mint_access_token_local(&self, spec: TokenSpec<'_>) -> anyhow::Result<String> {
        let signing_input = build_access_token_input(&self.active.kid, spec)?;
        self.sign_local(&signing_input)
    }

    #[cfg(feature = "test-support")]
    pub fn mint_id_token_local(&self, spec: IdTokenSpec<'_>) -> anyhow::Result<String> {
        let signing_input = build_id_token_input(&self.active.kid, spec)?;
        self.sign_local(&signing_input)
    }

    #[cfg(feature = "test-support")]
    fn sign_local(&self, signing_input: &str) -> anyhow::Result<String> {
        match &self.active.signer {
            ActiveSigner::Local(sk) => {
                let sig: Signature = sk.sign(signing_input.as_bytes());
                let sig_b64 = URL_SAFE_NO_PAD.encode(sig.to_bytes());
                Ok(format!("{signing_input}.{sig_b64}"))
            }
            ActiveSigner::Kms { key_id, .. } => {
                bail!("synchronous local signing is unavailable for KMS key {key_id}")
            }
        }
    }

    pub fn verify_access_token(
        &self,
        token: &str,
        expected_issuer: &str,
        expected_audience: &str,
        now: u64,
    ) -> Option<Principal> {
        let mut parts = token.split('.');
        let header_b64 = parts.next()?;
        let claims_b64 = parts.next()?;
        let sig_b64 = parts.next()?;
        if parts.next().is_some()
            || header_b64.is_empty()
            || claims_b64.is_empty()
            || sig_b64.is_empty()
        {
            log::debug!(reason = "malformed_jwt"; "jwt verification rejected");
            return None;
        }

        let Some(header_bytes) = URL_SAFE_NO_PAD.decode(header_b64).ok() else {
            log::debug!(reason = "invalid_header_b64"; "jwt verification rejected");
            return None;
        };
        let Some(header) = serde_json::from_slice::<JwtHeader>(&header_bytes).ok() else {
            log::debug!(reason = "invalid_header_json"; "jwt verification rejected");
            return None;
        };
        if header.alg != "ES256" {
            log::debug!(reason = "invalid_alg", alg:% = header.alg; "jwt verification rejected");
            return None;
        }
        if let Some(typ) = header.typ.as_deref()
            && !typ.eq_ignore_ascii_case("at+jwt")
            && !typ.eq_ignore_ascii_case("jwt")
        {
            log::debug!(reason = "invalid_typ", kid:% = header.kid; "jwt verification rejected");
            return None;
        }
        if header.kid.is_empty() {
            log::debug!(reason = "empty_kid"; "jwt verification rejected");
            return None;
        }
        let Some(vk) = self.verifying.get(&header.kid) else {
            log::debug!(reason = "unknown_kid", kid:% = header.kid; "jwt verification rejected");
            return None;
        };

        let Some(sig_bytes) = URL_SAFE_NO_PAD.decode(sig_b64).ok() else {
            log::debug!(reason = "invalid_sig_b64", kid:% = header.kid; "jwt verification rejected");
            return None;
        };
        let Some(sig) = Signature::from_slice(&sig_bytes).ok() else {
            log::debug!(reason = "invalid_sig_bytes", kid:% = header.kid; "jwt verification rejected");
            return None;
        };
        let signing_input_len = header_b64.len() + 1 + claims_b64.len();
        let signing_input = token.get(..signing_input_len)?;
        if vk.verify(signing_input.as_bytes(), &sig).is_err() {
            log::debug!(reason = "bad_signature", kid:% = header.kid; "jwt verification rejected");
            return None;
        }

        let Some(claims_bytes) = URL_SAFE_NO_PAD.decode(claims_b64).ok() else {
            log::debug!(reason = "invalid_claims_b64", kid:% = header.kid; "jwt verification rejected");
            return None;
        };
        let Some(claims) = serde_json::from_slice::<JwtClaims>(&claims_bytes).ok() else {
            log::debug!(reason = "invalid_claims_json", kid:% = header.kid; "jwt verification rejected");
            return None;
        };
        if claims.iss != expected_issuer {
            log::debug!(reason = "issuer_mismatch", kid:% = header.kid; "jwt verification rejected");
            return None;
        }
        if !claims.aud.matches(expected_audience) {
            log::debug!(reason = "audience_mismatch", kid:% = header.kid; "jwt verification rejected");
            return None;
        }
        if claims.sub.trim().is_empty() || claims.client_id.trim().is_empty() {
            log::debug!(reason = "empty_principal_claim", kid:% = header.kid; "jwt verification rejected");
            return None;
        }
        if now >= claims.exp {
            log::debug!(
                reason = "expired",
                kid:% = header.kid,
                subject:% = claims.sub,
                client_id:% = claims.client_id;
                "jwt verification rejected"
            );
            return None;
        }
        if let Some(nbf) = claims.nbf
            && now < nbf
        {
            log::debug!(
                reason = "not_yet_valid",
                kid:% = header.kid,
                subject:% = claims.sub,
                client_id:% = claims.client_id;
                "jwt verification rejected"
            );
            return None;
        }

        let scopes = claims
            .scope
            .as_deref()
            .map(|s| {
                s.split_whitespace()
                    .filter(|item| !item.is_empty())
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();

        Some(Principal {
            sub: claims.sub,
            client_id: claims.client_id,
            exp: claims.exp,
            scopes,
            act_sub: claims
                .act
                .map(|a| a.sub.trim().to_owned())
                .filter(|s| !s.is_empty()),
            agent_id: claims
                .agent_id
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty()),
        })
    }

    pub fn jwks_json(&self) -> serde_json::Value {
        let keys: Vec<serde_json::Value> = self
            .order
            .iter()
            .filter_map(|kid| {
                let vk = self.verifying.get(kid)?;
                let point = vk.to_encoded_point(false);
                let (Some(x), Some(y)) = (point.x(), point.y()) else {
                    return None;
                };
                Some(json!({
                    "kty": "EC",
                    "crv": "P-256",
                    "alg": "ES256",
                    "use": "sig",
                    "kid": kid,
                    "x": URL_SAFE_NO_PAD.encode(x),
                    "y": URL_SAFE_NO_PAD.encode(y),
                }))
            })
            .collect();
        json!({ "keys": keys })
    }

    pub fn has_kid(&self, kid: &str) -> bool {
        self.verifying.contains_key(kid)
    }

    pub fn install_rotated_key(
        &mut self,
        kid: String,
        signer: ActiveSigner,
        verifying_key: VerifyingKey,
    ) -> anyhow::Result<()> {
        let kid = kid.trim().to_owned();
        if kid.is_empty() {
            bail!("new signing key kid must not be empty");
        }
        if self.verifying.contains_key(&kid) {
            bail!("signing key kid {kid} already exists in keyring");
        }
        self.verifying.insert(kid.clone(), verifying_key);
        self.order.push(kid.clone());
        self.active = ActiveKey { kid, signer };
        Ok(())
    }

    pub fn rotate_signing_key(&mut self, kid: String, private_key_pem: &str) -> anyhow::Result<()> {
        let sk = SigningKey::from_pkcs8_pem(private_key_pem.trim())
            .context("invalid P-256 PKCS#8 private key")?;
        let vk = *sk.verifying_key();
        self.install_rotated_key(kid, ActiveSigner::Local(sk), vk)
    }

    pub fn retire_verifying_key(&mut self, kid: &str) -> anyhow::Result<()> {
        if self.active.kid == kid {
            bail!("cannot retire the active signing key {kid}");
        }
        if self.verifying.remove(kid).is_none() {
            bail!("unknown key kid: {kid}");
        }
        self.order.retain(|item| item != kid);
        Ok(())
    }
}

pub(crate) fn now_epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
