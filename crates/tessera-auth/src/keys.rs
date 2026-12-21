use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ed25519_dalek::pkcs8::{DecodePrivateKey, DecodePublicKey};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::Principal;
use crate::config::SigningKeyConfig;

#[derive(Clone)]
struct ActiveKey {
    kid: String,
    signing: SigningKey,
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
}

impl KeyRing {
    pub fn from_config(configs: &[SigningKeyConfig]) -> anyhow::Result<Self> {
        if configs.is_empty() {
            bail!("AuthConfig.signing_keys must contain at least one Ed25519 key");
        }

        let mut verifying = HashMap::new();
        let mut order = Vec::with_capacity(configs.len());
        let mut active: Option<ActiveKey> = None;
        let mut first_signing: Option<ActiveKey> = None;
        let mut explicit_active_count = 0usize;

        for cfg in configs {
            let kid = cfg.kid.trim();
            if kid.is_empty() {
                bail!("AuthConfig.signing_keys[].kid must not be empty");
            }
            if verifying.contains_key(kid) {
                bail!("duplicate signing key kid: {kid}");
            }

            let signing_key = cfg
                .private_key_pem
                .as_deref()
                .map(|pem| {
                    SigningKey::from_pkcs8_pem(pem.trim()).with_context(|| {
                        format!("invalid Ed25519 PKCS#8 private key for kid {kid}")
                    })
                })
                .transpose()?;

            let explicit_verifying = cfg
                .public_key_pem
                .as_deref()
                .map(|pem| {
                    VerifyingKey::from_public_key_pem(pem.trim())
                        .with_context(|| format!("invalid Ed25519 SPKI public key for kid {kid}"))
                })
                .transpose()?;

            let vk = match (&signing_key, explicit_verifying) {
                (Some(sk), Some(evk)) => {
                    let derived = sk.verifying_key();
                    if derived.to_bytes() != evk.to_bytes() {
                        bail!("private and public keys do not match for kid {kid}");
                    }
                    derived
                }
                (Some(sk), None) => sk.verifying_key(),
                (None, Some(evk)) => evk,
                (None, None) => {
                    bail!("signing key {kid} must set privateKeyPem or publicKeyPem");
                }
            };

            if cfg.active {
                explicit_active_count += 1;
                let Some(sk) = signing_key.clone() else {
                    bail!("active signing key {kid} must include privateKeyPem");
                };
                active = Some(ActiveKey {
                    kid: kid.to_owned(),
                    signing: sk,
                });
            } else if first_signing.is_none()
                && let Some(sk) = signing_key
            {
                first_signing = Some(ActiveKey {
                    kid: kid.to_owned(),
                    signing: sk,
                });
            }

            verifying.insert(kid.to_owned(), vk);
            order.push(kid.to_owned());
        }

        if explicit_active_count > 1 {
            bail!("at most one signing key may be marked active");
        }

        let active = active
            .or(first_signing)
            .context("at least one signing key must provide privateKeyPem")?;

        Ok(Self {
            active,
            verifying,
            order,
        })
    }

    pub fn active_kid(&self) -> &str {
        &self.active.kid
    }

    pub fn mint_access_token(&self, spec: TokenSpec<'_>) -> anyhow::Result<String> {
        let header = JwtHeader {
            alg: "EdDSA".to_owned(),
            typ: Some("at+jwt".to_owned()),
            kid: self.active.kid.clone(),
        };
        let exp = spec.now.saturating_add(spec.ttl_secs);
        let scope_str = spec.scopes.join(" ");
        let claims = json!({
            "iss": spec.issuer,
            "aud": spec.audience,
            "sub": spec.sub,
            "client_id": spec.client_id,
            "scope": scope_str,
            "iat": spec.now,
            "exp": exp,
            "jti": uuid::Uuid::new_v4().to_string(),
        });

        self.sign_jwt(&header, &claims)
    }

    pub fn mint_id_token(&self, spec: IdTokenSpec<'_>) -> anyhow::Result<String> {
        let header = JwtHeader {
            alg: "EdDSA".to_owned(),
            typ: Some("JWT".to_owned()),
            kid: self.active.kid.clone(),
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

        self.sign_jwt(&header, &claims)
    }

    fn sign_jwt(&self, header: &JwtHeader, claims: &serde_json::Value) -> anyhow::Result<String> {
        let header_b64 = URL_SAFE_NO_PAD.encode(serde_json::to_vec(header)?);
        let claims_b64 = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims)?);
        let signing_input = format!("{header_b64}.{claims_b64}");
        let sig = self.active.signing.sign(signing_input.as_bytes());
        let sig_b64 = URL_SAFE_NO_PAD.encode(sig.to_bytes());
        Ok(format!("{signing_input}.{sig_b64}"))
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
        if header.alg != "EdDSA" {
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
        if vk.verify_strict(signing_input.as_bytes(), &sig).is_err() {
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
        })
    }

    pub fn jwks_json(&self) -> serde_json::Value {
        let keys: Vec<serde_json::Value> = self
            .order
            .iter()
            .filter_map(|kid| {
                let vk = self.verifying.get(kid)?;
                Some(json!({
                    "kty": "OKP",
                    "crv": "Ed25519",
                    "alg": "EdDSA",
                    "use": "sig",
                    "kid": kid,
                    "x": URL_SAFE_NO_PAD.encode(vk.to_bytes()),
                }))
            })
            .collect();
        json!({ "keys": keys })
    }

    pub fn rotate_signing_key(&mut self, kid: String, private_key_pem: &str) -> anyhow::Result<()> {
        let kid = kid.trim().to_owned();
        if kid.is_empty() {
            bail!("new signing key kid must not be empty");
        }
        if self.verifying.contains_key(&kid) {
            bail!("signing key kid {kid} already exists in keyring");
        }
        let sk = SigningKey::from_pkcs8_pem(private_key_pem.trim())
            .context("invalid Ed25519 PKCS#8 private key")?;
        let vk = sk.verifying_key();
        self.verifying.insert(kid.clone(), vk);
        self.order.push(kid.clone());
        self.active = ActiveKey { kid, signing: sk };
        Ok(())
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
