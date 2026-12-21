use anyhow::Context;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use sha2::{Digest, Sha256};
use uuid::Uuid;
use webauthn_rs::prelude::{
    CreationChallengeResponse, CredentialID, Passkey, PasskeyAuthentication, PasskeyRegistration,
    PublicKeyCredential, RegisterPublicKeyCredential, RequestChallengeResponse, Webauthn,
    WebauthnBuilder,
};

use super::IdentityError;
use super::otp::{hash_enrollment_token, normalize_email, random_token_b64url};
use super::store::{
    IdentityStore, PasskeyAuthChallenge, PasskeyRegChallenge, SaveCredentialOutcome,
    StoredCredential, ThrottleOutcome,
};

pub(crate) const PASSKEY_CHALLENGE_TTL_SECONDS: u64 = 300;
pub(crate) const PASSKEY_LOGIN_WINDOW_SECONDS: u64 = 300;
pub(crate) const PASSKEY_LOGIN_MAX_REQUESTS: u32 = 20;
pub(crate) const MAX_PASSKEYS_PER_USER: usize = 32;
pub(crate) const MAX_DISPLAY_NAME_CHARS: usize = 128;

pub(crate) fn validate_display_name(raw: &str) -> Result<String, IdentityError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(IdentityError::BadRequest {
            code: "invalid_display_name",
            message: "displayName must not be empty".to_owned(),
        });
    }
    if trimmed.chars().count() > MAX_DISPLAY_NAME_CHARS {
        return Err(IdentityError::BadRequest {
            code: "invalid_display_name",
            message: format!("displayName must be at most {MAX_DISPLAY_NAME_CHARS} characters"),
        });
    }
    Ok(trimmed.to_owned())
}

pub(crate) fn build_webauthn(origin: &str, rp_id: &str) -> anyhow::Result<Webauthn> {
    let origin_trimmed = origin.trim();
    let origin_url = url::Url::parse(origin_trimmed).context("parsing WebAuthn origin URL")?;
    if !matches!(origin_url.scheme(), "https" | "http") {
        anyhow::bail!("WebAuthn origin scheme must be https or http");
    }
    if origin_url.scheme() == "http" && origin_url.domain() != Some("localhost") {
        anyhow::bail!("plain http WebAuthn origin is only permitted for localhost");
    }
    if !origin_url.username().is_empty() || origin_url.password().is_some() {
        anyhow::bail!("WebAuthn origin must not contain userinfo");
    }
    if origin_url.query().is_some() || origin_url.fragment().is_some() {
        anyhow::bail!("WebAuthn origin must not contain query or fragment");
    }
    if origin_url.path() != "/" && !origin_url.path().is_empty() {
        anyhow::bail!("WebAuthn origin must not contain a path");
    }
    let rp_id = rp_id.trim();
    if rp_id.is_empty() {
        anyhow::bail!("rp_id must not be empty");
    }
    WebauthnBuilder::new(rp_id, &origin_url)
        .context("validating rp_id against WebAuthn origin")?
        .rp_name("Tessera")
        .build()
        .context("building WebAuthn verifier")
}

pub(crate) fn derive_decoy_key(mail_token: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"tessera-decoy-key-v1:");
    hasher.update(mail_token.as_bytes());
    hasher.finalize().into()
}

fn decoy_credential_id(decoy_key: &[u8; 32], email: &str) -> Vec<u8> {
    let mut hasher = Sha256::new();
    hasher.update(decoy_key);
    hasher.update(b":");
    hasher.update(email.as_bytes());
    hasher.finalize().to_vec()
}

pub(crate) struct StartRegisterResult {
    pub challenge_id: String,
    pub options: CreationChallengeResponse,
}

pub(crate) struct FinishRegisterResult {
    pub sub: String,
    pub email: String,
    pub credential_id: String,
}

pub(crate) struct StartLoginResult {
    pub challenge_id: String,
    pub options: RequestChallengeResponse,
}

pub(crate) struct FinishLoginResult {
    pub sub: String,
    pub email: String,
}

pub(crate) async fn start_register(
    store: &IdentityStore,
    webauthn: &Webauthn,
    enrollment_token: &str,
    display_name: Option<&str>,
    now: u64,
) -> Result<StartRegisterResult, IdentityError> {
    let raw_token = enrollment_token.trim();
    if raw_token.is_empty() || raw_token.len() > 256 {
        return Err(IdentityError::BadRequest {
            code: "invalid_enrollment_token",
            message: "enrollmentToken must be provided".to_owned(),
        });
    }
    let token_hash = hash_enrollment_token(raw_token);
    let Some(enrollment) = store
        .get_active_enrollment(&token_hash, now)
        .await
        .map_err(IdentityError::Internal)?
    else {
        return Err(IdentityError::Unauthorized {
            code: "invalid_or_expired_enrollment",
        });
    };

    let Some(user) = store
        .get_user_by_sub(&enrollment.sub)
        .await
        .map_err(IdentityError::Internal)?
    else {
        return Err(IdentityError::Unauthorized {
            code: "invalid_or_expired_enrollment",
        });
    };

    if user.cred_ids.len() >= MAX_PASSKEYS_PER_USER {
        return Err(IdentityError::Conflict {
            code: "passkey_limit_reached",
        });
    }

    let user_uuid = Uuid::parse_str(&user.sub)
        .context("parsing user sub as UUID")
        .map_err(IdentityError::Internal)?;

    let exclude: Vec<CredentialID> = user
        .cred_ids
        .iter()
        .filter_map(|id| URL_SAFE_NO_PAD.decode(id).ok().map(CredentialID::from))
        .collect();
    let exclude_opt = if exclude.is_empty() {
        None
    } else {
        Some(exclude)
    };

    let persisted_display_name = display_name
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.chars().count() <= MAX_DISPLAY_NAME_CHARS)
        .map(str::to_owned);
    let clean_display = persisted_display_name.as_deref().unwrap_or_else(|| {
        user.email
            .split('@')
            .next()
            .filter(|s| !s.is_empty())
            .unwrap_or(&user.email)
    });

    let (options, reg_state) = webauthn
        .start_passkey_registration(user_uuid, &user.email, clean_display, exclude_opt)
        .context("starting WebAuthn passkey registration")
        .map_err(IdentityError::Internal)?;

    let state_json = serde_json::to_string(&reg_state)
        .context("serializing PasskeyRegistration state")
        .map_err(IdentityError::Internal)?;

    let challenge_id = random_token_b64url().map_err(IdentityError::Internal)?;
    store
        .put_pkreg_challenge(PasskeyRegChallenge {
            challenge_id: challenge_id.clone(),
            sub: user.sub,
            email: user.email,
            display_name: persisted_display_name,
            enrollment_token_hash: token_hash,
            state_json,
            consumed: false,
            expires_at: now.saturating_add(PASSKEY_CHALLENGE_TTL_SECONDS),
        })
        .await
        .map_err(IdentityError::Internal)?;

    Ok(StartRegisterResult {
        challenge_id,
        options,
    })
}

pub(crate) async fn finish_register(
    store: &IdentityStore,
    webauthn: &Webauthn,
    challenge_id: &str,
    credential: RegisterPublicKeyCredential,
    now: u64,
) -> Result<FinishRegisterResult, IdentityError> {
    let challenge_id = challenge_id.trim();
    if challenge_id.is_empty() || challenge_id.len() > 128 {
        return Err(IdentityError::BadRequest {
            code: "invalid_challenge_id",
            message: "challengeId must be a non-empty token".to_owned(),
        });
    }

    let Some(challenge) = store
        .consume_pkreg_challenge(challenge_id, now)
        .await
        .map_err(IdentityError::Internal)?
    else {
        return Err(IdentityError::Unauthorized {
            code: "invalid_or_expired_challenge",
        });
    };

    let reg_state: PasskeyRegistration = serde_json::from_str(&challenge.state_json)
        .context("deserializing PasskeyRegistration state")
        .map_err(IdentityError::Internal)?;

    let passkey = webauthn
        .finish_passkey_registration(&credential, &reg_state)
        .map_err(|err| {
            log::debug!(err:%; "passkey registration verification failed");
            IdentityError::Unauthorized {
                code: "registration_verification_failed",
            }
        })?;

    let cred_id = URL_SAFE_NO_PAD.encode(passkey.cred_id().as_ref());
    let passkey_json = serde_json::to_string(&passkey)
        .context("serializing verified Passkey")
        .map_err(IdentityError::Internal)?;

    let stored = StoredCredential {
        cred_id: cred_id.clone(),
        sub: challenge.sub.clone(),
        email: challenge.email.clone(),
        passkey_json,
        counter: 0,
        created_at: now,
        last_used_at: None,
    };

    match store
        .commit_passkey_registration(
            &challenge.enrollment_token_hash,
            stored,
            challenge.display_name.as_deref(),
            MAX_PASSKEYS_PER_USER,
            now,
        )
        .await
        .map_err(IdentityError::Internal)?
    {
        SaveCredentialOutcome::Saved => {
            log::debug!(subject:% = challenge.sub, credential_id:% = cred_id; "passkey registered");
            Ok(FinishRegisterResult {
                sub: challenge.sub,
                email: challenge.email,
                credential_id: cred_id,
            })
        }
        SaveCredentialOutcome::AlreadyRegistered => {
            log::debug!(subject:% = challenge.sub, credential_id:% = cred_id, reason = "already_registered"; "passkey register rejected");
            Err(IdentityError::Conflict {
                code: "credential_already_registered",
            })
        }
        SaveCredentialOutcome::InvalidEnrollment => {
            log::debug!(subject:% = challenge.sub, reason = "invalid_enrollment"; "passkey register rejected");
            Err(IdentityError::Unauthorized {
                code: "invalid_or_expired_enrollment",
            })
        }
    }
}

pub(crate) async fn start_login(
    store: &IdentityStore,
    webauthn: &Webauthn,
    decoy_key: &[u8; 32],
    raw_email: &str,
    now: u64,
) -> Result<StartLoginResult, IdentityError> {
    let email = normalize_email(raw_email)?;
    match store
        .check_and_increment_throttle(
            "pk_login",
            &email,
            PASSKEY_LOGIN_MAX_REQUESTS,
            PASSKEY_LOGIN_WINDOW_SECONDS,
            now,
        )
        .await
        .map_err(IdentityError::Internal)?
    {
        ThrottleOutcome::Allowed => {}
        ThrottleOutcome::Throttled {
            retry_after_seconds,
        } => {
            log::debug!(retry_after_seconds; "passkey login throttled");
            return Err(IdentityError::TooManyRequests {
                retry_after_seconds,
            });
        }
    }

    let user = store
        .get_user_by_email(&email)
        .await
        .map_err(IdentityError::Internal)?;

    let mut passkeys: Vec<Passkey> = Vec::new();
    let mut resolved_sub: Option<String> = None;
    if let Some(u) = user
        && !u.cred_ids.is_empty()
    {
        resolved_sub = Some(u.sub);
        let stored = store
            .get_credentials_for_user(&u.cred_ids)
            .await
            .map_err(IdentityError::Internal)?;
        for item in stored {
            let pk: Passkey = serde_json::from_str(&item.passkey_json)
                .context("deserializing stored Passkey")
                .map_err(IdentityError::Internal)?;
            passkeys.push(pk);
        }
    }

    let challenge_id = random_token_b64url().map_err(IdentityError::Internal)?;
    if !passkeys.is_empty() {
        let (options, auth_state) = webauthn
            .start_passkey_authentication(&passkeys)
            .context("starting WebAuthn passkey authentication")
            .map_err(IdentityError::Internal)?;
        let state_json = serde_json::to_string(&auth_state)
            .context("serializing PasskeyAuthentication state")
            .map_err(IdentityError::Internal)?;
        store
            .put_pkauth_challenge(PasskeyAuthChallenge {
                challenge_id: challenge_id.clone(),
                sub: resolved_sub,
                email: Some(email),
                decoy: false,
                state_json: Some(state_json),
                consumed: false,
                expires_at: now.saturating_add(PASSKEY_CHALLENGE_TTL_SECONDS),
            })
            .await
            .map_err(IdentityError::Internal)?;
        log::debug!(challenge_id:% = challenge_id, decoy = false; "passkey login challenge issued");
        Ok(StartLoginResult {
            challenge_id,
            options,
        })
    } else {
        // Anti-enumeration: issue a structurally identical decoy assertion challenge.
        let (mut options, _unused) = webauthn
            .start_passkey_authentication(&[])
            .context("starting decoy WebAuthn passkey authentication")
            .map_err(IdentityError::Internal)?;
        let decoy_id = URL_SAFE_NO_PAD.encode(decoy_credential_id(decoy_key, &email));
        options.public_key.allow_credentials = serde_json::from_value(serde_json::json!([
            { "type": "public-key", "id": decoy_id }
        ]))
        .context("building decoy allowCredentials")
        .map_err(IdentityError::Internal)?;
        store
            .put_pkauth_challenge(PasskeyAuthChallenge {
                challenge_id: challenge_id.clone(),
                sub: None,
                email: None,
                decoy: true,
                state_json: None,
                consumed: false,
                expires_at: now.saturating_add(PASSKEY_CHALLENGE_TTL_SECONDS),
            })
            .await
            .map_err(IdentityError::Internal)?;
        log::debug!(challenge_id:% = challenge_id, decoy = true; "passkey login challenge issued");
        Ok(StartLoginResult {
            challenge_id,
            options,
        })
    }
}

pub(crate) async fn finish_login(
    store: &IdentityStore,
    webauthn: &Webauthn,
    challenge_id: &str,
    credential: PublicKeyCredential,
    now: u64,
) -> Result<FinishLoginResult, IdentityError> {
    let challenge_id = challenge_id.trim();
    if challenge_id.is_empty() || challenge_id.len() > 128 {
        return Err(IdentityError::BadRequest {
            code: "invalid_challenge_id",
            message: "challengeId must be a non-empty token".to_owned(),
        });
    }

    let Some(challenge) = store
        .consume_pkauth_challenge(challenge_id, now)
        .await
        .map_err(IdentityError::Internal)?
    else {
        return Err(IdentityError::Unauthorized {
            code: "invalid_or_expired_challenge",
        });
    };

    if challenge.decoy {
        log::debug!(challenge_id:% = challenge_id, reason = "decoy_challenge"; "passkey login rejected");
        return Err(IdentityError::Unauthorized {
            code: "authentication_failed",
        });
    }

    let state_json = challenge
        .state_json
        .as_deref()
        .context("non-decoy pkauth challenge missing stateJson")
        .map_err(IdentityError::Internal)?;
    let auth_state: PasskeyAuthentication = serde_json::from_str(state_json)
        .context("deserializing PasskeyAuthentication state")
        .map_err(IdentityError::Internal)?;

    let auth_result = webauthn
        .finish_passkey_authentication(&credential, &auth_state)
        .map_err(|err| {
            log::debug!(err:%; "passkey assertion verification failed");
            IdentityError::Unauthorized {
                code: "authentication_failed",
            }
        })?;

    if auth_result.needs_update() {
        let cred_id = URL_SAFE_NO_PAD.encode(auth_result.cred_id().as_ref());
        if let Some(stored) = store
            .get_credential(&cred_id)
            .await
            .map_err(IdentityError::Internal)?
        {
            let mut pk: Passkey = serde_json::from_str(&stored.passkey_json)
                .context("deserializing stored Passkey for counter update")
                .map_err(IdentityError::Internal)?;
            if pk.update_credential(&auth_result) == Some(true) {
                let updated_json = serde_json::to_string(&pk)
                    .context("serializing updated Passkey")
                    .map_err(IdentityError::Internal)?;
                store
                    .update_credential_after_auth(
                        &cred_id,
                        updated_json,
                        auth_result.counter(),
                        now,
                    )
                    .await
                    .map_err(IdentityError::Internal)?;
            }
        }
    }

    let sub = challenge
        .sub
        .context("non-decoy pkauth challenge missing sub")
        .map_err(IdentityError::Internal)?;
    let email = challenge
        .email
        .context("non-decoy pkauth challenge missing email")
        .map_err(IdentityError::Internal)?;

    log::debug!(subject:% = sub; "passkey login verified");
    Ok(FinishLoginResult { sub, email })
}
