use std::fmt;
use std::time::Duration;

use anyhow::{Context, bail};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Serialize;
use sha2::{Digest, Sha256};
use url::Url;

use super::IdentityError;
use super::store::{
    ConsumeOtpOutcome, EnrollmentToken, IdentityStore, OtpChallenge, ThrottleOutcome,
};

pub(crate) const EMAIL_MAX_BYTES: usize = 254;
pub(crate) const OTP_TTL_SECONDS: u64 = 600;
pub(crate) const ENROLLMENT_TTL_SECONDS: u64 = 600;
pub(crate) const OTP_MAX_ATTEMPTS: u32 = 5;
pub(crate) const OTP_EMAIL_WINDOW_SECONDS: u64 = 300;
pub(crate) const OTP_EMAIL_MAX_REQUESTS: u32 = 3;

#[derive(Clone)]
pub(crate) struct MailSender {
    url: Url,
    token: String,
    http: reqwest::Client,
}

impl fmt::Debug for MailSender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MailSender")
            .field("url", &self.url.as_str())
            .field("token", &"[REDACTED]")
            .finish()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MailSendPayload<'a> {
    to: &'a str,
    subject: &'static str,
    text: String,
    code: &'a str,
    expires_in_seconds: u64,
}

impl MailSender {
    pub fn new(mail_url: &str, mail_token: &str) -> anyhow::Result<Self> {
        let trimmed_url = mail_url.trim();
        if !https_or_loopback_http(trimmed_url) {
            bail!("mail_url must be https (loopback http allowed)");
        }
        let url = Url::parse(trimmed_url).context("parsing mail_url")?;
        let token = mail_token.trim();
        if token.is_empty() {
            bail!("mail_token must not be empty");
        }
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .context("building mail HTTP client")?;
        Ok(Self {
            url,
            token: token.to_owned(),
            http,
        })
    }

    pub async fn send_otp(
        &self,
        to: &str,
        code: &str,
        expires_in_seconds: u64,
    ) -> anyhow::Result<()> {
        let payload = MailSendPayload {
            to,
            subject: "Your Tessera verification code",
            text: format!(
                "Your verification code is {code}. It expires in {} minutes.",
                expires_in_seconds / 60
            ),
            code,
            expires_in_seconds,
        };
        let resp = self
            .http
            .post(self.url.clone())
            .bearer_auth(&self.token)
            .json(&payload)
            .send()
            .await
            .map_err(|err| anyhow::anyhow!("mail endpoint request failed: {err}"))?;
        let status = resp.status();
        if !status.is_success() {
            bail!("mail endpoint returned status {}", status.as_u16());
        }
        Ok(())
    }
}

pub(crate) fn https_or_loopback_http(value: &str) -> bool {
    let Ok(url) = Url::parse(value) else {
        return false;
    };
    match url.scheme() {
        "https" => url.host_str().is_some(),
        "http" => {
            let host = url.host_str().unwrap_or_default();
            if host == "localhost" || host == "[::1]" {
                return true;
            }
            let Some(rest) = host.strip_prefix("127.") else {
                return false;
            };
            let octets: Vec<&str> = rest.split('.').collect();
            octets.len() == 3
                && octets.iter().all(|o| {
                    (1..=3).contains(&o.len())
                        && o.bytes().all(|b| b.is_ascii_digit())
                        && o.parse::<u16>().is_ok_and(|n| n <= 255)
                })
        }
        _ => false,
    }
}

pub(crate) fn normalize_email(raw: &str) -> Result<String, IdentityError> {
    let email = raw.trim().to_ascii_lowercase();
    if email.is_empty() || email.len() > EMAIL_MAX_BYTES {
        return Err(IdentityError::BadRequest {
            code: "invalid_email",
            message: "email must be between 1 and 254 bytes".to_owned(),
        });
    }
    if email.bytes().any(|b| b <= 0x20 || b >= 0x7f) {
        return Err(IdentityError::BadRequest {
            code: "invalid_email",
            message: "email contains invalid characters".to_owned(),
        });
    }
    let Some((local, domain)) = email.split_once('@') else {
        return Err(IdentityError::BadRequest {
            code: "invalid_email",
            message: "email must contain '@'".to_owned(),
        });
    };
    if domain.contains('@') {
        return Err(IdentityError::BadRequest {
            code: "invalid_email",
            message: "email must contain a single '@'".to_owned(),
        });
    }
    if local.is_empty()
        || local.len() > 64
        || local.starts_with('.')
        || local.ends_with('.')
        || local.contains("..")
        || !local.bytes().all(is_valid_local_byte)
    {
        return Err(IdentityError::BadRequest {
            code: "invalid_email",
            message: "email local part is invalid".to_owned(),
        });
    }
    if !is_valid_domain(domain) {
        return Err(IdentityError::BadRequest {
            code: "invalid_email",
            message: "email domain is invalid".to_owned(),
        });
    }
    Ok(email)
}

fn is_valid_local_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"!#$%&'*+/=?^_`{|}~.-".contains(&b)
}

fn is_valid_domain(domain: &str) -> bool {
    if domain.len() < 3 || domain.len() > 253 || !domain.contains('.') {
        return false;
    }
    let labels: Vec<&str> = domain.split('.').collect();
    if labels.len() < 2 {
        return false;
    }
    let valid_labels = labels.iter().all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    });
    let valid_tld = labels
        .last()
        .is_some_and(|tld| tld.len() >= 2 && tld.bytes().all(|b| b.is_ascii_alphabetic()));
    valid_labels && valid_tld
}

pub(crate) fn random_token_b64url() -> anyhow::Result<String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("csprng failure: {e}"))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

pub(crate) fn random_otp_code() -> anyhow::Result<String> {
    let limit = (u32::MAX / 1_000_000) * 1_000_000;
    loop {
        let mut buf = [0u8; 4];
        getrandom::fill(&mut buf).map_err(|e| anyhow::anyhow!("csprng failure: {e}"))?;
        let val = u32::from_le_bytes(buf);
        if val < limit {
            return Ok(format!("{:06}", val % 1_000_000));
        }
    }
}

pub(crate) fn hash_otp_code(challenge_id: &str, code: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"tessera-otp-v1:");
    hasher.update(challenge_id.as_bytes());
    hasher.update(b":");
    hasher.update(code.as_bytes());
    hex::encode(hasher.finalize())
}

pub(crate) fn hash_enrollment_token(raw_token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"tessera-enroll-v1:");
    hasher.update(raw_token.as_bytes());
    hex::encode(hasher.finalize())
}

pub(crate) struct StartOtpResult {
    pub challenge_id: String,
    pub expires_in_seconds: u64,
}

pub(crate) struct VerifyOtpResult {
    pub sub: String,
    pub email: String,
    pub enrollment_token: String,
    pub enrollment_expires_in_seconds: u64,
}

pub(crate) async fn start_otp(
    store: &IdentityStore,
    mailer: &MailSender,
    raw_email: &str,
    now: u64,
) -> Result<StartOtpResult, IdentityError> {
    let email = normalize_email(raw_email)?;
    match store
        .check_and_increment_throttle(
            "otp_email",
            &email,
            OTP_EMAIL_MAX_REQUESTS,
            OTP_EMAIL_WINDOW_SECONDS,
            now,
        )
        .await
        .map_err(IdentityError::Internal)?
    {
        ThrottleOutcome::Allowed => {}
        ThrottleOutcome::Throttled {
            retry_after_seconds,
        } => {
            log::debug!(retry_after_seconds; "otp start throttled");
            return Err(IdentityError::TooManyRequests {
                retry_after_seconds,
            });
        }
    }

    let challenge_id = random_token_b64url().map_err(IdentityError::Internal)?;
    let code = random_otp_code().map_err(IdentityError::Internal)?;
    let code_hash = hash_otp_code(&challenge_id, &code);
    let expires_at = now.saturating_add(OTP_TTL_SECONDS);

    store
        .put_otp_challenge(OtpChallenge {
            challenge_id: challenge_id.clone(),
            email: email.clone(),
            code_hash,
            attempts: 0,
            consumed: false,
            expires_at,
        })
        .await
        .map_err(IdentityError::Internal)?;

    if let Err(err) = mailer.send_otp(&email, &code, OTP_TTL_SECONDS).await {
        log::warn!(err:%; "failed to deliver OTP email");
        if let Err(del_err) = store.delete_otp_challenge(&challenge_id).await {
            log::warn!(del_err:%; "failed to clean up unsent OTP challenge");
        }
        return Err(IdentityError::MailDeliveryFailed);
    }

    log::debug!(challenge_id:% = challenge_id; "otp challenge issued");
    Ok(StartOtpResult {
        challenge_id,
        expires_in_seconds: OTP_TTL_SECONDS,
    })
}

pub(crate) async fn verify_otp(
    store: &IdentityStore,
    challenge_id: &str,
    code: &str,
    now: u64,
) -> Result<VerifyOtpResult, IdentityError> {
    let challenge_id = challenge_id.trim();
    let code = code.trim();
    if challenge_id.is_empty() || challenge_id.len() > 128 {
        return Err(IdentityError::BadRequest {
            code: "invalid_challenge_id",
            message: "challengeId must be a non-empty token".to_owned(),
        });
    }
    if code.is_empty() || code.len() > 32 {
        return Err(IdentityError::BadRequest {
            code: "invalid_code",
            message: "code must be provided".to_owned(),
        });
    }

    let expected_hash = hash_otp_code(challenge_id, code);
    let email = match store
        .consume_otp_challenge(challenge_id, &expected_hash, OTP_MAX_ATTEMPTS, now)
        .await
        .map_err(IdentityError::Internal)?
    {
        ConsumeOtpOutcome::Verified { email } => email,
        ConsumeOtpOutcome::InvalidOrExpired => {
            log::debug!(challenge_id:% = challenge_id, reason = "invalid_or_expired"; "otp verify rejected");
            return Err(IdentityError::Unauthorized {
                code: "invalid_or_expired_challenge",
            });
        }
    };

    let user = store
        .get_or_create_user(&email, now)
        .await
        .map_err(IdentityError::Internal)?;

    let raw_enrollment_token = random_token_b64url().map_err(IdentityError::Internal)?;
    let token_hash = hash_enrollment_token(&raw_enrollment_token);
    store
        .put_enrollment_token(EnrollmentToken {
            token_hash,
            sub: user.sub.clone(),
            email: user.email.clone(),
            verified_at: now,
            consumed: false,
            expires_at: now.saturating_add(ENROLLMENT_TTL_SECONDS),
        })
        .await
        .map_err(IdentityError::Internal)?;

    log::debug!(challenge_id:% = challenge_id, subject:% = user.sub; "otp verified");
    Ok(VerifyOtpResult {
        sub: user.sub,
        email: user.email,
        enrollment_token: raw_enrollment_token,
        enrollment_expires_in_seconds: ENROLLMENT_TTL_SECONDS,
    })
}
