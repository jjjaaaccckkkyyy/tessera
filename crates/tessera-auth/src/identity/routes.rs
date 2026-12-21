use axum::Json;
use axum::Router;
use axum::extract::State;
use axum::extract::rejection::JsonRejection;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{patch, post};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::json;
use webauthn_rs::prelude::{
    CreationChallengeResponse, PublicKeyCredential, RegisterPublicKeyCredential,
    RequestChallengeResponse,
};

use super::{
    Identity, IdentityError, RequestAuthenticator, SessionIssuer, now_unix_secs, otp, passkey,
};

#[derive(Clone)]
struct RouteState {
    identity: Identity,
    session: SessionIssuer,
    authenticate: RequestAuthenticator,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct StartOtpRequest {
    email: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StartOtpResponse {
    challenge_id: String,
    expires_in_seconds: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct VerifyOtpRequest {
    challenge_id: String,
    code: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VerifyOtpResponse {
    sub: String,
    email: String,
    enrollment_token: String,
    enrollment_expires_in_seconds: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct StartPasskeyRegisterRequest {
    enrollment_token: String,
    #[serde(default)]
    display_name: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StartPasskeyRegisterResponse {
    challenge_id: String,
    options: CreationChallengeResponse,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct FinishPasskeyRegisterRequest {
    challenge_id: String,
    credential: RegisterPublicKeyCredential,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FinishPasskeyRegisterResponse {
    sub: String,
    email: String,
    credential_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct StartPasskeyLoginRequest {
    email: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StartPasskeyLoginResponse {
    challenge_id: String,
    options: RequestChallengeResponse,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct FinishPasskeyLoginRequest {
    challenge_id: String,
    credential: PublicKeyCredential,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FinishPasskeyLoginResponse {
    sub: String,
    email: String,
}

fn deserialize_explicit_nullable_string<'de, D>(
    deserializer: D,
) -> Result<Option<Option<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct UpdateProfileRequest {
    #[serde(default, deserialize_with = "deserialize_explicit_nullable_string")]
    display_name: Option<Option<String>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct UserProfileResponse {
    sub: String,
    email: String,
    display_name: Option<String>,
}

pub(crate) fn build_router(
    identity: Identity,
    session: SessionIssuer,
    authenticate: RequestAuthenticator,
) -> Router {
    let state = RouteState {
        identity,
        session,
        authenticate,
    };
    Router::new()
        .route("/identity/otp/start", post(handle_otp_start))
        .route("/identity/otp/verify", post(handle_otp_verify))
        .route(
            "/identity/passkey/register/start",
            post(handle_passkey_register_start),
        )
        .route(
            "/identity/passkey/register/finish",
            post(handle_passkey_register_finish),
        )
        .route(
            "/identity/passkey/login/start",
            post(handle_passkey_login_start),
        )
        .route(
            "/identity/passkey/login/finish",
            post(handle_passkey_login_finish),
        )
        .route("/identity/profile", patch(handle_profile_update))
        .with_state(state)
}

fn bad_json(rejection: JsonRejection) -> IdentityError {
    IdentityError::BadRequest {
        code: "invalid_request",
        message: rejection.body_text(),
    }
}

async fn handle_otp_start(
    State(state): State<RouteState>,
    payload: Result<Json<StartOtpRequest>, JsonRejection>,
) -> Result<impl IntoResponse, IdentityError> {
    let Json(req) = payload.map_err(bad_json)?;
    let now = now_unix_secs();
    let res = otp::start_otp(
        &state.identity.inner.store,
        &state.identity.inner.mailer,
        &req.email,
        now,
    )
    .await?;
    Ok((
        StatusCode::OK,
        Json(StartOtpResponse {
            challenge_id: res.challenge_id,
            expires_in_seconds: res.expires_in_seconds,
        }),
    ))
}

async fn handle_otp_verify(
    State(state): State<RouteState>,
    payload: Result<Json<VerifyOtpRequest>, JsonRejection>,
) -> Result<Response, IdentityError> {
    let Json(req) = payload.map_err(bad_json)?;
    let now = now_unix_secs();
    let res = otp::verify_otp(
        &state.identity.inner.store,
        &req.challenge_id,
        &req.code,
        now,
    )
    .await?;
    let session_headers = (state.session)(res.sub.clone())
        .await
        .map_err(IdentityError::Internal)?;
    let mut response = (
        StatusCode::OK,
        Json(VerifyOtpResponse {
            sub: res.sub,
            email: res.email,
            enrollment_token: res.enrollment_token,
            enrollment_expires_in_seconds: res.enrollment_expires_in_seconds,
        }),
    )
        .into_response();
    response.headers_mut().extend(session_headers);
    Ok(response)
}

async fn handle_passkey_register_start(
    State(state): State<RouteState>,
    payload: Result<Json<StartPasskeyRegisterRequest>, JsonRejection>,
) -> Result<impl IntoResponse, IdentityError> {
    let Json(req) = payload.map_err(bad_json)?;
    let now = now_unix_secs();
    let res = passkey::start_register(
        &state.identity.inner.store,
        &state.identity.inner.webauthn,
        &req.enrollment_token,
        req.display_name.as_deref(),
        now,
    )
    .await?;
    Ok((
        StatusCode::OK,
        Json(StartPasskeyRegisterResponse {
            challenge_id: res.challenge_id,
            options: res.options,
        }),
    ))
}

async fn handle_passkey_register_finish(
    State(state): State<RouteState>,
    payload: Result<Json<FinishPasskeyRegisterRequest>, JsonRejection>,
) -> Result<impl IntoResponse, IdentityError> {
    let Json(req) = payload.map_err(bad_json)?;
    let now = now_unix_secs();
    let res = passkey::finish_register(
        &state.identity.inner.store,
        &state.identity.inner.webauthn,
        &req.challenge_id,
        req.credential,
        now,
    )
    .await?;
    Ok((
        StatusCode::CREATED,
        Json(FinishPasskeyRegisterResponse {
            sub: res.sub,
            email: res.email,
            credential_id: res.credential_id,
        }),
    ))
}

async fn handle_passkey_login_start(
    State(state): State<RouteState>,
    payload: Result<Json<StartPasskeyLoginRequest>, JsonRejection>,
) -> Result<impl IntoResponse, IdentityError> {
    let Json(req) = payload.map_err(bad_json)?;
    let now = now_unix_secs();
    let res = passkey::start_login(
        &state.identity.inner.store,
        &state.identity.inner.webauthn,
        &state.identity.inner.decoy_key,
        &req.email,
        now,
    )
    .await?;
    Ok((
        StatusCode::OK,
        Json(StartPasskeyLoginResponse {
            challenge_id: res.challenge_id,
            options: res.options,
        }),
    ))
}

async fn handle_passkey_login_finish(
    State(state): State<RouteState>,
    payload: Result<Json<FinishPasskeyLoginRequest>, JsonRejection>,
) -> Result<Response, IdentityError> {
    let Json(req) = payload.map_err(bad_json)?;
    let now = now_unix_secs();
    let res = passkey::finish_login(
        &state.identity.inner.store,
        &state.identity.inner.webauthn,
        &req.challenge_id,
        req.credential,
        now,
    )
    .await?;
    let session_headers = (state.session)(res.sub.clone())
        .await
        .map_err(IdentityError::Internal)?;
    let mut response = (
        StatusCode::OK,
        Json(FinishPasskeyLoginResponse {
            sub: res.sub,
            email: res.email,
        }),
    )
        .into_response();
    response.headers_mut().extend(session_headers);
    Ok(response)
}

async fn handle_profile_update(
    State(state): State<RouteState>,
    headers: HeaderMap,
    payload: Result<Json<UpdateProfileRequest>, JsonRejection>,
) -> Result<impl IntoResponse, IdentityError> {
    let Some(principal) = (state.authenticate)(headers).await else {
        return Err(IdentityError::Unauthorized {
            code: "unauthorized",
        });
    };
    let Json(req) = payload.map_err(bad_json)?;
    let Some(explicit_display_name) = req.display_name else {
        return Err(IdentityError::BadRequest {
            code: "invalid_request",
            message: "displayName field is required".to_owned(),
        });
    };
    let display_name = match explicit_display_name {
        Some(raw) => Some(passkey::validate_display_name(&raw)?),
        None => None,
    };
    let Some(user) = state
        .identity
        .inner
        .store
        .update_user_display_name(&principal.sub, display_name.as_deref())
        .await
        .map_err(IdentityError::Internal)?
    else {
        return Err(IdentityError::NotFound {
            code: "user_not_found",
        });
    };
    Ok((
        StatusCode::OK,
        Json(UserProfileResponse {
            sub: user.sub,
            email: user.email,
            display_name: user.display_name,
        }),
    ))
}

impl IntoResponse for IdentityError {
    fn into_response(self) -> Response {
        match self {
            Self::BadRequest { code, message } => {
                log::debug!(code; "identity request rejected");
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": code, "message": message })),
                )
                    .into_response()
            }
            Self::Unauthorized { code } => {
                log::debug!(code; "identity request unauthorized");
                (StatusCode::UNAUTHORIZED, Json(json!({ "error": code }))).into_response()
            }
            Self::NotFound { code } => {
                log::debug!(code; "identity resource not found");
                (StatusCode::NOT_FOUND, Json(json!({ "error": code }))).into_response()
            }
            Self::Conflict { code } => {
                log::debug!(code; "identity request conflict");
                (StatusCode::CONFLICT, Json(json!({ "error": code }))).into_response()
            }
            Self::TooManyRequests {
                retry_after_seconds,
            } => {
                log::debug!(retry_after_seconds; "identity request throttled");
                let mut resp = (
                    StatusCode::TOO_MANY_REQUESTS,
                    Json(json!({
                        "error": "too_many_requests",
                        "retryAfterSeconds": retry_after_seconds,
                    })),
                )
                    .into_response();
                if let Ok(val) = HeaderValue::from_str(&retry_after_seconds.to_string()) {
                    resp.headers_mut().insert(header::RETRY_AFTER, val);
                }
                resp
            }
            Self::MailDeliveryFailed => (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": "mail_delivery_failed" })),
            )
                .into_response(),
            Self::Internal(err) => {
                log::error!(err:%; "identity handler internal error");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": "internal_error" })),
                )
                    .into_response()
            }
        }
    }
}
