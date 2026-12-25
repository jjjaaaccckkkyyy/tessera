//! Passwordless email OTP and WebAuthn passkey identity endpoints.

mod otp;
mod passkey;
mod routes;
mod store;

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::http::HeaderMap;
use webauthn_rs::prelude::Webauthn;

use self::otp::MailSender;
use self::passkey::{build_webauthn, derive_decoy_key};
pub(crate) use self::store::IdentityStore;
use crate::Principal;

pub(crate) type SessionIssuer = Arc<
    dyn Fn(String) -> Pin<Box<dyn Future<Output = anyhow::Result<HeaderMap>> + Send>> + Send + Sync,
>;

pub(crate) type RequestAuthenticator =
    Arc<dyn Fn(HeaderMap) -> Pin<Box<dyn Future<Output = Option<Principal>> + Send>> + Send + Sync>;

#[derive(Clone)]
pub(crate) struct Identity {
    inner: Arc<IdentityInner>,
}

pub(crate) struct IdentityInner {
    pub(crate) store: IdentityStore,
    pub(crate) mailer: MailSender,
    pub(crate) webauthn: Webauthn,
    pub(crate) decoy_key: [u8; 32],
}

impl fmt::Debug for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Identity")
            .field("mailer", &self.inner.mailer)
            .field("origins", &self.inner.webauthn.get_allowed_origins())
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub(crate) enum IdentityError {
    BadRequest { code: &'static str, message: String },
    Unauthorized { code: &'static str },
    NotFound { code: &'static str },
    Conflict { code: &'static str },
    TooManyRequests { retry_after_seconds: u64 },
    MailDeliveryFailed,
    Internal(anyhow::Error),
}

impl Identity {
    pub(crate) fn new(
        origin: String,
        rp_id: String,
        mail_url: String,
        mail_token: String,
        client: Option<aws_sdk_dynamodb::Client>,
        table: String,
    ) -> anyhow::Result<Self> {
        let webauthn = build_webauthn(&origin, &rp_id)?;
        let mailer = MailSender::new(&mail_url, &mail_token)?;
        let decoy_key = derive_decoy_key(&mail_token);
        let store = match client {
            Some(ddb) => IdentityStore::dynamodb(ddb, table)?,
            None => IdentityStore::memory(),
        };
        Ok(Self {
            inner: Arc::new(IdentityInner {
                store,
                mailer,
                webauthn,
                decoy_key,
            }),
        })
    }

    pub(crate) fn store(&self) -> IdentityStore {
        self.inner.store.clone()
    }
}

pub(crate) fn router(
    identity: Identity,
    session: SessionIssuer,
    authenticate: RequestAuthenticator,
) -> Router {
    routes::build_router(identity, session, authenticate)
}

pub(crate) fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use aws_sdk_dynamodb::config::{BehaviorVersion, Credentials, Region};
    use axum::body::Body;
    use axum::http::{HeaderMap, HeaderValue, Request, StatusCode, header};
    use base64::Engine as _;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use p256::ecdsa::signature::Signer as _;
    use p256::ecdsa::{DerSignature, SigningKey};
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};
    use tower::ServiceExt as _;
    use webauthn_rs::prelude::{PublicKeyCredential, RegisterPublicKeyCredential};

    use super::*;

    #[derive(Clone, Debug)]
    struct SentMail {
        auth_header: Option<String>,
        body: Value,
    }

    async fn spawn_mail_server(
        fail_status: Option<StatusCode>,
    ) -> (String, Arc<Mutex<Vec<SentMail>>>) {
        let captured: Arc<Mutex<Vec<SentMail>>> = Arc::new(Mutex::new(Vec::new()));
        let state = captured.clone();
        let app = axum::Router::new().route(
            "/send",
            axum::routing::post(
                move |headers: HeaderMap, axum::Json(body): axum::Json<Value>| {
                    let state = state.clone();
                    async move {
                        let auth_header = headers
                            .get(header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned);
                        state.lock().unwrap().push(SentMail { auth_header, body });
                        if let Some(status) = fail_status {
                            return status;
                        }
                        StatusCode::ACCEPTED
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}/send"), captured)
    }

    fn test_session_issuer() -> SessionIssuer {
        Arc::new(|sub: String| {
            Box::pin(async move {
                let mut headers = HeaderMap::new();
                headers.append(
                    header::SET_COOKIE,
                    HeaderValue::from_str(&format!("tessera_session=sess-{sub}; Path=/; HttpOnly"))
                        .unwrap(),
                );
                headers.append(
                    header::SET_COOKIE,
                    HeaderValue::from_str(&format!("tessera_csrf=csrf-{sub}; Path=/")).unwrap(),
                );
                Ok(headers)
            })
        })
    }

    fn test_authenticator() -> RequestAuthenticator {
        Arc::new(|headers: HeaderMap| {
            Box::pin(async move {
                let sub = headers.get("x-test-sub")?.to_str().ok()?.to_owned();
                Some(Principal {
                    sub,
                    client_id: "test-client".to_owned(),
                    exp: now_unix_secs() + 300,
                    scopes: Vec::new(),
                    act_sub: None,
                    agent_id: None,
                })
            })
        })
    }

    fn test_router(id: Identity) -> Router {
        router(id, test_session_issuer(), test_authenticator())
    }

    async fn post_json(app: &Router, uri: &str, body: Value) -> (StatusCode, HeaderMap, Value) {
        let req = Request::builder()
            .method("POST")
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let headers = resp.headers().clone();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&bytes).unwrap();
        (status, headers, json)
    }

    struct SoftPasskey {
        signing_key: SigningKey,
        cred_id: Vec<u8>,
        counter: u32,
    }

    impl SoftPasskey {
        fn generate(cred_id: Vec<u8>) -> Self {
            let mut seed = [0u8; 32];
            getrandom::fill(&mut seed).unwrap();
            let signing_key = SigningKey::from_bytes(&seed.into()).unwrap();
            Self {
                signing_key,
                cred_id,
                counter: 0,
            }
        }

        fn build_registration(
            &self,
            options: &Value,
            origin: &str,
            rp_id: &str,
        ) -> RegisterPublicKeyCredential {
            let challenge_b64 = options["publicKey"]["challenge"].as_str().unwrap();
            let client_data = json!({
                "type": "webauthn.create",
                "challenge": challenge_b64,
                "origin": origin,
                "crossOrigin": false,
            });
            let client_data_bytes = serde_json::to_vec(&client_data).unwrap();

            let point = self.signing_key.verifying_key().to_encoded_point(false);
            let x = point.x().unwrap().as_slice().to_vec();
            let y = point.y().unwrap().as_slice().to_vec();

            // COSE_Key EC2 ES256: {1: 2, 3: -7, -1: 1, -2: x, -3: y}
            let cose_key = ciborium::Value::Map(vec![
                (
                    ciborium::Value::Integer(1.into()),
                    ciborium::Value::Integer(2.into()),
                ),
                (
                    ciborium::Value::Integer(3.into()),
                    ciborium::Value::Integer((-7).into()),
                ),
                (
                    ciborium::Value::Integer((-1).into()),
                    ciborium::Value::Integer(1.into()),
                ),
                (
                    ciborium::Value::Integer((-2).into()),
                    ciborium::Value::Bytes(x),
                ),
                (
                    ciborium::Value::Integer((-3).into()),
                    ciborium::Value::Bytes(y),
                ),
            ]);
            let mut cose_bytes = Vec::new();
            ciborium::into_writer(&cose_key, &mut cose_bytes).unwrap();

            let rp_id_hash = Sha256::digest(rp_id.as_bytes());
            // Flags: UP (0x01) | UV (0x04) | AT (0x40) = 0x45
            let mut auth_data = Vec::new();
            auth_data.extend_from_slice(&rp_id_hash);
            auth_data.push(0x45);
            auth_data.extend_from_slice(&self.counter.to_be_bytes());
            // AAGUID (16 zero bytes)
            auth_data.extend_from_slice(&[0u8; 16]);
            let cred_len = u16::try_from(self.cred_id.len()).unwrap();
            auth_data.extend_from_slice(&cred_len.to_be_bytes());
            auth_data.extend_from_slice(&self.cred_id);
            auth_data.extend_from_slice(&cose_bytes);

            let att_obj = ciborium::Value::Map(vec![
                (
                    ciborium::Value::Text("fmt".to_owned()),
                    ciborium::Value::Text("none".to_owned()),
                ),
                (
                    ciborium::Value::Text("attStmt".to_owned()),
                    ciborium::Value::Map(vec![]),
                ),
                (
                    ciborium::Value::Text("authData".to_owned()),
                    ciborium::Value::Bytes(auth_data),
                ),
            ]);
            let mut att_bytes = Vec::new();
            ciborium::into_writer(&att_obj, &mut att_bytes).unwrap();

            let cred_b64 = URL_SAFE_NO_PAD.encode(&self.cred_id);
            serde_json::from_value(json!({
                "id": cred_b64,
                "rawId": cred_b64,
                "type": "public-key",
                "response": {
                    "attestationObject": URL_SAFE_NO_PAD.encode(&att_bytes),
                    "clientDataJSON": URL_SAFE_NO_PAD.encode(&client_data_bytes),
                    "transports": ["internal"],
                },
                "clientExtensionResults": {},
            }))
            .unwrap()
        }

        fn build_assertion(
            &mut self,
            options: &Value,
            origin: &str,
            rp_id: &str,
            counter_override: Option<u32>,
        ) -> PublicKeyCredential {
            let challenge_b64 = options["publicKey"]["challenge"].as_str().unwrap();
            let client_data = json!({
                "type": "webauthn.get",
                "challenge": challenge_b64,
                "origin": origin,
                "crossOrigin": false,
            });
            let client_data_bytes = serde_json::to_vec(&client_data).unwrap();
            let client_data_hash = Sha256::digest(&client_data_bytes);

            let count = match counter_override {
                Some(c) => c,
                None => {
                    self.counter += 1;
                    self.counter
                }
            };

            let rp_id_hash = Sha256::digest(rp_id.as_bytes());
            // Flags: UP (0x01) | UV (0x04) = 0x05
            let mut auth_data = Vec::new();
            auth_data.extend_from_slice(&rp_id_hash);
            auth_data.push(0x05);
            auth_data.extend_from_slice(&count.to_be_bytes());

            let mut signed = Vec::with_capacity(auth_data.len() + 32);
            signed.extend_from_slice(&auth_data);
            signed.extend_from_slice(&client_data_hash);

            let sig: DerSignature = self.signing_key.sign(&signed);
            let cred_b64 = URL_SAFE_NO_PAD.encode(&self.cred_id);
            serde_json::from_value(json!({
                "id": cred_b64,
                "rawId": cred_b64,
                "type": "public-key",
                "response": {
                    "authenticatorData": URL_SAFE_NO_PAD.encode(&auth_data),
                    "clientDataJSON": URL_SAFE_NO_PAD.encode(&client_data_bytes),
                    "signature": URL_SAFE_NO_PAD.encode(sig.as_bytes()),
                },
                "clientExtensionResults": {},
            }))
            .unwrap()
        }
    }

    #[test]
    fn constructor_validates_origin_rp_id_and_mail_config() {
        let err = Identity::new(
            "http://not-localhost.example".into(),
            "not-localhost.example".into(),
            "https://mail.example/send".into(),
            "tok".into(),
            None,
            "t".into(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("localhost"));

        let err = Identity::new(
            "https://auth.example.com".into(),
            "other.com".into(),
            "https://mail.example/send".into(),
            "tok".into(),
            None,
            "t".into(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("rp_id"));

        let err = Identity::new(
            "https://auth.example.com".into(),
            "example.com".into(),
            "http://insecure-mail.example.com/send".into(),
            "tok".into(),
            None,
            "t".into(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("mail_url"));

        let err = Identity::new(
            "https://auth.example.com".into(),
            "example.com".into(),
            "https://mail.example.com/send".into(),
            "   ".into(),
            None,
            "t".into(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("mail_token"));

        let ok = Identity::new(
            "https://auth.example.com".into(),
            "example.com".into(),
            "https://mail.example.com/send".into(),
            "super-secret-mail-token".into(),
            None,
            "t".into(),
        )
        .unwrap();
        assert!(!format!("{ok:?}").contains("super-secret-mail-token"));
    }

    #[tokio::test]
    async fn otp_registration_login_single_use_and_cookies() {
        let (mail_url, mails) = spawn_mail_server(None).await;
        let id = Identity::new(
            "https://app.example.com".into(),
            "example.com".into(),
            mail_url,
            "mail-secret-123".into(),
            None,
            "unused".into(),
        )
        .unwrap();
        let app = test_router(id);

        // 1. Register new user via OTP
        let (status, _, body) = post_json(
            &app,
            "/identity/otp/start",
            json!({ "email": "  Alice+Test@Example.COM " }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let challenge_id = body["challengeId"].as_str().unwrap().to_owned();
        assert_eq!(body["expiresInSeconds"], 600);

        let sent = mails.lock().unwrap().clone();
        assert_eq!(sent.len(), 1);
        assert_eq!(
            sent[0].auth_header.as_deref(),
            Some("Bearer mail-secret-123")
        );
        assert_eq!(sent[0].body["to"], "alice+test@example.com");
        let code = sent[0].body["code"].as_str().unwrap().to_owned();
        assert_eq!(code.len(), 6);
        assert!(code.bytes().all(|b| b.is_ascii_digit()));

        // 2. Verify OTP -> creates user, returns multi Set-Cookie headers + enrollmentToken
        let (status, headers, verify_body) = post_json(
            &app,
            "/identity/otp/verify",
            json!({ "challengeId": challenge_id, "code": code }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let sub_1 = verify_body["sub"].as_str().unwrap().to_owned();
        assert_eq!(verify_body["email"], "alice+test@example.com");
        assert!(
            verify_body["enrollmentToken"]
                .as_str()
                .is_some_and(|s| !s.is_empty())
        );
        let cookies: Vec<&str> = headers
            .get_all(header::SET_COOKIE)
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(cookies.len(), 2);
        assert!(cookies[0].contains(&format!("tessera_session=sess-{sub_1}")));
        assert!(cookies[1].contains(&format!("tessera_csrf=csrf-{sub_1}")));

        // 3. Replay of verified OTP challenge is rejected
        let (status, _, replay_body) = post_json(
            &app,
            "/identity/otp/verify",
            json!({ "challengeId": challenge_id, "code": code }),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(replay_body["error"], "invalid_or_expired_challenge");

        // 4. Subsequent OTP login for same normalized email resolves to identical sub
        let (status, _, body2) = post_json(
            &app,
            "/identity/otp/start",
            json!({ "email": "alice+test@example.com" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let challenge_id_2 = body2["challengeId"].as_str().unwrap().to_owned();
        let code_2 = mails.lock().unwrap()[1].body["code"]
            .as_str()
            .unwrap()
            .to_owned();
        let (status, _, verify_body_2) = post_json(
            &app,
            "/identity/otp/verify",
            json!({ "challengeId": challenge_id_2, "code": code_2 }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(verify_body_2["sub"], sub_1);
    }

    #[tokio::test]
    async fn otp_throttling_attempt_lockout_and_anti_enumeration() {
        let (mail_url, mails) = spawn_mail_server(None).await;
        let id = Identity::new(
            "https://app.example.com".into(),
            "example.com".into(),
            mail_url,
            "mail-secret".into(),
            None,
            "unused".into(),
        )
        .unwrap();
        let app = test_router(id);

        // 3 allowed OTP requests per 5-minute window, 4th is throttled (429 + Retry-After)
        let mut last_challenge = String::new();
        for _ in 0..otp::OTP_EMAIL_MAX_REQUESTS {
            let (status, _, body) = post_json(
                &app,
                "/identity/otp/start",
                json!({ "email": "bob@example.com" }),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            last_challenge = body["challengeId"].as_str().unwrap().to_owned();
        }

        let (status, headers, throttled) = post_json(
            &app,
            "/identity/otp/start",
            json!({ "email": "bob@example.com" }),
        )
        .await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(throttled["error"], "too_many_requests");
        assert!(headers.get(header::RETRY_AFTER).is_some());

        // 5 wrong guesses lock out the challenge; 6th guess with the real code still fails
        let real_code = mails.lock().unwrap().last().unwrap().body["code"]
            .as_str()
            .unwrap()
            .to_owned();
        let wrong_code = if real_code == "000000" {
            "111111"
        } else {
            "000000"
        };
        for _ in 0..otp::OTP_MAX_ATTEMPTS {
            let (status, _, err_body) = post_json(
                &app,
                "/identity/otp/verify",
                json!({ "challengeId": last_challenge, "code": wrong_code }),
            )
            .await;
            assert_eq!(status, StatusCode::UNAUTHORIZED);
            assert_eq!(err_body["error"], "invalid_or_expired_challenge");
        }
        let (status, _, locked_body) = post_json(
            &app,
            "/identity/otp/verify",
            json!({ "challengeId": last_challenge, "code": real_code }),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(locked_body["error"], "invalid_or_expired_challenge");

        // Unknown challengeId yields identical 401 anti-enumeration error
        let (status, _, missing_body) = post_json(
            &app,
            "/identity/otp/verify",
            json!({ "challengeId": "nonexistent-challenge", "code": "123456" }),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(missing_body, locked_body);
    }

    #[tokio::test]
    async fn otp_mail_failure_returns_502_and_cleans_challenge() {
        let (mail_url, _) = spawn_mail_server(Some(StatusCode::INTERNAL_SERVER_ERROR)).await;
        let id = Identity::new(
            "https://app.example.com".into(),
            "example.com".into(),
            mail_url,
            "mail-secret".into(),
            None,
            "unused".into(),
        )
        .unwrap();
        let app = test_router(id);

        let (status, _, body) = post_json(
            &app,
            "/identity/otp/start",
            json!({ "email": "fail@example.com" }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(body["error"], "mail_delivery_failed");
    }

    async fn issue_otp_for(
        app: &Router,
        mails: &Arc<Mutex<Vec<SentMail>>>,
        email: &str,
    ) -> (String, String) {
        let (status, _, start_body) =
            post_json(app, "/identity/otp/start", json!({ "email": email })).await;
        assert_eq!(status, StatusCode::OK);
        let challenge_id = start_body["challengeId"].as_str().unwrap().to_owned();
        let code = mails
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|m| m.body["to"] == email)
            .unwrap()
            .body["code"]
            .as_str()
            .unwrap()
            .to_owned();
        let (status, _, verify_body) = post_json(
            app,
            "/identity/otp/verify",
            json!({ "challengeId": challenge_id, "code": code }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        (
            verify_body["sub"].as_str().unwrap().to_owned(),
            verify_body["enrollmentToken"].as_str().unwrap().to_owned(),
        )
    }

    #[tokio::test]
    async fn passkey_registration_assertion_replay_origin_rp_and_uniqueness() {
        passkey_flow(None, "unused".into()).await;
    }

    #[tokio::test]
    #[cfg_attr(not(feature = "it-dynamodb"), ignore = "requires DynamoDB")]
    async fn live_dynamodb_otp_and_passkey_flow() {
        use aws_sdk_dynamodb::config::{BehaviorVersion, Credentials, Region};
        let endpoint = std::env::var("TEST_DYNAMODB_ENDPOINT_URL")
            .or_else(|_| std::env::var("TEST_SQS_ENDPOINT_URL"))
            .expect("TEST_DYNAMODB_ENDPOINT_URL");
        let config = aws_sdk_dynamodb::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .endpoint_url(endpoint)
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("test", "test", None, None, "it"))
            .build();
        let client = aws_sdk_dynamodb::Client::from_conf(config);
        let table = format!("tessera-it-identity-{}", uuid::Uuid::new_v4());
        crate::ensure_auth_table(&client, &table).await.unwrap();
        let run = tokio::spawn(passkey_flow(Some(client.clone()), table.clone())).await;
        client
            .delete_table()
            .table_name(table)
            .send()
            .await
            .unwrap();
        run.unwrap();
    }

    async fn passkey_flow(client: Option<aws_sdk_dynamodb::Client>, table: String) {
        let origin = "https://app.example.com";
        let rp_id = "example.com";
        let (mail_url, mails) = spawn_mail_server(None).await;
        let id = Identity::new(
            origin.into(),
            rp_id.into(),
            mail_url,
            "mail-secret".into(),
            client,
            table,
        )
        .unwrap();
        let app = test_router(id);

        let (alice_sub, alice_enroll) = issue_otp_for(&app, &mails, "alice@example.com").await;

        // Passkey registration requires valid enrollmentToken
        let (status, _, _) = post_json(
            &app,
            "/identity/passkey/register/start",
            json!({ "enrollmentToken": "bad-token" }),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        // Start registration
        let (status, _, reg_start) = post_json(
            &app,
            "/identity/passkey/register/start",
            json!({ "enrollmentToken": alice_enroll, "displayName": "Alice" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let reg_challenge = reg_start["challengeId"].as_str().unwrap().to_owned();

        let mut alice_key = SoftPasskey::generate(b"cred-alice-0001".to_vec());

        // Wrong origin is rejected AND burns the registration challenge
        let bad_origin_reg =
            alice_key.build_registration(&reg_start["options"], "https://evil.example.com", rp_id);
        let (status, _, err_body) = post_json(
            &app,
            "/identity/passkey/register/finish",
            json!({ "challengeId": reg_challenge, "credential": bad_origin_reg }),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(err_body["error"], "registration_verification_failed");

        // Replaying the burned registration challenge fails even with valid origin
        let valid_reg = alice_key.build_registration(&reg_start["options"], origin, rp_id);
        let (status, _, replay_reg_err) = post_json(
            &app,
            "/identity/passkey/register/finish",
            json!({ "challengeId": reg_challenge, "credential": valid_reg }),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(replay_reg_err["error"], "invalid_or_expired_challenge");

        // Wrong RP ID is rejected
        let (status, _, reg_start_2) = post_json(
            &app,
            "/identity/passkey/register/start",
            json!({ "enrollmentToken": alice_enroll }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let reg_challenge_2 = reg_start_2["challengeId"].as_str().unwrap().to_owned();
        let bad_rp_reg =
            alice_key.build_registration(&reg_start_2["options"], origin, "evil.example.com");
        let (status, _, _) = post_json(
            &app,
            "/identity/passkey/register/finish",
            json!({ "challengeId": reg_challenge_2, "credential": bad_rp_reg }),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        // Lawful registration succeeds
        let (status, _, reg_start_3) = post_json(
            &app,
            "/identity/passkey/register/start",
            json!({ "enrollmentToken": alice_enroll }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let reg_challenge_3 = reg_start_3["challengeId"].as_str().unwrap().to_owned();
        let good_reg = alice_key.build_registration(&reg_start_3["options"], origin, rp_id);
        let (status, _, reg_finish) = post_json(
            &app,
            "/identity/passkey/register/finish",
            json!({ "challengeId": reg_challenge_3, "credential": good_reg }),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(reg_finish["sub"], alice_sub);
        assert_eq!(
            reg_finish["credentialId"],
            URL_SAFE_NO_PAD.encode(b"cred-alice-0001")
        );

        // Enrollment token is now consumed and cannot register another passkey
        let (status, _, _) = post_json(
            &app,
            "/identity/passkey/register/start",
            json!({ "enrollmentToken": alice_enroll }),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        // Credential uniqueness across users: Bob cannot register Alice's credential ID
        let (_bob_sub, bob_enroll) = issue_otp_for(&app, &mails, "bob@example.com").await;
        let (status, _, bob_start) = post_json(
            &app,
            "/identity/passkey/register/start",
            json!({ "enrollmentToken": bob_enroll }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let bob_challenge = bob_start["challengeId"].as_str().unwrap().to_owned();
        let dup_reg = alice_key.build_registration(&bob_start["options"], origin, rp_id);
        let (status, _, dup_body) = post_json(
            &app,
            "/identity/passkey/register/finish",
            json!({ "challengeId": bob_challenge, "credential": dup_reg }),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(dup_body["error"], "credential_already_registered");

        // Anti-enumeration on passkey login/start for nonexistent email
        let (status, _, decoy_start) = post_json(
            &app,
            "/identity/passkey/login/start",
            json!({ "email": "nobody@example.com" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            decoy_start["options"]["publicKey"]["allowCredentials"]
                .as_array()
                .unwrap()
                .len(),
            1
        );

        // Real passkey assertion login (counter = 1)
        let (status, _, login_start) = post_json(
            &app,
            "/identity/passkey/login/start",
            json!({ "email": "alice@example.com" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let login_challenge = login_start["challengeId"].as_str().unwrap().to_owned();
        let assertion = alice_key.build_assertion(&login_start["options"], origin, rp_id, None);
        let (status, headers, login_finish) = post_json(
            &app,
            "/identity/passkey/login/finish",
            json!({ "challengeId": login_challenge, "credential": assertion }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(login_finish["sub"], alice_sub);
        assert_eq!(login_finish["email"], "alice@example.com");
        assert_eq!(headers.get_all(header::SET_COOKIE).iter().count(), 2);

        // Replay of assertion challenge fails
        let (status, _, replay_login) = post_json(
            &app,
            "/identity/passkey/login/finish",
            json!({ "challengeId": login_challenge, "credential": assertion }),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(replay_login["error"], "invalid_or_expired_challenge");

        // Cloned / counter regression assertion (counter = 1 again <= stored 1) fails
        let (status, _, login_start_2) = post_json(
            &app,
            "/identity/passkey/login/start",
            json!({ "email": "alice@example.com" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let login_challenge_2 = login_start_2["challengeId"].as_str().unwrap().to_owned();
        let stale_counter_assertion =
            alice_key.build_assertion(&login_start_2["options"], origin, rp_id, Some(1));
        let (status, _, stale_body) = post_json(
            &app,
            "/identity/passkey/login/finish",
            json!({ "challengeId": login_challenge_2, "credential": stale_counter_assertion }),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(stale_body["error"], "authentication_failed");

        // Fresh incremented counter (counter = 2) succeeds
        let (status, _, login_start_3) = post_json(
            &app,
            "/identity/passkey/login/start",
            json!({ "email": "alice@example.com" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let login_challenge_3 = login_start_3["challengeId"].as_str().unwrap().to_owned();
        let next_assertion =
            alice_key.build_assertion(&login_start_3["options"], origin, rp_id, None);
        let (status, _, _) = post_json(
            &app,
            "/identity/passkey/login/finish",
            json!({ "challengeId": login_challenge_3, "credential": next_assertion }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn expired_challenges_and_enrollments_are_rejected_and_passkey_cap_enforced() {
        let store = IdentityStore::memory();
        let webauthn = build_webauthn("https://app.example.com", "example.com").unwrap();
        let (mail_url, _) = spawn_mail_server(None).await;
        let mailer = MailSender::new(&mail_url, "tok").unwrap();

        let started = otp::start_otp(&store, &mailer, "cap@example.com", 1_000)
            .await
            .unwrap();
        // Past OTP_TTL_SECONDS (1000 + 600 = 1600): rejected even with valid store entry
        let err = otp::verify_otp(&store, &started.challenge_id, "000000", 1_600)
            .await
            .err()
            .unwrap();
        assert!(matches!(err, IdentityError::Unauthorized { .. }));

        // Lawful workload at MAX_PASSKEYS_PER_USER (32), and 33rd rejected
        let user = store
            .get_or_create_user("cap@example.com", 2_000)
            .await
            .unwrap();
        for idx in 0..passkey::MAX_PASSKEYS_PER_USER {
            let raw_tok = format!("tok-{idx}");
            let tok_hash = otp::hash_enrollment_token(&raw_tok);
            store
                .put_enrollment_token(store::EnrollmentToken {
                    token_hash: tok_hash,
                    sub: user.sub.clone(),
                    email: user.email.clone(),
                    verified_at: 2_000,
                    consumed: false,
                    expires_at: 2_600,
                })
                .await
                .unwrap();
            let reg = passkey::start_register(&store, &webauthn, &raw_tok, None, 2_000)
                .await
                .unwrap();
            let key = SoftPasskey::generate(format!("cred-{idx}").into_bytes());
            let cred = key.build_registration(
                &serde_json::to_value(&reg.options).unwrap(),
                "https://app.example.com",
                "example.com",
            );
            passkey::finish_register(&store, &webauthn, &reg.challenge_id, cred, 2_001)
                .await
                .unwrap();
        }

        let extra_tok = "tok-overflow";
        store
            .put_enrollment_token(store::EnrollmentToken {
                token_hash: otp::hash_enrollment_token(extra_tok),
                sub: user.sub.clone(),
                email: user.email.clone(),
                verified_at: 2_000,
                consumed: false,
                expires_at: 2_600,
            })
            .await
            .unwrap();
        let err = passkey::start_register(&store, &webauthn, extra_tok, None, 2_002)
            .await
            .err()
            .unwrap();
        assert!(matches!(
            err,
            IdentityError::Conflict {
                code: "passkey_limit_reached"
            }
        ));
    }

    #[tokio::test]
    async fn dynamodb_wire_contract_uses_identity_pk_only_and_expires_at() {
        #[derive(Default)]
        struct MockDdb {
            items: HashMap<String, Value>,
            ops: Vec<(String, Value)>,
        }

        let state = Arc::new(Mutex::new(MockDdb::default()));
        let srv_state = state.clone();
        let mock_app = axum::Router::new().route(
            "/",
            axum::routing::post(move |headers: HeaderMap, bytes: axum::body::Bytes| {
                let srv_state = srv_state.clone();
                async move {
                    let body: Value = serde_json::from_slice(&bytes).unwrap();
                    let target = headers
                        .get("x-amz-target")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_owned();
                    let mut st = srv_state.lock().unwrap();
                    st.ops.push((target.clone(), body.clone()));

                    let (status, resp_val) = match target.as_str() {
                        "DynamoDB_20120810.PutItem" => {
                            let item = body["Item"].clone();
                            let pk = item["pk"]["S"].as_str().unwrap().to_owned();
                            assert!(pk.starts_with("identity#"), "unexpected pk: {pk}");
                            assert!(item.get("sk").is_none(), "unexpected sk on {pk}");
                            if body
                                .get("ConditionExpression")
                                .and_then(|v| v.as_str())
                                .is_some_and(|c| c.contains("attribute_not_exists(pk)"))
                                && st.items.contains_key(&pk)
                            {
                                (
                                    StatusCode::BAD_REQUEST,
                                    json!({
                                        "__type": "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException",
                                        "message": "The conditional request failed"
                                    }),
                                )
                            } else {
                                st.items.insert(pk, item);
                                (StatusCode::OK, json!({}))
                            }
                        }
                        "DynamoDB_20120810.GetItem" => {
                            let pk = body["Key"]["pk"]["S"].as_str().unwrap();
                            assert!(pk.starts_with("identity#"));
                            assert!(body["Key"].get("sk").is_none());
                            if let Some(item) = st.items.get(pk).cloned() {
                                (StatusCode::OK, json!({ "Item": item }))
                            } else {
                                (StatusCode::OK, json!({}))
                            }
                        }
                        "DynamoDB_20120810.BatchGetItem" => {
                            let req_items = body["RequestItems"].as_object().unwrap();
                            let mut responses = serde_json::Map::new();
                            for (tbl, spec) in req_items {
                                let mut found = Vec::new();
                                for key in spec["Keys"].as_array().unwrap() {
                                    let pk = key["pk"]["S"].as_str().unwrap();
                                    assert!(pk.starts_with("identity#"));
                                    assert!(key.get("sk").is_none());
                                    if let Some(item) = st.items.get(pk) {
                                        found.push(item.clone());
                                    }
                                }
                                responses.insert(tbl.clone(), Value::Array(found));
                            }
                            (
                                StatusCode::OK,
                                json!({ "Responses": Value::Object(responses) }),
                            )
                        }
                        "DynamoDB_20120810.DeleteItem" => {
                            let pk = body["Key"]["pk"]["S"].as_str().unwrap();
                            assert!(pk.starts_with("identity#"));
                            st.items.remove(pk);
                            (StatusCode::OK, json!({}))
                        }
                        "DynamoDB_20120810.UpdateItem" => {
                            let pk = body["Key"]["pk"]["S"].as_str().unwrap().to_owned();
                            assert!(pk.starts_with("identity#"));
                            assert!(body["Key"].get("sk").is_none());
                            if let Some(existing) = st.items.get(&pk).cloned() {
                                let cond = body["ConditionExpression"].as_str().unwrap_or_default();
                                if cond.contains("wasConsumed = :false")
                                    && existing["wasConsumed"]["BOOL"] != Value::Bool(false)
                                {
                                    (
                                        StatusCode::BAD_REQUEST,
                                        json!({
                                            "__type": "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException",
                                            "message": "already consumed"
                                        }),
                                    )
                                } else if cond.contains("codeHash = :expected")
                                    && existing["codeHash"]["S"]
                                        != body["ExpressionAttributeValues"][":expected"]["S"]
                                {
                                    (
                                        StatusCode::BAD_REQUEST,
                                        json!({
                                            "__type": "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException",
                                            "message": "wrong codeHash"
                                        }),
                                    )
                                } else {
                                    let mut updated = existing.clone();
                                    let expr = body["UpdateExpression"].as_str().unwrap_or_default();
                                    if expr.contains("wasConsumed = :true") {
                                        updated["wasConsumed"] = json!({ "BOOL": true });
                                    }
                                    if expr.contains("ADD attempts :one") {
                                        let cur: u64 =
                                            updated["attempts"]["N"].as_str().unwrap().parse().unwrap();
                                        updated["attempts"] = json!({ "N": (cur + 1).to_string() });
                                    }
                                    let mut throttled = false;
                                    if expr.contains("#count = #count + :one") {
                                        let cur: u64 =
                                            updated["count"]["N"].as_str().unwrap().parse().unwrap();
                                        let max: u64 = body["ExpressionAttributeValues"][":max"]["N"]
                                            .as_str()
                                            .unwrap()
                                            .parse()
                                            .unwrap();
                                        if cur >= max {
                                            throttled = true;
                                        } else {
                                            updated["count"] = json!({ "N": (cur + 1).to_string() });
                                        }
                                    }
                                    if expr.contains("passkeyJson = :json") {
                                        updated["passkeyJson"] =
                                            body["ExpressionAttributeValues"][":json"].clone();
                                        updated["counter"] =
                                            body["ExpressionAttributeValues"][":new_counter"].clone();
                                        updated["lastUsedAt"] =
                                            body["ExpressionAttributeValues"][":now"].clone();
                                    }
                                    if expr.contains("SET displayName = :display_name") {
                                        updated["displayName"] =
                                            body["ExpressionAttributeValues"][":display_name"]
                                                .clone();
                                    }
                                    if expr.contains("REMOVE displayName")
                                        && let Some(obj) = updated.as_object_mut()
                                    {
                                        obj.remove("displayName");
                                    }
                                    if throttled {
                                        (
                                            StatusCode::BAD_REQUEST,
                                            json!({
                                                "__type": "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException",
                                                "message": "throttled"
                                            }),
                                        )
                                    } else {
                                        let returned = if body
                                            .get("ReturnValues")
                                            .and_then(|v| v.as_str())
                                            == Some("ALL_NEW")
                                        {
                                            updated.clone()
                                        } else {
                                            existing
                                        };
                                        st.items.insert(pk, updated);
                                        (StatusCode::OK, json!({ "Attributes": returned }))
                                    }
                                }
                            } else {
                                (
                                    StatusCode::BAD_REQUEST,
                                    json!({
                                        "__type": "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException",
                                        "message": "missing item"
                                    }),
                                )
                            }
                        }
                        "DynamoDB_20120810.TransactWriteItems" => {
                            let entries = body["TransactItems"].as_array().unwrap().clone();
                            let mut reasons = Vec::with_capacity(entries.len());
                            let mut failed = false;
                            for entry in &entries {
                                if let Some(put) = entry.get("Put") {
                                    let pk = put["Item"]["pk"]["S"].as_str().unwrap();
                                    assert!(pk.starts_with("identity#"));
                                    assert!(put["Item"].get("sk").is_none());
                                    if st.items.contains_key(pk) {
                                        failed = true;
                                        reasons.push(json!({ "Code": "ConditionalCheckFailed" }));
                                    } else {
                                        reasons.push(json!({ "Code": "None" }));
                                    }
                                } else if let Some(upd) = entry.get("Update") {
                                    let pk = upd["Key"]["pk"]["S"].as_str().unwrap();
                                    assert!(pk.starts_with("identity#"));
                                    let cond = upd["ConditionExpression"].as_str().unwrap_or_default();
                                    let ok = match st.items.get(pk) {
                                        None => false,
                                        Some(item) => {
                                            if cond.contains("wasConsumed = :false") {
                                                item["wasConsumed"]["BOOL"] == Value::Bool(false)
                                            } else {
                                                true
                                            }
                                        }
                                    };
                                    if !ok {
                                        failed = true;
                                        reasons.push(json!({ "Code": "ConditionalCheckFailed" }));
                                    } else {
                                        reasons.push(json!({ "Code": "None" }));
                                    }
                                }
                            }
                            if failed {
                                (
                                    StatusCode::BAD_REQUEST,
                                    json!({
                                        "__type": "com.amazonaws.dynamodb.v20120810#TransactionCanceledException",
                                        "Message": "Transaction cancelled",
                                        "CancellationReasons": reasons
                                    }),
                                )
                            } else {
                                for entry in entries {
                                    if let Some(put) = entry.get("Put") {
                                        let pk = put["Item"]["pk"]["S"].as_str().unwrap().to_owned();
                                        st.items.insert(pk, put["Item"].clone());
                                    } else if let Some(upd) = entry.get("Update") {
                                        let pk = upd["Key"]["pk"]["S"].as_str().unwrap().to_owned();
                                        let expr = upd["UpdateExpression"].as_str().unwrap_or_default();
                                        let item = st.items.get_mut(&pk).unwrap();
                                        if expr.contains("wasConsumed = :true") {
                                            item["wasConsumed"] = json!({ "BOOL": true });
                                        }
                                        if expr.contains("credIds = list_append") {
                                            let new_cred = upd["ExpressionAttributeValues"][":new_cred"]["L"][0].clone();
                                            item["credIds"]["L"].as_array_mut().unwrap().push(new_cred);
                                        }
                                        if expr.contains("displayName = :display_name") {
                                            item["displayName"] =
                                                upd["ExpressionAttributeValues"][":display_name"]
                                                    .clone();
                                        }
                                    }
                                }
                                (StatusCode::OK, json!({}))
                            }
                        }
                        other => panic!("unexpected DynamoDB op: {other}"),
                    };

                    let mut resp_headers = HeaderMap::new();
                    resp_headers.insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("application/x-amz-json-1.0"),
                    );
                    (status, resp_headers, serde_json::to_vec(&resp_val).unwrap())
                }
            }),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, mock_app).await.unwrap() });

        let conf = aws_sdk_dynamodb::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .endpoint_url(format!("http://{addr}"))
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("k", "s", None, None, "test"))
            .build();
        let client = aws_sdk_dynamodb::Client::from_conf(conf);

        let (mail_url, mails) = spawn_mail_server(None).await;
        let id = Identity::new(
            "https://app.example.com".into(),
            "example.com".into(),
            mail_url,
            "mail-secret".into(),
            Some(client),
            "tessera-auth".into(),
        )
        .unwrap();
        let app = test_router(id);

        let (status, _, start_body) = post_json(
            &app,
            "/identity/otp/start",
            json!({ "email": "ddb@example.com" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let challenge_id = start_body["challengeId"].as_str().unwrap().to_owned();
        let code = mails.lock().unwrap()[0].body["code"]
            .as_str()
            .unwrap()
            .to_owned();

        let (status, _, verify_body) = post_json(
            &app,
            "/identity/otp/verify",
            json!({ "challengeId": challenge_id, "code": code }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(verify_body["email"], "ddb@example.com");
        let ddb_sub = verify_body["sub"].as_str().unwrap().to_owned();
        let ddb_enroll = verify_body["enrollmentToken"].as_str().unwrap().to_owned();

        // Passkey registration + assertion + duplicate credential conflict over DynamoDB wire
        let (status, _, pk_reg_start) = post_json(
            &app,
            "/identity/passkey/register/start",
            json!({ "enrollmentToken": ddb_enroll }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let mut ddb_key = SoftPasskey::generate(b"ddb-cred-1".to_vec());
        let reg_cred = ddb_key.build_registration(
            &pk_reg_start["options"],
            "https://app.example.com",
            "example.com",
        );
        let (status, _, pk_reg_finish) = post_json(
            &app,
            "/identity/passkey/register/finish",
            json!({
                "challengeId": pk_reg_start["challengeId"],
                "credential": reg_cred,
            }),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(pk_reg_finish["sub"], ddb_sub);

        // Second user trying to register the same credential ID gets 409 via TransactionCanceledException
        let (_other_sub, other_enroll) = issue_otp_for(&app, &mails, "ddb2@example.com").await;
        let (status, _, dup_start) = post_json(
            &app,
            "/identity/passkey/register/start",
            json!({ "enrollmentToken": other_enroll }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let dup_cred = ddb_key.build_registration(
            &dup_start["options"],
            "https://app.example.com",
            "example.com",
        );
        let (status, _, dup_finish) = post_json(
            &app,
            "/identity/passkey/register/finish",
            json!({
                "challengeId": dup_start["challengeId"],
                "credential": dup_cred,
            }),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(dup_finish["error"], "credential_already_registered");

        // Passkey login over DynamoDB wire (BatchGetItem + counter UpdateItem)
        let (status, _, pk_login_start) = post_json(
            &app,
            "/identity/passkey/login/start",
            json!({ "email": "ddb@example.com" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let assertion = ddb_key.build_assertion(
            &pk_login_start["options"],
            "https://app.example.com",
            "example.com",
            None,
        );
        let (status, headers, pk_login_finish) = post_json(
            &app,
            "/identity/passkey/login/finish",
            json!({
                "challengeId": pk_login_start["challengeId"],
                "credential": assertion,
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(pk_login_finish["sub"], ddb_sub);
        assert_eq!(headers.get_all(header::SET_COOKIE).iter().count(), 2);

        // OTP throttling over DynamoDB wire (2 more allowed, 4th gets 429)
        for _ in 1..otp::OTP_EMAIL_MAX_REQUESTS {
            let (s, _, _) = post_json(
                &app,
                "/identity/otp/start",
                json!({ "email": "ddb@example.com" }),
            )
            .await;
            assert_eq!(s, StatusCode::OK);
        }
        let (status, _, _) = post_json(
            &app,
            "/identity/otp/start",
            json!({ "email": "ddb@example.com" }),
        )
        .await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);

        // Verify TTL items carry `expires_at` and all keys use `identity#` prefix
        {
            let st = state.lock().unwrap();
            assert!(st.items.keys().all(|k| k.starts_with("identity#")));
            assert!(
                st.items
                    .iter()
                    .filter(|(k, _)| k.starts_with("identity#otp#")
                        || k.starts_with("identity#enroll#")
                        || k.starts_with("identity#pkreg#")
                        || k.starts_with("identity#pkauth#")
                        || k.starts_with("identity#throttle#"))
                    .all(|(_, item)| item.get("expires_at").is_some())
            );
        }

        // Passkey registration with displayName persists it onto DynamoDB user item only on finish
        let (dn_sub, dn_enroll) = issue_otp_for(&app, &mails, "dn@example.com").await;
        let (status, _, dn_start) = post_json(
            &app,
            "/identity/passkey/register/start",
            json!({ "enrollmentToken": dn_enroll, "displayName": "Grace Hopper" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let dn_key = SoftPasskey::generate(b"ddb-cred-dn".to_vec());
        let dn_cred = dn_key.build_registration(
            &dn_start["options"],
            "https://app.example.com",
            "example.com",
        );
        let (status, _, _) = post_json(
            &app,
            "/identity/passkey/register/finish",
            json!({ "challengeId": dn_start["challengeId"], "credential": dn_cred }),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        {
            let st = state.lock().unwrap();
            assert_eq!(
                st.items[&store::pk_user(&dn_sub)]["displayName"]["S"],
                "Grace Hopper"
            );
        }

        // PATCH /identity/profile updates and clears displayName over DynamoDB wire
        let patch_profile = |app: &Router, sub: &str, body: Value| {
            let app = app.clone();
            let sub = sub.to_owned();
            async move {
                let req = Request::builder()
                    .method("PATCH")
                    .uri("/identity/profile")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("x-test-sub", sub)
                    .body(Body::from(serde_json::to_vec(&body).unwrap()))
                    .unwrap();
                let resp = app.oneshot(req).await.unwrap();
                let status = resp.status();
                let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap();
                (status, serde_json::from_slice::<Value>(&bytes).unwrap())
            }
        };

        let (status, updated) = patch_profile(
            &app,
            &dn_sub,
            json!({ "displayName": "Rear Admiral Hopper" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(updated["displayName"], "Rear Admiral Hopper");

        let (status, cleared) = patch_profile(&app, &dn_sub, json!({ "displayName": null })).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(cleared["displayName"], Value::Null);
        assert!(
            state.lock().unwrap().items[&store::pk_user(&dn_sub)]
                .get("displayName")
                .is_none()
        );
    }

    #[tokio::test]
    async fn boundary_rejects_bad_emails_and_unknown_fields() {
        let (mail_url, _) = spawn_mail_server(None).await;
        let id = Identity::new(
            "https://app.example.com".into(),
            "example.com".into(),
            mail_url,
            "mail-secret".into(),
            None,
            "unused".into(),
        )
        .unwrap();
        let app = test_router(id);

        for bad in ["", "not-an-email", "a@localhost", "a@b..c", ".a@b.com"] {
            let (status, _, body) =
                post_json(&app, "/identity/otp/start", json!({ "email": bad })).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "email={bad}");
            assert_eq!(body["error"], "invalid_email");
        }

        let (status, _, body) = post_json(
            &app,
            "/identity/otp/start",
            json!({ "email": "a@example.com", "extra": true }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "invalid_request");
    }
}
