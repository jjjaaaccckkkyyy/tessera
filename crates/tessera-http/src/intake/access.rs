use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::Response;
use serde_json::json;
use subtle::ConstantTimeEq;
use tessera_auth::{Auth, www_authenticate_header};
use tessera_core::envelope::Envelope;
use tessera_transport::Streams;

use super::ownership::Owners;
use super::{closing, schema_error};

pub(super) struct Caller {
    pub name: String,
    pub subject: String,
    pub actor: bool,
    pub expires: u64,
}

pub(super) struct Registry {
    pub owners: Owners,
    pub streams: Streams,
}

enum Credential {
    OAuth(Box<Auth>),
    Loopback(String),
}

pub struct Access {
    credential: Credential,
    pub(super) registry: Option<Registry>,
}

impl Access {
    pub fn dynamodb(
        auth: Auth,
        db: aws_sdk_dynamodb::Client,
        table: String,
        streams: Streams,
    ) -> Self {
        Self {
            credential: Credential::OAuth(Box::new(auth)),
            registry: Some(Registry {
                owners: Owners::Dynamo { db, table },
                streams,
            }),
        }
    }

    pub fn memory(auth: Auth, streams: Streams) -> Self {
        Self {
            credential: Credential::OAuth(Box::new(auth)),
            registry: Some(Registry {
                owners: Owners::Memory(Default::default()),
                streams,
            }),
        }
    }

    pub fn loopback(token: String) -> Self {
        Self {
            credential: Credential::Loopback(token),
            registry: None,
        }
    }

    /// For isolated Inlet fixtures with a private in-process reply sink.
    pub fn harness(auth: Auth) -> Self {
        Self {
            credential: Credential::OAuth(Box::new(auth)),
            registry: None,
        }
    }

    pub(super) fn router(&self) -> axum::Router {
        match &self.credential {
            Credential::OAuth(auth) => auth.router(),
            Credential::Loopback(_) => axum::Router::new(),
        }
    }

    fn www_authenticate(&self) -> HeaderValue {
        match &self.credential {
            Credential::OAuth(auth) => {
                let origin = auth.origin().trim_end_matches('/');
                www_authenticate_header(&format!("{origin}/.well-known/oauth-protected-resource"))
            }
            Credential::Loopback(_) => HeaderValue::from_static("Bearer"),
        }
    }

    pub(super) async fn authorize(
        &self,
        headers: &HeaderMap,
        scope: &str,
    ) -> Result<Caller, Box<Response>> {
        let unauthorized = || {
            let mut response = closing(StatusCode::UNAUTHORIZED, json!({"error":"unauthorized"}));
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, self.www_authenticate());
            response
        };
        match &self.credential {
            Credential::OAuth(auth) => {
                let principal = auth.authenticate(headers).await.ok_or_else(unauthorized)?;
                if !principal.has_scope(scope) {
                    return Err(forbidden().into());
                }
                Ok(Caller {
                    actor: principal.has_scope("actor"),
                    name: principal.client_id,
                    subject: principal.sub,
                    expires: principal.exp,
                })
            }
            Credential::Loopback(token) => {
                let mut values = headers.get_all(header::AUTHORIZATION).iter();
                let supplied = values
                    .next()
                    .and_then(|v| v.as_bytes().strip_prefix(b"Bearer "));
                if values.next().is_some()
                    || !supplied.is_some_and(|v| bool::from(v.ct_eq(token.as_bytes())))
                {
                    return Err(unauthorized().into());
                }
                Ok(Caller {
                    name: "simulate".into(),
                    subject: "simulate".into(),
                    actor: true,
                    expires: u64::MAX,
                })
            }
        }
    }

    /// Verifies caller ownership and resolves the SSE outlet for `envelope`.
    ///
    /// When the caller omits `outletId` on a registry-backed server, Intake
    /// idempotently provisions a default SSE outlet bound to
    /// `(subject, client, agent, messageId)` and stamps `outletId` onto
    /// `envelope` before SQS enqueueing.
    pub(super) async fn admit(
        &self,
        caller: &Caller,
        envelope: &mut Envelope,
    ) -> Result<Option<String>, Box<Response>> {
        let Some(registry) = &self.registry else {
            return Ok(envelope.outlet_id().map(str::to_owned));
        };
        if envelope.reply_to().is_some() {
            return Err(
                schema_error("replyTo: register an outlet and supply outletId instead").into(),
            );
        }
        let agent = envelope.agent_id().to_owned();
        let message_id = envelope.message_id().to_owned();
        let subject = &caller.subject;
        let client = &caller.name;

        if !registry
            .owners
            .owns_agent(subject, client, &agent)
            .await
            .map_err(unavailable)?
        {
            return Err(forbidden().into());
        }

        if let Some(explicit_id) = envelope.outlet_id().map(str::to_owned) {
            if !registry
                .streams
                .authorized(&explicit_id, &agent, subject, client)
                .await
                .map_err(unavailable)?
                || !registry
                    .owners
                    .bind_message(subject, client, &agent, &message_id)
                    .await
                    .map_err(unavailable)?
            {
                return Err(forbidden().into());
            }
            return Ok(Some(explicit_id));
        }

        // Bind message ownership BEFORE provisioning the default SSE outlet so
        // cross-owner messageId collisions fail closed without touching Redis.
        if !registry
            .owners
            .bind_message(subject, client, &agent, &message_id)
            .await
            .map_err(unavailable)?
        {
            return Err(forbidden().into());
        }
        let outlet_id = registry
            .streams
            .ensure_for_message(&agent, subject, client, &message_id)
            .await
            .map_err(unavailable)?;
        envelope.set_outlet_id(outlet_id.clone());
        Ok(Some(outlet_id))
    }
}

pub(super) fn forbidden() -> Response {
    closing(StatusCode::FORBIDDEN, json!({"error":"forbidden"}))
}

pub(super) fn unavailable(error: anyhow::Error) -> Response {
    tracing::warn!(%error, "ownership store unavailable");
    closing(
        StatusCode::SERVICE_UNAVAILABLE,
        json!({"error":"inlet unreachable"}),
    )
}
