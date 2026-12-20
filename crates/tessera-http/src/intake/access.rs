use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::Response;
use serde_json::json;
use tessera_auth::{Auth, www_authenticate_header};
use tessera_core::envelope::Envelope;
use tessera_core::outlet::DEFAULT_OUTLET_SERVICE;
use tessera_transport::Streams;

use super::closing;
use super::ownership::Owners;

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

pub struct Access {
    auth: Box<Auth>,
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
            auth: Box::new(auth),
            registry: Some(Registry {
                owners: Owners::Dynamo { db, table },
                streams,
            }),
        }
    }

    pub fn memory(auth: Auth, streams: Streams) -> Self {
        Self {
            auth: Box::new(auth),
            registry: Some(Registry {
                owners: Owners::Memory(Default::default()),
                streams,
            }),
        }
    }

    /// For isolated Inlet fixtures with a private in-process reply sink.
    pub fn harness(auth: Auth) -> Self {
        Self {
            auth: Box::new(auth),
            registry: None,
        }
    }

    pub(super) fn router(&self) -> axum::Router {
        self.auth.router()
    }

    fn www_authenticate(&self) -> HeaderValue {
        let origin = self.auth.origin().trim_end_matches('/');
        www_authenticate_header(&format!("{origin}/.well-known/oauth-protected-resource"))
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
        let principal = self
            .auth
            .authenticate(headers)
            .await
            .ok_or_else(unauthorized)?;
        if !principal.has_scope(scope) {
            log::debug!(
                subject:% = principal.sub,
                client_id:% = principal.client_id,
                required_scope = scope;
                "intake scope denied"
            );
            return Err(forbidden().into());
        }
        log::debug!(
            subject:% = principal.sub,
            client_id:% = principal.client_id,
            scope;
            "intake authorized"
        );
        Ok(Caller {
            actor: principal.has_scope("actor"),
            name: principal.client_id,
            subject: principal.sub,
            expires: principal.exp,
        })
    }

    /// Verifies caller ownership for every outlet service and resolves or
    /// provisions the SSE outlet stream when `outlet.service == "sse"`.
    pub(super) async fn admit(
        &self,
        caller: &Caller,
        envelope: &mut Envelope,
    ) -> Result<Option<String>, Box<Response>> {
        let Some(registry) = &self.registry else {
            return Ok(envelope.outlet().outlet_id().map(str::to_owned));
        };
        let agent = envelope.agent_id().to_owned();
        let message_id = envelope.message_id().to_owned();
        let outlet_service = envelope.outlet_service().to_owned();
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

        if outlet_service != DEFAULT_OUTLET_SERVICE {
            if !registry
                .owners
                .bind_message(subject, client, &agent, &message_id)
                .await
                .map_err(unavailable)?
            {
                log::debug!(
                    subject:% = subject,
                    client_id:% = client,
                    agent_id:% = agent,
                    message_id:% = message_id,
                    outlet_service:% = outlet_service;
                    "intake message ownership conflict"
                );
                return Err(forbidden().into());
            }
            log::debug!(
                subject:% = subject,
                client_id:% = client,
                agent_id:% = agent,
                message_id:% = message_id,
                outlet_service:% = outlet_service,
                outlet_mode = "service";
                "intake outlet admitted"
            );
            return Ok(None);
        }

        if let Some(explicit_id) = envelope.outlet().outlet_id().map(str::to_owned) {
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
                log::debug!(
                    subject:% = subject,
                    client_id:% = client,
                    agent_id:% = agent,
                    message_id:% = message_id,
                    outlet_service:% = outlet_service,
                    outlet_id:% = explicit_id;
                    "intake explicit outlet denied"
                );
                return Err(forbidden().into());
            }
            log::debug!(
                subject:% = subject,
                client_id:% = client,
                agent_id:% = agent,
                message_id:% = message_id,
                outlet_service:% = outlet_service,
                outlet_id:% = explicit_id,
                outlet_mode = "explicit";
                "intake outlet admitted"
            );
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
            log::debug!(
                subject:% = subject,
                client_id:% = client,
                agent_id:% = agent,
                message_id:% = message_id,
                outlet_service:% = outlet_service;
                "intake message ownership conflict"
            );
            return Err(forbidden().into());
        }
        let outlet_id = registry
            .streams
            .ensure_for_message(&agent, subject, client, &message_id)
            .await
            .map_err(unavailable)?;
        envelope.set_sse_outlet_id(outlet_id.clone());
        log::debug!(
            subject:% = subject,
            client_id:% = client,
            agent_id:% = agent,
            message_id:% = message_id,
            outlet_service:% = outlet_service,
            outlet_id:% = outlet_id,
            outlet_mode = "auto";
            "intake outlet admitted"
        );
        Ok(Some(outlet_id))
    }
}

pub(super) fn forbidden() -> Response {
    closing(StatusCode::FORBIDDEN, json!({"error":"forbidden"}))
}

pub(super) fn unavailable(error: anyhow::Error) -> Response {
    log::warn!(error:%; "ownership store unavailable");
    closing(
        StatusCode::SERVICE_UNAVAILABLE,
        json!({"error":"inlet unreachable"}),
    )
}
