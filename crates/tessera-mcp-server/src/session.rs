//! Owner-bound MCP Streamable HTTP session registry and resumable SSE buffer.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use serde_json::Value;
use tokio::sync::broadcast;

const MAX_REPLAY_BUFFER: usize = 256;

#[derive(Clone, Debug)]
pub struct SessionFrame {
    pub seq: u64,
    pub payload: Value,
}

pub struct McpSession {
    pub id: String,
    pub subject: String,
    pub client_id: String,
    pub protocol_version: String,
    pub outlets: Mutex<Vec<(String, String)>>,
    replay: Mutex<VecDeque<SessionFrame>>,
    next_seq: Mutex<u64>,
    tx: broadcast::Sender<SessionFrame>,
}

impl McpSession {
    pub fn record_outlet(&self, agent_id: String, outlet_id: String) {
        let mut guard = self.outlets.lock().expect("session outlets lock");
        if !guard.iter().any(|(_, oid)| oid == &outlet_id) {
            log::debug!(
                subject:% = self.subject,
                client_id:% = self.client_id,
                agent_id:% = agent_id,
                outlet_id:% = outlet_id;
                "mcp session outlet bound"
            );
            guard.push((agent_id, outlet_id));
        }
    }

    pub fn list_outlets(&self) -> Vec<(String, String)> {
        self.outlets.lock().expect("session outlets lock").clone()
    }

    pub fn emit(&self, payload: Value) -> SessionFrame {
        let seq = {
            let mut n = self.next_seq.lock().expect("session seq lock");
            *n += 1;
            *n
        };
        let frame = SessionFrame { seq, payload };
        {
            let mut buf = self.replay.lock().expect("session replay lock");
            if buf.len() >= MAX_REPLAY_BUFFER {
                buf.pop_front();
            }
            buf.push_back(frame.clone());
        }
        let _ = self.tx.send(frame.clone());
        frame
    }

    pub fn replay_after(&self, after_seq: u64) -> Vec<SessionFrame> {
        let buf = self.replay.lock().expect("session replay lock");
        buf.iter().filter(|f| f.seq > after_seq).cloned().collect()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<SessionFrame> {
        self.tx.subscribe()
    }
}

#[derive(Clone, Default)]
pub struct SessionRegistry {
    sessions: Arc<Mutex<HashMap<String, Arc<McpSession>>>>,
}

impl SessionRegistry {
    pub fn create(
        &self,
        subject: &str,
        client_id: &str,
        protocol_version: &str,
    ) -> Arc<McpSession> {
        let id = uuid::Uuid::new_v4().to_string();
        let (tx, _) = broadcast::channel(MAX_REPLAY_BUFFER);
        let session = Arc::new(McpSession {
            id: id.clone(),
            subject: subject.to_owned(),
            client_id: client_id.to_owned(),
            protocol_version: protocol_version.to_owned(),
            outlets: Mutex::new(Vec::new()),
            replay: Mutex::new(VecDeque::new()),
            next_seq: Mutex::new(0),
            tx,
        });
        self.sessions
            .lock()
            .expect("session registry lock")
            .insert(id, Arc::clone(&session));
        log::debug!(subject, client_id, protocol_version; "mcp session created");
        session
    }

    /// Looks up a session only if owned by `(subject, client_id)`.
    /// Returns `Ok(Some(session))` if owned, `Err(SessionForbidden)` if owned by someone else,
    /// or `Ok(None)` if not found.
    pub fn get_owned(
        &self,
        id: &str,
        subject: &str,
        client_id: &str,
    ) -> Result<Option<Arc<McpSession>>, SessionForbidden> {
        let guard = self.sessions.lock().expect("session registry lock");
        let Some(session) = guard.get(id) else {
            return Ok(None);
        };
        if session.subject == subject && session.client_id == client_id {
            Ok(Some(Arc::clone(session)))
        } else {
            log::debug!(subject, client_id; "mcp session access denied");
            Err(SessionForbidden)
        }
    }

    pub fn remove_owned(
        &self,
        id: &str,
        subject: &str,
        client_id: &str,
    ) -> Result<bool, SessionForbidden> {
        let mut guard = self.sessions.lock().expect("session registry lock");
        let Some(session) = guard.get(id) else {
            return Ok(false);
        };
        if session.subject != subject || session.client_id != client_id {
            log::debug!(subject, client_id; "mcp session removal denied");
            return Err(SessionForbidden);
        }
        guard.remove(id);
        log::debug!(subject, client_id; "mcp session removed");
        Ok(true)
    }
}

/// Returned when a caller references a session owned by another principal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SessionForbidden;

impl std::fmt::Display for SessionForbidden {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("session belongs to another principal")
    }
}

impl std::error::Error for SessionForbidden {}
