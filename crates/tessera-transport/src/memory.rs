use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use serde_json::Value;
use tokio::sync::broadcast;

use crate::{
    Config, Event, EventKind, LiveSignal, LiveSubscription, StreamId, TransportError, new_outlet_id,
};

const BROADCAST_CAPACITY: usize = 512;

#[derive(Clone)]
pub(crate) struct MemoryDeltaPublisher {
    backend: MemoryBackend,
    id: String,
}

impl MemoryDeltaPublisher {
    pub(crate) fn publish_delta(&self, signal: LiveSignal) -> anyhow::Result<()> {
        let guard = self
            .backend
            .state
            .lock()
            .expect("memory stream lock poisoned");
        if let Some(tx) = guard.channels.get(&self.id) {
            let _ = tx.send(signal);
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct MemoryBackend {
    state: Arc<Mutex<MemoryState>>,
    now_ms: Arc<dyn Fn() -> u64 + Send + Sync>,
}

#[derive(Default)]
struct MemoryState {
    registrations: HashMap<String, Registration>,
    streams: HashMap<String, StreamData>,
    message_outlets: HashMap<String, (String, u64)>,
    agent_outlets: HashMap<String, (String, u64)>,
    channels: HashMap<String, broadcast::Sender<LiveSignal>>,
}

#[allow(clippy::too_many_arguments)]
fn ensure_bound(
    registrations: &mut HashMap<String, Registration>,
    bindings: &mut HashMap<String, (String, u64)>,
    binding_hash: &str,
    agent_id: &str,
    sub: &str,
    client_id: &str,
    now: u64,
    ttl_ms: u64,
) -> String {
    if let Some((existing_id, binding_exp)) = bindings.get(binding_hash).cloned()
        && binding_exp > now
        && let Some(reg) = registrations.get_mut(&existing_id)
        && reg.expires_at_ms > now
        && reg.agent_id == agent_id
        && reg.sub == sub
        && reg.client_id == client_id
    {
        let new_exp = now.saturating_add(ttl_ms);
        reg.expires_at_ms = new_exp;
        bindings.insert(binding_hash.to_owned(), (existing_id.clone(), new_exp));
        return existing_id;
    }

    let id = loop {
        let candidate = new_outlet_id();
        if !registrations.contains_key(&candidate) {
            break candidate;
        }
    };
    let expires_at_ms = now.saturating_add(ttl_ms);
    registrations.insert(
        id.clone(),
        Registration {
            agent_id: agent_id.to_owned(),
            sub: sub.to_owned(),
            client_id: client_id.to_owned(),
            expires_at_ms,
        },
    );
    bindings.insert(binding_hash.to_owned(), (id.clone(), expires_at_ms));
    id
}

struct Registration {
    agent_id: String,
    sub: String,
    client_id: String,
    expires_at_ms: u64,
}

#[derive(Default)]
struct StreamData {
    last_id: Option<StreamId>,
    events: VecDeque<StoredEvent>,
    expires_at_ms: u64,
    replies: HashMap<String, (String, u64)>,
}

struct StoredEvent {
    stream_id: StreamId,
    id: String,
    kind: EventKind,
    payload: Value,
}

impl MemoryBackend {
    pub(crate) fn new(now_ms: Arc<dyn Fn() -> u64 + Send + Sync>) -> Self {
        Self {
            state: Arc::new(Mutex::new(MemoryState::default())),
            now_ms,
        }
    }

    fn channel_for(state: &mut MemoryState, id: &str) -> broadcast::Sender<LiveSignal> {
        state
            .channels
            .entry(id.to_owned())
            .or_insert_with(|| broadcast::channel(BROADCAST_CAPACITY).0)
            .clone()
    }

    pub(crate) fn register(
        &self,
        agent_id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
    ) -> anyhow::Result<String> {
        let now = (self.now_ms)();
        let mut guard = self.state.lock().expect("memory stream lock poisoned");
        let id = loop {
            let candidate = new_outlet_id();
            if !guard.registrations.contains_key(&candidate) {
                break candidate;
            }
        };
        guard.registrations.insert(
            id.clone(),
            Registration {
                agent_id: agent_id.to_owned(),
                sub: sub.to_owned(),
                client_id: client_id.to_owned(),
                expires_at_ms: now.saturating_add(config.registration_ttl_ms),
            },
        );
        Ok(id)
    }

    pub(crate) fn ensure_for_agent(
        &self,
        binding_hash: &str,
        agent_id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
    ) -> anyhow::Result<String> {
        let now = (self.now_ms)();
        let mut guard = self.state.lock().expect("memory stream lock poisoned");
        let state = &mut *guard;
        Ok(ensure_bound(
            &mut state.registrations,
            &mut state.agent_outlets,
            binding_hash,
            agent_id,
            sub,
            client_id,
            now,
            config.registration_ttl_ms,
        ))
    }

    pub(crate) fn ensure_for_generation(
        &self,
        binding_hash: &str,
        agent_id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
    ) -> anyhow::Result<String> {
        let now = (self.now_ms)();
        let mut guard = self.state.lock().expect("memory stream lock poisoned");
        let state = &mut *guard;
        Ok(ensure_bound(
            &mut state.registrations,
            &mut state.message_outlets,
            binding_hash,
            agent_id,
            sub,
            client_id,
            now,
            config.registration_ttl_ms,
        ))
    }

    pub(crate) fn authorized(
        &self,
        id: &str,
        agent_id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
    ) -> anyhow::Result<bool> {
        let now = (self.now_ms)();
        let mut guard = self.state.lock().expect("memory stream lock poisoned");
        let Some(reg) = guard.registrations.get_mut(id) else {
            return Ok(false);
        };
        if reg.expires_at_ms <= now {
            guard.registrations.remove(id);
            return Ok(false);
        }
        if reg.agent_id == agent_id && reg.sub == sub && reg.client_id == client_id {
            reg.expires_at_ms = now.saturating_add(config.registration_ttl_ms);
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) fn agent(
        &self,
        id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
    ) -> anyhow::Result<Option<String>> {
        let now = (self.now_ms)();
        let mut guard = self.state.lock().expect("memory stream lock poisoned");
        let Some(reg) = guard.registrations.get_mut(id) else {
            return Ok(None);
        };
        if reg.expires_at_ms <= now {
            guard.registrations.remove(id);
            return Ok(None);
        }
        if reg.sub == sub && reg.client_id == client_id {
            reg.expires_at_ms = now.saturating_add(config.registration_ttl_ms);
            return Ok(Some(reg.agent_id.clone()));
        }
        Ok(None)
    }

    pub(crate) fn registered_agent(&self, id: &str) -> anyhow::Result<Option<String>> {
        let now = (self.now_ms)();
        let mut guard = self.state.lock().expect("memory stream lock poisoned");
        let Some(reg) = guard.registrations.get(id) else {
            return Ok(None);
        };
        if reg.expires_at_ms <= now {
            guard.registrations.remove(id);
            return Ok(None);
        }
        Ok(Some(reg.agent_id.clone()))
    }

    pub(crate) fn delta_publisher(&self, id: &str) -> MemoryDeltaPublisher {
        MemoryDeltaPublisher {
            backend: self.clone(),
            id: id.to_owned(),
        }
    }

    pub(crate) fn publish_delta(
        &self,
        id: &str,
        agent_id: &str,
        signal: LiveSignal,
        config: Config,
    ) -> anyhow::Result<()> {
        let now = (self.now_ms)();
        let mut guard = self.state.lock().expect("memory stream lock poisoned");
        let Some(reg) = guard.registrations.get_mut(id) else {
            return Err(TransportError::StreamNotFound.into());
        };
        if reg.expires_at_ms <= now {
            guard.registrations.remove(id);
            return Err(TransportError::StreamNotFound.into());
        }
        if reg.agent_id != agent_id {
            return Err(TransportError::AgentMismatch.into());
        }
        reg.expires_at_ms = now.saturating_add(config.registration_ttl_ms);
        if let Some(tx) = guard.channels.get(id) {
            let _ = tx.send(signal);
        }
        Ok(())
    }

    pub(crate) fn subscribe(&self, id: &str) -> LiveSubscription {
        let mut guard = self.state.lock().expect("memory stream lock poisoned");
        let tx = Self::channel_for(&mut guard, id);
        LiveSubscription::memory(tx.subscribe())
    }

    pub(crate) fn publish(
        &self,
        id: &str,
        agent_id: &str,
        generation_id: &str,
        kind: EventKind,
        payload: &Value,
        config: Config,
    ) -> anyhow::Result<String> {
        let now = (self.now_ms)();
        let mut guard = self.state.lock().expect("memory stream lock poisoned");

        let reg_valid = match guard.registrations.get(id) {
            Some(reg) if reg.expires_at_ms > now => {
                if reg.agent_id != agent_id {
                    return Err(TransportError::AgentMismatch.into());
                }
                true
            }
            Some(_) => {
                guard.registrations.remove(id);
                false
            }
            None => false,
        };
        if !reg_valid {
            return Err(TransportError::StreamNotFound.into());
        }

        let state = &mut *guard;
        let stream = state.streams.entry(id.to_owned()).or_default();
        if stream.expires_at_ms > 0 && stream.expires_at_ms <= now {
            stream.events.clear();
            stream.expires_at_ms = 0;
        }

        if let Some((existing_id, exp)) = stream.replies.get(generation_id).cloned() {
            if exp > now {
                if kind == EventKind::Reply {
                    let new_reply_exp = now.saturating_add(config.reply_ttl_ms());
                    stream.replies.insert(
                        generation_id.to_owned(),
                        (existing_id.clone(), new_reply_exp),
                    );
                    if !stream.events.is_empty() {
                        stream.expires_at_ms = now.saturating_add(config.event_retention_ms);
                    }
                    if let Some(reg) = state.registrations.get_mut(id) {
                        reg.expires_at_ms = now.saturating_add(config.registration_ttl_ms);
                    }
                    return Ok(existing_id);
                }
                return Err(TransportError::ReplyAlreadyPublished.into());
            }
            stream.replies.remove(generation_id);
        }

        let cutoff = StreamId {
            ms: now.saturating_sub(config.event_retention_ms),
            seq: 0,
        };
        while let Some(front) = stream.events.front() {
            if front.stream_id < cutoff {
                stream.events.pop_front();
            } else {
                break;
            }
        }

        let stream_id = match stream.last_id {
            Some(prev) if prev.ms >= now => StreamId {
                ms: prev.ms,
                seq: prev.seq.saturating_add(1),
            },
            _ => StreamId {
                ms: now.max(1),
                seq: 0,
            },
        };
        stream.last_id = Some(stream_id);

        let event_id = stream_id.to_string();
        stream.events.push_back(StoredEvent {
            stream_id,
            id: event_id.clone(),
            kind,
            payload: payload.clone(),
        });

        if kind == EventKind::Reply {
            stream.replies.insert(
                generation_id.to_owned(),
                (event_id.clone(), now.saturating_add(config.reply_ttl_ms())),
            );
        }
        stream.expires_at_ms = now.saturating_add(config.event_retention_ms);
        if let Some(reg) = state.registrations.get_mut(id) {
            reg.expires_at_ms = now.saturating_add(config.registration_ttl_ms);
        }
        if let Some(tx) = state.channels.get(id) {
            let _ = tx.send(LiveSignal::DurableWake {
                id: event_id.clone(),
                kind: kind.as_str().to_owned(),
            });
        }

        Ok(event_id)
    }

    pub(crate) fn read(
        &self,
        id: &str,
        after: StreamId,
        config: Config,
    ) -> anyhow::Result<Vec<Event>> {
        let now = (self.now_ms)();
        let guard = self.state.lock().expect("memory stream lock poisoned");
        let Some(stream) = guard.streams.get(id) else {
            return Ok(Vec::new());
        };
        if stream.expires_at_ms <= now {
            return Ok(Vec::new());
        }
        let cutoff = StreamId {
            ms: now.saturating_sub(config.event_retention_ms),
            seq: 0,
        };
        let events = stream
            .events
            .iter()
            .filter(|e| e.stream_id >= cutoff && e.stream_id > after)
            .take(config.read_limit)
            .map(|e| Event {
                id: e.id.clone(),
                kind: e.kind.as_str().to_owned(),
                payload: e.payload.clone(),
            })
            .collect();
        Ok(events)
    }
}
