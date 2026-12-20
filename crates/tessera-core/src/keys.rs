//! Redis key layout. Every key Tessera writes is built here so the prefix
//! (`tessera:` in production, a per-run prefix in tests) is applied once.

pub const DEFAULT_KEY_PREFIX: &str = "tessera:";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Keys {
    prefix: String,
}

impl Default for Keys {
    fn default() -> Self {
        Self::with_prefix(DEFAULT_KEY_PREFIX)
    }
}

impl Keys {
    pub fn with_prefix(prefix: &str) -> Self {
        Self {
            prefix: prefix.to_owned(),
        }
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// The intake seen-mark: `claim:<token>` while a push is in flight, `1`
    /// once the envelope is on the queue.
    pub fn seen(&self, message_id: &str) -> String {
        format!("{}intake:seen:{message_id}", self.prefix)
    }

    /// One generation record per push: usage counters, pending steering,
    /// and settle status share one hash, refreshed under the seen TTL.
    pub fn generation_record(&self, message_id: &str) -> String {
        format!("{}gen:{message_id}", self.prefix)
    }
    /// The per-agent Task registry index (a set of messageIds).
    pub fn task_index(&self, agent_id: &str) -> String {
        format!("{}task:{agent_id}", self.prefix)
    }

    pub fn task_entry(&self, agent_id: &str, message_id: &str) -> String {
        format!("{}task:{agent_id}:{message_id}", self.prefix)
    }

    /// Server-owned Agent context: one epoch-isolated item group per
    /// `agentId` + `sessionId`, with a 30-day idle TTL refreshed on write.
    pub fn context(&self, agent_id: &str, session_id: &str) -> String {
        format!("{}context:{agent_id}:{session_id}", self.prefix)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn context_keys_scope_by_agent_and_session() {
        let keys = Keys::default();
        assert_eq!(
            keys.context("agent-1", "default"),
            "tessera:context:agent-1:default"
        );
        assert_eq!(
            keys.context("agent-1", "sess-2"),
            "tessera:context:agent-1:sess-2"
        );

        let prefixed = Keys::with_prefix("test-run:");
        assert_eq!(
            prefixed.context("agent-1", "sess-2"),
            "test-run:context:agent-1:sess-2"
        );
    }
}
