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
    pub fn seen(&self, generation_id: &str) -> String {
        format!("{}intake:seen:{generation_id}", self.prefix)
    }

    /// One generation record per push: usage counters, pending steering,
    /// and settle status share one hash, refreshed under the seen TTL.
    pub fn generation_record(&self, generation_id: &str) -> String {
        format!("{}gen:{generation_id}", self.prefix)
    }
    /// The per-agent Task registry index (a set of generationIds).
    pub fn task_index(&self, agent_id: &str) -> String {
        format!("{}task:{agent_id}", self.prefix)
    }

    pub fn task_entry(&self, agent_id: &str, generation_id: &str) -> String {
        format!("{}task:{agent_id}:{generation_id}", self.prefix)
    }

    /// Server-owned Agent context: one epoch-isolated item group per
    /// `agentId` + `sessionId`, with a 30-day idle TTL refreshed on write.
    pub fn context(&self, agent_id: &str, session_id: &str) -> String {
        format!("{}context:{agent_id}:{session_id}", self.prefix)
    }

    /// Durable per-Bot Agent prompt partition key in the shared context table
    /// (no TTL; sort key is `"BOT#{bot_id}"`).
    pub fn agent_prompt(&self, owner_id: &str) -> String {
        format!("{}agent-prompt:{owner_id}", self.prefix)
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

    #[test]
    fn generation_scoped_keys_format_with_prefix() {
        let keys = Keys::with_prefix("run:");
        assert_eq!(keys.seen("gen-1"), "run:intake:seen:gen-1");
        assert_eq!(keys.generation_record("gen-1"), "run:gen:gen-1");
        assert_eq!(keys.task_index("agent-1"), "run:task:agent-1");
        assert_eq!(
            keys.task_entry("agent-1", "gen-1"),
            "run:task:agent-1:gen-1"
        );
        assert_eq!(keys.agent_prompt("owner-1"), "run:agent-prompt:owner-1");
        assert_eq!(
            Keys::default().agent_prompt("owner-1"),
            "tessera:agent-prompt:owner-1"
        );
    }
}
