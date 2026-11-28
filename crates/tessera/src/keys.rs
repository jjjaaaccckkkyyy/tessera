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

    /// The Settled-mark: present while a settled push refuses steering.
    pub fn settled(&self, message_id: &str) -> String {
        format!("{}push:settled:{message_id}", self.prefix)
    }

    /// The per-message steering list, in append order.
    pub fn steering(&self, message_id: &str) -> String {
        format!("{}steering:{message_id}", self.prefix)
    }

    /// The per-agent Task registry index (a set of messageIds).
    pub fn task_index(&self, agent_id: &str) -> String {
        format!("{}task:{agent_id}", self.prefix)
    }

    pub fn task_entry(&self, agent_id: &str, message_id: &str) -> String {
        format!("{}task:{agent_id}:{message_id}", self.prefix)
    }

    pub fn task_settling(&self, message_id: &str) -> String {
        format!("{}task:settling:{message_id}", self.prefix)
    }

    /// The done tombstone: `accomplished`, `expired`, or `failed`.
    pub fn task_done(&self, message_id: &str) -> String {
        format!("{}task:done:{message_id}", self.prefix)
    }
    /// The per-message usage hash the ledger accrues billed model steps in.
    pub fn usage(&self, message_id: &str) -> String {
        format!("{}usage:{message_id}", self.prefix)
    }

    /// Server-owned Agent context: one JSON `{summary, messages[]}` value
    /// per agent + interface, with a 30-day idle TTL refreshed on write.
    pub fn context(&self, agent_id: &str, interface_id: &str) -> String {
        format!("{}context:{agent_id}:{interface_id}", self.prefix)
    }
}
