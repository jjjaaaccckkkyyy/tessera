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
}
