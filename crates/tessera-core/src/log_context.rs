//! Async-scoped structured log correlation fields backed by `tokio::task_local!`.

use std::future::Future;

tokio::task_local! {
    static CURRENT: LogContext;
}

/// Key-value fields propagated across `.await` points and explicitly spawned
/// Tokio tasks so `log` records inherit request/message correlation without
/// `tracing` spans.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LogContext {
    fields: Vec<(&'static str, String)>,
}

impl LogContext {
    pub fn new() -> Self {
        Self::default()
    }

    /// Snapshot the active task's context, or an empty context outside a scope.
    pub fn current() -> Self {
        CURRENT.try_with(Clone::clone).unwrap_or_default()
    }

    /// Return a copy with `key` set to `value`, replacing any earlier binding
    /// for the same key.
    pub fn with(mut self, key: &'static str, value: impl Into<String>) -> Self {
        let value = value.into();
        if let Some(existing) = self.fields.iter_mut().find(|(k, _)| *k == key) {
            existing.1 = value;
        } else {
            self.fields.push((key, value));
        }
        self
    }

    /// Merge multiple fields onto this context.
    pub fn extend<I>(mut self, fields: I) -> Self
    where
        I: IntoIterator<Item = (&'static str, String)>,
    {
        for (key, value) in fields {
            self = self.with(key, value);
        }
        self
    }

    pub fn fields(&self) -> &[(&'static str, String)] {
        &self.fields
    }
}

/// Snapshot the active task's correlation fields for log formatting.
pub fn current_fields() -> Vec<(&'static str, String)> {
    CURRENT
        .try_with(|ctx| ctx.fields.clone())
        .unwrap_or_default()
}

/// Run `fut` with `ctx` bound as its task-local log context.
// Returning TaskLocalFuture directly instead of wrapping in `async fn` avoids
// storing `fut` twice in debug generator state machines across nested scopes.
pub fn scope<F: Future>(ctx: LogContext, fut: F) -> impl Future<Output = F::Output> {
    CURRENT.scope(ctx, fut)
}

/// Run `fut` with `fields` merged onto the active task's log context.
pub fn with_fields<I, F>(fields: I, fut: F) -> impl Future<Output = F::Output>
where
    I: IntoIterator<Item = (&'static str, String)>,
    F: Future,
{
    let ctx = LogContext::current().extend(fields);
    CURRENT.scope(ctx, fut)
}

/// Spawn a Tokio task inheriting the caller's current [`LogContext`].
pub fn spawn_with_context<F>(fut: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let ctx = LogContext::current();
    tokio::spawn(CURRENT.scope(ctx, fut))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn nested_scopes_inherit_override_and_survive_spawn() {
        assert!(current_fields().is_empty());

        with_fields(
            [
                ("request_id", "req-1".into()),
                ("generation_id", "gen-1".into()),
            ],
            async {
                assert_eq!(
                    current_fields(),
                    vec![
                        ("request_id", "req-1".into()),
                        ("generation_id", "gen-1".into()),
                    ]
                );

                with_fields(
                    [
                        ("generation_id", "gen-2".into()),
                        ("outlet_id", "out-1".into()),
                    ],
                    async {
                        let spawned = spawn_with_context(async { current_fields() })
                            .await
                            .expect("spawned task joins");
                        assert_eq!(
                            spawned,
                            vec![
                                ("request_id", "req-1".into()),
                                ("generation_id", "gen-2".into()),
                                ("outlet_id", "out-1".into()),
                            ]
                        );
                    },
                )
                .await;

                assert_eq!(
                    current_fields(),
                    vec![
                        ("request_id", "req-1".into()),
                        ("generation_id", "gen-1".into()),
                    ]
                );
            },
        )
        .await;

        assert!(current_fields().is_empty());
    }
}
