//! Tool errors as observations: a failed tool call never fails generation.
//!
//! The tool loop (T11/T12 search, fetch, MCP) feeds a failed call's error
//! back to the model as an ordinary `{"error":"..."}` tool observation and
//! continues the turn, exactly like the source `errorObservation`. This
//! module owns the shape so every tool reports it identically.

/// Format a tool failure the way the model expects to see it: a JSON object
/// with a single `error` string. Serializing cannot fail; the message is
/// embedded verbatim.
pub fn error_observation(message: &str) -> String {
    serde_json::to_string(&serde_json::json!({ "error": message }))
        .unwrap_or_else(|_| r#"{"error":"tool failed"}"#.to_owned())
}

/// One tool call's settled shape for the loop: an answered observation the
/// model reads, or an expired attempt deadline the loop surfaces retryable.
/// A tool failure never fails generation — it answers `{"error":"..."}`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallOutcome {
    Answered(String),
    DeadlineExceeded,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failure_becomes_a_single_error_object() {
        assert_eq!(
            error_observation("search timed out after 15000 ms"),
            r#"{"error":"search timed out after 15000 ms"}"#
        );
    }

    #[test]
    fn invalid_arguments_render_without_a_fallback_shape() {
        let observation = error_observation("invalid arguments: missing required field `query`");
        let parsed: serde_json::Value = serde_json::from_str(&observation).unwrap();
        assert_eq!(
            parsed,
            serde_json::json!({ "error": "invalid arguments: missing required field `query`" })
        );
    }
}
