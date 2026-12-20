//! One generation record per push: a Redis hash at `gen:<messageId>`
//! holding the push's cross-attempt state — usage counters, pending
//! steering, and settle status. Every record write carries the record TTL
//! in the same MULTI, and readers fetch fields, never the whole hash
//! (bounded steering payloads share the record with the counters).

/// Usage counter fields in the generation record hash. Readers fetch exactly
/// these fields, never the whole hash.
pub const GENERATION_RECORD_USAGE_FIELDS: [&str; 9] = [
    "inputTokens",
    "outputTokens",
    "totalTokens",
    "steps",
    "costNanoUsd",
    "costedSteps",
    "cachedInputTokens",
    "estimatedSteps",
    "missingSteps",
];

/// Pending steering fields: `steeringJson` is a JSON array of the member
/// wires (`{"steeringId","text"}` one per entry, so the drain parses members
/// exactly as the door stored them); `steeringCount` mirrors its length so
/// readers never parse the payload to enforce the cap.
pub const GENERATION_RECORD_STEERING_COUNT_FIELD: &str = "steeringCount";
pub const GENERATION_RECORD_STEERING_JSON_FIELD: &str = "steeringJson";

/// Settle-status fields. `status` is absent while the push is live,
/// `settling` from generation end until the settle MULTI confirms, and
/// `settled` after. `verdict` names the outcome (`accomplished`, `failed`,
/// `expired`) and `settledAtMs` the wall-clock millisecond the settle MULTI
/// ran, so the settled window is enforced in code from the timestamp, never
/// from a key expiry.
pub const GENERATION_RECORD_STATUS_FIELD: &str = "status";
pub const GENERATION_RECORD_VERDICT_FIELD: &str = "verdict";
pub const GENERATION_RECORD_SETTLED_AT_FIELD: &str = "settledAtMs";
pub const GENERATION_RECORD_SETTLING_STATUS: &str = "settling";
pub const GENERATION_RECORD_SETTLED_STATUS: &str = "settled";

/// Canonical delivered `CallbackBody` JSON saved via `HSETNX` after
/// `OutletStream::finish()` succeeds so SQS redeliveries converge without
/// re-running the LLM.
pub const GENERATION_RECORD_TERMINAL_BODY_FIELD: &str = "terminalBodyJson";

/// JavaScript's `Number.MAX_SAFE_INTEGER`: timestamps outside it cannot have
/// survived a JSON round trip intact, so they fail closed like corrupt data.
const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;

/// The steering door's settled gate: a `settled` status refuses inside
/// `window_seconds` of the record's own timestamp and accepts past it (the
/// record gone behaves as live — the door appends, nothing ever applies).
/// A `settled` status with a missing or corrupt timestamp fails closed: the
/// gate holds rather than risk a double entry. Any other status — absent,
/// `settling`, unknown — is not settled: `settling` only ever precedes the
/// settle MULTI by milliseconds, so steering still appends while it stands.
pub fn settled_within_window(
    status: Option<&str>,
    settled_at_ms: Option<&str>,
    window_seconds: u64,
    now_ms: u64,
) -> bool {
    if status != Some(GENERATION_RECORD_SETTLED_STATUS) {
        return false;
    }
    let raw = match settled_at_ms {
        Some(raw) if !raw.is_empty() => raw,
        _ => return true,
    };
    let at: i64 = match raw.parse() {
        Ok(at) => at,
        Err(_) => return true,
    };
    if !(-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&at) {
        return true;
    }
    let elapsed_ms = (now_ms as i128) - (at as i128);
    elapsed_ms <= (window_seconds as i128) * 1000
}

/// Wall-clock milliseconds for `settledAtMs` writes.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis().try_into().unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// The cleared steering array's length: corrupt payloads count zero rather
/// than failing the settle that already committed.
pub fn steering_array_length(raw: &str) -> usize {
    match serde_json::from_str::<Vec<serde_json::Value>>(raw) {
        Ok(members) => members.len(),
        Err(_) => 0,
    }
}

/// Entries dropped by a steering clear: the HMGET array's first field is
/// the cleared JSON, whose member count — not the HDEL field count — is
/// the dropped total. Five steers clear two fields; the count is five.
pub fn cleared_steering_count(fields: Vec<Option<String>>) -> usize {
    fields
        .into_iter()
        .next()
        .flatten()
        .map(|raw| steering_array_length(&raw))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_statuses_never_hold_the_gate() {
        for status in [None, Some(""), Some("settling"), Some("unknown")] {
            assert!(
                !settled_within_window(status, Some("1700000000000"), 300, 1_700_000_000_000),
                "status {status:?} must not hold"
            );
        }
    }

    #[test]
    fn settled_holds_inside_the_window_releases_past_it() {
        assert!(settled_within_window(
            Some("settled"),
            Some("1700000000000"),
            300,
            1_700_000_000_000
        ));
        assert!(!settled_within_window(
            Some("settled"),
            Some("1700000000000"),
            300,
            1_700_000_300_001
        ));
    }

    #[test]
    fn settled_with_missing_or_corrupt_timestamp_fails_closed() {
        for stamp in [None, Some(""), Some("not-a-number"), Some("1.5")] {
            assert!(
                settled_within_window(Some("settled"), stamp, 300, 1_700_000_000_000),
                "stamp {stamp:?} must hold"
            );
        }
    }

    #[test]
    fn cleared_count_reads_entries_not_fields() {
        // Five steers clear two hash fields; the dropped total is five.
        let wires: Vec<String> = (1..=5)
            .map(|n| format!(r#"{{"steeringId":"s{n}","text":"t{n}"}}"#))
            .collect();
        let json = serde_json::to_string(&wires).unwrap();
        assert_eq!(
            cleared_steering_count(vec![Some(json)]),
            5,
            "entries, not the HDEL field count"
        );
        assert_eq!(cleared_steering_count(vec![None]), 0);
        assert_eq!(cleared_steering_count(vec![Some("{]".into())]), 0);
        assert_eq!(cleared_steering_count(vec![]), 0);
    }

    #[test]
    fn steering_length_counts_members_zero_on_corrupt() {
        assert_eq!(steering_array_length(r#"["a","b"]"#), 2);
        assert_eq!(steering_array_length(""), 0);
        assert_eq!(steering_array_length("{]"), 0);
    }

    #[test]
    fn terminal_body_field_matches_wire_contract() {
        assert_eq!(GENERATION_RECORD_TERMINAL_BODY_FIELD, "terminalBodyJson");
        assert_ne!(
            GENERATION_RECORD_TERMINAL_BODY_FIELD,
            GENERATION_RECORD_STATUS_FIELD
        );
        assert_ne!(
            GENERATION_RECORD_TERMINAL_BODY_FIELD,
            GENERATION_RECORD_STEERING_JSON_FIELD
        );
    }
}
