//! Shared ambient block anchors used by prompt composition and export masking.

use chrono::{DateTime, Utc};

/// Opening tag wrapping the ambient block on the Human message.
pub const AMBIENT_OPEN_TAG: &str = r#"<system-reminder type="ambient">"#;
/// Closing tag wrapping the ambient block on the Human message.
pub const AMBIENT_CLOSE_TAG: &str = "</system-reminder>";

pub fn wrap_ambient_block(body: &str) -> String {
    format!("{AMBIENT_OPEN_TAG}{body}{AMBIENT_CLOSE_TAG}")
}

pub fn is_ambient_block_text(text: &str) -> bool {
    text.starts_with(AMBIENT_OPEN_TAG) && text.ends_with(AMBIENT_CLOSE_TAG)
}

/// The ambient time header: `Current time (UTC): <ISO>.` with minute precision.
pub const AMBIENT_TIME_PREFIX: &str = "Current time (UTC): ";
/// The place sentence opener.
pub const AMBIENT_PLACE_PREFIX: &str = "The human is in ";
/// Fact members, in order.
pub const AMBIENT_FACT_MEMBERS: [&str; 2] = ["timezone", "locale"];

pub fn ambient_time_header(now: DateTime<Utc>) -> String {
    format!("{AMBIENT_TIME_PREFIX}{}.", now.format("%Y-%m-%dT%H:%MZ"))
}

/// The length of the minute-precision UTC time body (`YYYY-MM-DDTHH:MMZ.`) at
/// the start of `rest`, or `None` when it is not the composer's shape.
pub fn ambient_time_body_len(rest: &str) -> Option<usize> {
    let bytes = rest.as_bytes();
    let digits = |range: std::ops::Range<usize>| {
        bytes
            .get(range.clone())
            .filter(|window| window.iter().all(u8::is_ascii_digit))
    };
    if digits(0..4).is_none()
        || bytes.get(4) != Some(&b'-')
        || digits(5..7).is_none()
        || bytes.get(7) != Some(&b'-')
        || digits(8..10).is_none()
        || bytes.get(10) != Some(&b'T')
        || digits(11..13).is_none()
        || bytes.get(13) != Some(&b':')
        || digits(14..16).is_none()
        || bytes.get(16) != Some(&b'Z')
        || bytes.get(17) != Some(&b'.')
    {
        return None;
    }
    Some(18)
}
