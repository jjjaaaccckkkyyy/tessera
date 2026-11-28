//! The Redis >= 7.0 boot floor, over `INFO server` text.

use tessera::redis_client::{assert_redis_floor, parse_redis_version};

#[test]
fn the_version_is_read_from_info_server() {
    let info = "# Server\r\nredis_version:8.10.3\r\nredis_git_sha1:00000000\r\n";
    assert_eq!(parse_redis_version(info).as_deref(), Some("8.10.3"));
    assert_eq!(
        parse_redis_version("# Server\r\nredis_mode:standalone\r\n"),
        None
    );
}

#[test]
fn versions_at_or_above_seven_pass_and_older_or_unknown_refuse() {
    for ok in ["7.0.0", "7.2.4", "8.10.3", "10.0"] {
        assert!(assert_redis_floor(Some(ok)).is_ok(), "{ok}");
    }
    for old in ["6.2.14", "5.0.0"] {
        let err = assert_redis_floor(Some(old)).unwrap_err().to_string();
        assert!(err.contains(old) && err.contains(">= 7.0"), "{err}");
    }
    for unknown in [None, Some(""), Some("seven")] {
        let err = assert_redis_floor(unknown).unwrap_err().to_string();
        assert!(
            err.contains("could not be determined"),
            "{unknown:?}: {err}"
        );
    }
}
