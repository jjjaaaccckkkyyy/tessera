//! Egress and SSRF gating for MCP connections. Every MCP and OAuth HTTP
//! request passes [`check_url`] before it is dialed:
//!
//! - only `http`/`https` schemes (`scheme` rule);
//! - allowlist-only mode admits only listed hosts (`domain-allowlist` rule);
//! - listed hosts ride trusted without SSRF address checks, and (outside
//!   allowlist-only mode) actor-enabled servers skip the address check on
//!   their exact host;
//! - every other host resolves and each address must be globally reachable:
//!   private, loopback, link-local, CGNAT, benchmark, documentation,
//!   multicast, unspecified, and reserved ranges are refused (`ssrf` rule).
//!
//! Redirects are never followed: the client disables them and a 3xx becomes
//! a `redirect` refusal at the call site.

/// Why the gate refused a URL. `rule` mirrors the source wording families.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EgressRefusal {
    pub rule: &'static str,
    pub message: String,
}

impl std::fmt::Display for EgressRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for EgressRefusal {}

/// The per-request gate inputs, derived from the operator config plus
/// whether the target server opts into actor passthrough.
#[derive(Clone, Debug)]
pub struct EgressPolicy {
    /// Lowercase exact hostnames trusted without SSRF address checks.
    pub allowlist: Vec<String>,
    pub allowlist_only: bool,
    /// Skip the SSRF address check for this exact host (actor servers).
    /// Ignored in allowlist-only mode.
    pub skip_ssrf_for_actor: bool,
}

impl EgressPolicy {
    pub fn is_allowlisted(&self, host: &str) -> bool {
        self.allowlist
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(host))
    }
}

fn refuse(rule: &'static str, message: impl Into<String>) -> EgressRefusal {
    EgressRefusal {
        rule,
        message: message.into(),
    }
}

/// Gate one URL before dialing. `actor_server` marks an actor-enabled
/// registry server, which may skip the SSRF address check on its exact host.
pub async fn check_url(
    url: &str,
    policy: &EgressPolicy,
    actor_server: bool,
) -> Result<(), EgressRefusal> {
    let parsed = url::Url::parse(url).map_err(|_| {
        refuse(
            "scheme",
            format!(
                "mcp egress gate refused {url}: the egress gate allows only http/https schemes"
            ),
        )
    })?;
    if parsed.scheme() != "http" && parsed.scheme() != "https" {
        return Err(refuse(
            "scheme",
            format!(
                "mcp egress gate refused {url}: the egress gate allows only http/https schemes"
            ),
        ));
    }
    let host = parsed.host_str().unwrap_or_default().to_lowercase();
    if host.is_empty() {
        return Err(refuse(
            "ssrf",
            format!("mcp egress gate refused {url}: no host to check"),
        ));
    }
    if policy.allowlist_only && !policy.is_allowlisted(&host) {
        return Err(refuse(
            "domain-allowlist",
            format!(
                "mcp egress gate refused {url}: allowlist mode permits only MCP_DOMAIN_ALLOWLIST hosts on mcp connections"
            ),
        ));
    }
    // Listed hosts ride trusted without SSRF address checks.
    if policy.is_allowlisted(&host) {
        return Ok(());
    }
    // Outside allowlist-only mode, an actor-enabled server's exact host is
    // trusted the same way.
    if actor_server && policy.skip_ssrf_for_actor && !policy.allowlist_only {
        return Ok(());
    }
    ssrf_check(url, &parsed).await
}

async fn ssrf_check(url: &str, parsed: &url::Url) -> Result<(), EgressRefusal> {
    let host = parsed.host_str().unwrap_or_default();
    if let Ok(addr) = host.parse::<std::net::IpAddr>() {
        if !is_globally_reachable(addr) {
            return Err(refuse(
                "ssrf",
                format!(
                    "mcp egress gate refused {url}: the ssrf chain denies private, loopback, link-local, CGNAT and metadata ranges"
                ),
            ));
        }
        return Ok(());
    }
    let port = parsed.port_or_known_default().unwrap_or(443);
    let addrs = tokio::net::lookup_host((host, port)).await.map_err(|_| {
        refuse(
            "ssrf",
            format!("mcp egress gate refused {url}: the host does not resolve"),
        )
    })?;
    let mut any = false;
    for addr in addrs {
        any = true;
        if !is_globally_reachable(addr.ip()) {
            return Err(refuse(
                "ssrf",
                format!(
                    "mcp egress gate refused {url}: the ssrf chain denies private, loopback, link-local, CGNAT and metadata ranges"
                ),
            ));
        }
    }
    if !any {
        return Err(refuse(
            "ssrf",
            format!("mcp egress gate refused {url}: the host does not resolve"),
        ));
    }
    Ok(())
}

/// Every check is an explicit octet/segment range: the toolchain gates the
/// `std::net` classifiers, and the gate must not depend on them anyway.
fn is_globally_reachable(addr: std::net::IpAddr) -> bool {
    match addr {
        std::net::IpAddr::V4(v4) => is_global_v4(&v4),
        std::net::IpAddr::V6(v6) => is_global_v6(&v6),
    }
}

fn is_global_v4(v4: &std::net::Ipv4Addr) -> bool {
    let o = v4.octets();
    // This-host, loopback, broadcast.
    if o[0] == 0 || o[0] == 127 || o == [255, 255, 255, 255] {
        return false;
    }
    // Private 10/8 and CGNAT 100.64/10.
    if o[0] == 10 || o[0] == 100 && (64..=127).contains(&o[1]) {
        return false;
    }
    // Private 172.16/12 and 192.168/16.
    if o[0] == 172 && (16..=31).contains(&o[1]) || o[0] == 192 && o[1] == 168 {
        return false;
    }
    // Link-local (and the metadata endpoint).
    if o[0] == 169 && o[1] == 254 {
        return false;
    }
    // Benchmark 198.18/15.
    if o[0] == 198 && (18..=19).contains(&o[1]) {
        return false;
    }
    // Documentation 192.0.2/24, 198.51.100/24, 203.0.113/24.
    if o == [192, 0, 2, 0] || o == [198, 51, 100, 0] || o == [203, 0, 113, 0] {
        return false;
    }
    // Multicast 224/4 and reserved 240/4.
    if o[0] & 0xF0 == 0xE0 || o[0] & 0xF0 == 0xF0 {
        return false;
    }
    true
}

fn is_global_v6(v6: &std::net::Ipv6Addr) -> bool {
    let seg = v6.segments();
    // Unspecified and loopback.
    if seg == [0, 0, 0, 0, 0, 0, 0, 0] || seg == [0, 0, 0, 0, 0, 0, 0, 1] {
        return false;
    }
    // Multicast ff00::/8.
    if seg[0] & 0xFF00 == 0xFF00 {
        return false;
    }
    // Link-local fe80::/10.
    if seg[0] & 0xFFC0 == 0xFE80 {
        return false;
    }
    // Unique-local fc00::/7.
    if seg[0] & 0xFE00 == 0xFC00 {
        return false;
    }
    // Discard 100::/64.
    if seg == [0x0064, 0xFF9B, 0, 0, 0, 0, 0, 0] {
        return false;
    }
    // Documentation 2001:db8::/32 and 3fff::/20.
    if seg[0] == 0x2001 && seg[1] == 0x0DB8 || seg[0] & 0xFFF0 == 0x3FF0 {
        return false;
    }
    let bytes = v6.octets();
    // 6to4 2002::/16: the embedded client address decides.
    if seg[0] == 0x2002 {
        return is_global_v4(&std::net::Ipv4Addr::new(
            bytes[2], bytes[3], bytes[4], bytes[5],
        ));
    }
    // Mapped or compatible embedded IPv4: the inner address decides.
    if seg[0] == 0 && seg[1] == 0 && seg[2] == 0 && seg[3] == 0 && (seg[4] == 0 || seg[4] == 0xFFFF)
    {
        return is_global_v4(&std::net::Ipv4Addr::new(
            bytes[12], bytes[13], bytes[14], bytes[15],
        ));
    }
    // Teredo 2001::/32: the client address rides obfuscated in the last
    // 32 bits — refuse, it cannot be checked.
    if seg[0] == 0x2001 && seg[1] == 0 {
        return false;
    }
    true
}
#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> EgressPolicy {
        EgressPolicy {
            allowlist: Vec::new(),
            allowlist_only: false,
            skip_ssrf_for_actor: true,
        }
    }

    #[tokio::test]
    async fn actor_servers_skip_the_address_check() {
        // The actor path returns before resolution, so even a loopback
        // literal passes the gate here.
        check_url("http://127.0.0.1:9/mcp", &policy(), true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn refuses_non_http_schemes() {
        let err = check_url("file:///tmp/x", &policy(), false)
            .await
            .unwrap_err();
        assert_eq!(err.rule, "scheme");
    }

    #[tokio::test]
    async fn refuses_loopback_literals() {
        for url in ["http://127.0.0.1/mcp", "http://[::1]/mcp"] {
            let err = check_url(url, &policy(), false).await.unwrap_err();
            assert_eq!(err.rule, "ssrf", "{url}");
        }
    }

    #[tokio::test]
    async fn refuses_private_literals() {
        for url in ["http://10.0.0.5/mcp", "http://192.168.1.1/mcp"] {
            let err = check_url(url, &policy(), false).await.unwrap_err();
            assert_eq!(err.rule, "ssrf", "{url}");
        }
    }

    #[tokio::test]
    async fn refuses_link_local_metadata() {
        let err = check_url("http://169.254.169.254/", &policy(), false)
            .await
            .unwrap_err();
        assert_eq!(err.rule, "ssrf");
    }

    #[tokio::test]
    async fn allowlisted_loopback_rides_trusted() {
        let policy = EgressPolicy {
            allowlist: vec!["127.0.0.1".into()],
            allowlist_only: false,
            skip_ssrf_for_actor: true,
        };
        check_url("http://127.0.0.1:9/mcp", &policy, false)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn allowlist_only_mode_refuses_unlisted_hosts() {
        let policy = EgressPolicy {
            allowlist: vec!["mcp.example.com".into()],
            allowlist_only: true,
            skip_ssrf_for_actor: true,
        };
        let err = check_url("http://other.example.com/mcp", &policy, false)
            .await
            .unwrap_err();
        assert_eq!(err.rule, "domain-allowlist");
    }
}
