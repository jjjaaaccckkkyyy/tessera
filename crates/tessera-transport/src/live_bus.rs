//! Typed boundary primitives and internal interfaces for DynamoDB replay and
//! Direct Rust HTTP/2 live push.

use std::fmt;
use std::future::Future;
use std::net::IpAddr;
use std::pin::Pin;

use serde::{Deserialize, Serialize};
use url::Url;
use uuid::Uuid;

use crate::{LiveSignal, LiveSubscription, TransportError};

pub(crate) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Branded non-empty outlet identifier.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct OutletId(String);

impl OutletId {
    pub fn parse(raw: impl Into<String>) -> Result<Self, TransportError> {
        let s = raw.into();
        if s.trim().is_empty() {
            return Err(TransportError::InvalidInput {
                message: "outlet_id must not be empty".into(),
            });
        }
        Ok(Self(s))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for OutletId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Per-boot random identifier uniquely naming one live push receiver process.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ReplicaId(String);

impl ReplicaId {
    pub fn generate() -> Self {
        Self(Uuid::new_v4().to_string())
    }

    pub fn parse(raw: impl Into<String>) -> Result<Self, TransportError> {
        let s = raw.into();
        if s.trim().is_empty() {
            return Err(TransportError::InvalidInput {
                message: "replica_id must not be empty".into(),
            });
        }
        Ok(Self(s))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ReplicaId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Allowlist governing outbound worker HTTP/2 push destinations.
///
/// Accepts exact hostnames, wildcard domain suffixes (`*.internal`), exact IPs,
/// or CIDR blocks (`10.0.0.0/8`). Empty allowlists reject every push URL.
#[derive(Clone, Debug, Default)]
pub struct AllowedPushHosts {
    entries: Vec<HostRule>,
}

#[derive(Clone, Debug)]
enum HostRule {
    ExactHost(String),
    Suffix(String),
    Ip(IpAddr),
    Cidr { network: IpAddr, prefix_len: u8 },
}

impl AllowedPushHosts {
    /// Default dev/test policy allowing only loopback destinations.
    pub fn loopback() -> Self {
        Self::parse_csv("127.0.0.1,::1,localhost").expect("static loopback policy parses")
    }

    pub fn parse_csv(csv: &str) -> Result<Self, TransportError> {
        let mut entries = Vec::new();
        for raw in csv.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            entries.push(parse_host_rule(raw)?);
        }
        Ok(Self { entries })
    }

    pub fn allows(&self, host: &str) -> bool {
        let normalized = host
            .trim()
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_ascii_lowercase();
        let parsed_ip = normalized.parse::<IpAddr>().ok();
        self.entries.iter().any(|rule| match rule {
            HostRule::ExactHost(allowed) => normalized == *allowed,
            HostRule::Suffix(suffix) => {
                normalized.len() > suffix.len() && normalized.ends_with(suffix)
            }
            HostRule::Ip(ip) => parsed_ip == Some(*ip),
            HostRule::Cidr {
                network,
                prefix_len,
            } => parsed_ip.is_some_and(|ip| ip_in_cidr(ip, *network, *prefix_len)),
        })
    }
}

fn parse_host_rule(raw: &str) -> Result<HostRule, TransportError> {
    if let Some((ip_str, len_str)) = raw.split_once('/') {
        let network = ip_str
            .parse::<IpAddr>()
            .map_err(|_| TransportError::InvalidInput {
                message: format!("invalid CIDR network in LIVE_PUSH_ALLOWED_HOSTS: {raw:?}"),
            })?;
        let max_len = match network {
            IpAddr::V4(_) => 32u8,
            IpAddr::V6(_) => 128u8,
        };
        let prefix_len = len_str
            .parse::<u8>()
            .ok()
            .filter(|len| *len <= max_len)
            .ok_or_else(|| TransportError::InvalidInput {
                message: format!("invalid CIDR prefix length in LIVE_PUSH_ALLOWED_HOSTS: {raw:?}"),
            })?;
        return Ok(HostRule::Cidr {
            network,
            prefix_len,
        });
    }
    if let Ok(ip) = raw
        .trim_start_matches('[')
        .trim_end_matches(']')
        .parse::<IpAddr>()
    {
        return Ok(HostRule::Ip(ip));
    }
    let lowered = raw.to_ascii_lowercase();
    if let Some(rest) = lowered.strip_prefix("*.") {
        if rest.is_empty() || rest.contains('*') {
            return Err(TransportError::InvalidInput {
                message: format!("invalid wildcard host rule: {raw:?}"),
            });
        }
        return Ok(HostRule::Suffix(format!(".{rest}")));
    }
    Ok(HostRule::ExactHost(lowered))
}

fn ip_in_cidr(ip: IpAddr, network: IpAddr, prefix_len: u8) -> bool {
    match (ip, network) {
        (IpAddr::V4(ip4), IpAddr::V4(net4)) => {
            if prefix_len == 0 {
                return true;
            }
            let mask = u32::MAX << (32 - prefix_len);
            (u32::from(ip4) & mask) == (u32::from(net4) & mask)
        }
        (IpAddr::V6(ip6), IpAddr::V6(net6)) => {
            if prefix_len == 0 {
                return true;
            }
            let mask = u128::MAX << (128 - prefix_len);
            (u128::from(ip6) & mask) == (u128::from(net6) & mask)
        }
        _ => false,
    }
}

/// Validated internal HTTP/2 push endpoint URL (`http://` or `https://`).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PushUrl(String);

impl PushUrl {
    pub fn parse(raw: &str, allowed_hosts: &AllowedPushHosts) -> Result<Self, TransportError> {
        let parsed = Url::parse(raw.trim()).map_err(|err| TransportError::InvalidInput {
            message: format!("invalid push URL {raw:?}: {err}"),
        })?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(TransportError::InvalidInput {
                message: format!("push URL must use http or https scheme: {raw:?}"),
            });
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(TransportError::InvalidInput {
                message: "push URL must not embed credentials".into(),
            });
        }
        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err(TransportError::InvalidInput {
                message: "push URL must not include query or fragment".into(),
            });
        }
        let Some(host) = parsed.host_str() else {
            return Err(TransportError::InvalidInput {
                message: format!("push URL missing host: {raw:?}"),
            });
        };
        if !allowed_hosts.allows(host) {
            return Err(TransportError::InvalidInput {
                message: format!("push URL host {host:?} rejected by LIVE_PUSH_ALLOWED_HOSTS"),
            });
        }
        let normalized = parsed.as_str().trim_end_matches('/').to_owned();
        Ok(Self(normalized))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_https(&self) -> bool {
        self.0.starts_with("https://")
    }

    pub fn push_endpoint(&self) -> String {
        if self.0.ends_with("/internal/live/push") {
            self.0.clone()
        } else {
            format!("{}/internal/live/push", self.0)
        }
    }
}

impl fmt::Display for PushUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// One active gateway replica registered to receive live signals for an outlet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubscriberRoute {
    pub replica_id: ReplicaId,
    pub push_url: PushUrl,
    pub expires_at_s: u64,
}

/// Internal storage contract for live subscriber routes (`outlet:sub:{id}`).
pub(crate) trait RouteStore: Send + Sync {
    fn put_route<'a>(
        &'a self,
        outlet_id: &'a str,
        replica_id: &'a ReplicaId,
        push_url: &'a PushUrl,
        expires_at_s: u64,
    ) -> BoxFuture<'a, anyhow::Result<()>>;

    fn delete_route<'a>(
        &'a self,
        outlet_id: &'a str,
        replica_id: &'a ReplicaId,
    ) -> BoxFuture<'a, anyhow::Result<()>>;

    fn list_routes<'a>(
        &'a self,
        outlet_id: &'a str,
        consistent: bool,
        allowed_hosts: &'a AllowedPushHosts,
    ) -> BoxFuture<'a, anyhow::Result<Vec<SubscriberRoute>>>;
}

/// Internal contract for real-time ephemeral signal fan-out.
#[allow(dead_code)]
pub(crate) trait LiveBus: Send + Sync {
    fn subscribe<'a>(
        &'a self,
        outlet_id: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<LiveSubscription>>;

    fn publish_delta<'a>(
        &'a self,
        outlet_id: &'a str,
        signal: LiveSignal,
    ) -> BoxFuture<'a, anyhow::Result<()>>;

    fn publish_durable_wake<'a>(
        &'a self,
        outlet_id: &'a str,
        signal: LiveSignal,
    ) -> BoxFuture<'a, anyhow::Result<()>>;

    fn shutdown(&self);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_url_validates_scheme_credentials_and_allowlist() {
        let allow = AllowedPushHosts::parse_csv("127.0.0.1,*.internal,10.20.0.0/16").unwrap();

        assert!(PushUrl::parse("http://127.0.0.1:18095", &allow).is_ok());
        assert!(PushUrl::parse("https://sse-1.tessera.internal:443", &allow).is_ok());
        assert!(PushUrl::parse("http://10.20.5.9:18095/", &allow).is_ok());

        // Rejected: non-allowlisted hosts, bad schemes, creds, query/fragment.
        assert!(PushUrl::parse("http://169.254.169.254:80", &allow).is_err());
        assert!(PushUrl::parse("http://10.21.0.1:18095", &allow).is_err());
        assert!(PushUrl::parse("ftp://127.0.0.1:21", &allow).is_err());
        assert!(PushUrl::parse("http://user:pass@127.0.0.1:18095", &allow).is_err());
        assert!(PushUrl::parse("http://127.0.0.1:18095?x=1", &allow).is_err());
        assert!(PushUrl::parse("http://127.0.0.1:18095#frag", &allow).is_err());
    }

    #[test]
    fn push_url_rejects_empty_allowlist_and_builds_endpoint() {
        let empty = AllowedPushHosts::parse_csv("").unwrap();
        assert!(PushUrl::parse("http://127.0.0.1:18095", &empty).is_err());

        let loopback = AllowedPushHosts::loopback();
        let u = PushUrl::parse("http://127.0.0.1:18095/", &loopback).unwrap();
        assert_eq!(
            u.push_endpoint(),
            "http://127.0.0.1:18095/internal/live/push"
        );
        assert!(!u.is_https());

        let tls = PushUrl::parse("https://localhost:8443/internal/live/push", &loopback).unwrap();
        assert_eq!(
            tls.push_endpoint(),
            "https://localhost:8443/internal/live/push"
        );
        assert!(tls.is_https());
    }
}
