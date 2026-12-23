use std::collections::BTreeMap;
use std::env;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use anyhow::{Context, Result, bail};

pub fn load_env(root: &Path) -> BTreeMap<String, String> {
    load_env_from(root, env::vars().collect())
}

fn load_env_from(root: &Path, mut map: BTreeMap<String, String>) -> BTreeMap<String, String> {
    if map.get("TESSERA_NO_DOTENV").map(String::as_str) == Some("1") {
        return map;
    }
    let env_file = map
        .get("TESSERA_ENV_FILE")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join(".env"));
    if let Ok(iter) = dotenvy::from_path_iter(&env_file) {
        for item in iter.flatten() {
            map.entry(item.0).or_insert(item.1);
        }
    }
    map
}

pub fn env_or(env: &BTreeMap<String, String>, key: &str, default: &str) -> String {
    env.get(key)
        .filter(|v| !v.is_empty())
        .cloned()
        .unwrap_or_else(|| default.to_string())
}

pub fn env_first_or(env: &BTreeMap<String, String>, keys: &[&str], default: &str) -> String {
    for key in keys {
        if let Some(val) = env.get(*key).filter(|v| !v.is_empty()) {
            return val.clone();
        }
    }
    default.to_string()
}

pub fn set_default(env: &mut BTreeMap<String, String>, key: &str, value: String) {
    if !env.get(key).is_some_and(|v| !v.is_empty()) {
        env.insert(key.to_string(), value);
    }
}

pub fn command_exists(name: &str) -> bool {
    env::var_os("PATH")
        .is_some_and(|paths| env::split_paths(&paths).any(|dir| dir.join(name).is_file()))
}

pub fn current_uid_gid() -> Result<(String, String)> {
    let uid = Command::new("id").arg("-u").output().context("id -u")?;
    let gid = Command::new("id").arg("-g").output().context("id -g")?;
    if !uid.status.success() || !gid.status.success() {
        bail!("id command returned non-zero status");
    }
    Ok((
        String::from_utf8_lossy(&uid.stdout).trim().to_string(),
        String::from_utf8_lossy(&gid.stdout).trim().to_string(),
    ))
}

pub fn parse_http_host_port(url: &str) -> Result<(String, u16)> {
    let stripped = url
        .strip_prefix("http://")
        .with_context(|| format!("only http:// URLs supported, got: {url}"))?;
    let host_port = stripped.split('/').next().unwrap_or(stripped);
    if let Some((host, port_s)) = host_port.rsplit_once(':') {
        let port = port_s
            .parse::<u16>()
            .with_context(|| format!("invalid port in {url}"))?;
        Ok((host.to_string(), port))
    } else {
        Ok((host_port.to_string(), 80))
    }
}

pub fn http_get_body(host: &str, port: u16, path: &str, timeout: Duration) -> Result<String> {
    let addr = format!("{host}:{port}")
        .to_socket_addrs()
        .with_context(|| format!("resolve {host}:{port}"))?
        .next()
        .with_context(|| format!("no address for {host}:{port}"))?;
    let mut stream = TcpStream::connect_timeout(&addr, timeout)
        .with_context(|| format!("connect {host}:{port}"))?;
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));
    let req = format!("GET {path} HTTP/1.0\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(req.as_bytes())
        .context("write HTTP request")?;
    let mut buf = String::new();
    stream
        .read_to_string(&mut buf)
        .context("read HTTP response")?;
    let (head, body) = buf
        .split_once("\r\n\r\n")
        .context("malformed HTTP response")?;
    let status_line = head.lines().next().unwrap_or("");
    let ok = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .is_some_and(|code| (200..300).contains(&code));
    if !ok {
        bail!("non-2xx status: {status_line}");
    }
    Ok(body.to_string())
}

pub fn tcp_probe_redis(redis_uri: &str, timeout: Duration) -> Result<()> {
    let stripped = redis_uri
        .strip_prefix("redis://")
        .or_else(|| redis_uri.strip_prefix("rediss://"))
        .unwrap_or(redis_uri);
    let authority = stripped.split('/').next().unwrap_or(stripped);
    let host_port = authority
        .rsplit_once('@')
        .map(|(_, hp)| hp)
        .unwrap_or(authority);
    let (host, port) = if let Some((h, p)) = host_port.rsplit_once(':') {
        (
            h,
            p.parse::<u16>()
                .with_context(|| format!("invalid redis port in {redis_uri}"))?,
        )
    } else {
        (host_port, 6379)
    };
    let addr = format!("{host}:{port}")
        .to_socket_addrs()
        .with_context(|| format!("resolve redis {host}:{port}"))?
        .next()
        .with_context(|| format!("no address for redis {host}:{port}"))?;
    TcpStream::connect_timeout(&addr, timeout)
        .map(|_| ())
        .with_context(|| format!("connect redis {host}:{port}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn unique_temp_dir(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = env::temp_dir().join(format!("tessera-xtask-{name}-{nanos}"));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn parse_http_host_port_handles_explicit_default_and_rejects_https() {
        assert_eq!(
            parse_http_host_port("http://127.0.0.1:14566/_localstack/health").unwrap(),
            ("127.0.0.1".to_string(), 14566)
        );
        assert_eq!(
            parse_http_host_port("http://localhost/path").unwrap(),
            ("localhost".to_string(), 80)
        );
        assert!(parse_http_host_port("https://example.com:443").is_err());
        assert!(parse_http_host_port("http://127.0.0.1:notaport").is_err());
    }

    #[test]
    fn load_env_from_preserves_existing_vars_and_honors_no_dotenv() {
        let dir = unique_temp_dir("env");
        fs::write(dir.join(".env"), "EXISTING=from_file\nONLY_FILE=hello\n").unwrap();

        let mut base = BTreeMap::new();
        base.insert("EXISTING".to_string(), "from_env".to_string());
        let loaded = load_env_from(&dir, base);
        assert_eq!(loaded.get("EXISTING").map(String::as_str), Some("from_env"));
        assert_eq!(loaded.get("ONLY_FILE").map(String::as_str), Some("hello"));

        let mut disabled = BTreeMap::new();
        disabled.insert("TESSERA_NO_DOTENV".to_string(), "1".to_string());
        let skipped = load_env_from(&dir, disabled);
        assert!(!skipped.contains_key("ONLY_FILE"));

        let _ = fs::remove_dir_all(&dir);
    }
}
