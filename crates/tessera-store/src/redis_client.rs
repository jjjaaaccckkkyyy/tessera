//! The shared Redis client: one auto-reconnecting multiplexed connection, and
//! the boot-time server version floor.

use std::time::Duration;

use redis::aio::{ConnectionManager, ConnectionManagerConfig};

/// Lua, `SET NX EX`, `PXAT`, and `MULTI` are all needed; 7.0 has every one.
pub const REDIS_FLOOR: (u64, u64) = (7, 0);

/// Default response timeout for the shared multiplexed connection. `redis-rs`
/// defaults to 500 ms, which trips spurious timeouts under concurrent bursts
/// (for example 80-way steering appends or crowded CI runners).
pub const REDIS_RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);

pub async fn connect(url: &str) -> redis::RedisResult<ConnectionManager> {
    let config = ConnectionManagerConfig::new().set_response_timeout(Some(REDIS_RESPONSE_TIMEOUT));
    redis::Client::open(url)?
        .get_connection_manager_with_config(config)
        .await
}

/// The `redis_version` field of an `INFO server` reply.
pub fn parse_redis_version(info: &str) -> Option<String> {
    info.lines()
        .find_map(|line| line.trim().strip_prefix("redis_version:"))
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

#[derive(Debug, thiserror::Error)]
pub enum RedisFloorError {
    #[error("redis version could not be determined; Tessera requires Redis >= {}.{}", REDIS_FLOOR.0, REDIS_FLOOR.1)]
    Unknown,
    #[error("redis {found} is below the supported floor; Tessera requires Redis >= {}.{}", REDIS_FLOOR.0, REDIS_FLOOR.1)]
    TooOld { found: String },
}

pub fn assert_redis_floor(version: Option<&str>) -> Result<(), RedisFloorError> {
    let version = version.ok_or(RedisFloorError::Unknown)?;
    let mut parts = version.split('.').map(|p| p.parse::<u64>());
    let (Some(Ok(major)), minor) = (parts.next(), parts.next()) else {
        return Err(RedisFloorError::Unknown);
    };
    let minor = match minor {
        Some(Ok(minor)) => minor,
        None => 0,
        Some(Err(_)) => return Err(RedisFloorError::Unknown),
    };
    if (major, minor) < REDIS_FLOOR {
        return Err(RedisFloorError::TooOld {
            found: version.to_owned(),
        });
    }
    Ok(())
}

/// Reads `INFO server` and refuses servers below the floor.
pub async fn check_floor(con: &mut ConnectionManager) -> anyhow::Result<()> {
    let info: String = redis::cmd("INFO").arg("server").query_async(con).await?;
    let version = parse_redis_version(&info);
    assert_redis_floor(version.as_deref())?;
    log::debug!(
        version = version.as_deref().unwrap_or("");
        "redis version floor satisfied"
    );
    Ok(())
}
