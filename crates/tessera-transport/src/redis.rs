use std::sync::LazyLock;

use anyhow::Context;
use futures::StreamExt as _;
use redis::Script;
use redis::aio::ConnectionManager;
use serde_json::Value;

use crate::{
    Config, Event, EventKind, LiveSignal, LiveSubscription, StreamId, TransportError, new_outlet_id,
};

const REG_AGENT_FIELD: &str = "agentId";
const REG_SUB_FIELD: &str = "sub";
const REG_CLIENT_FIELD: &str = "clientId";

static AUTHORIZED_SCRIPT: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r#"
local vals = redis.call('HMGET', KEYS[1], 'agentId', 'sub', 'clientId')
if not vals[1] then
  return 0
end
if vals[1] == ARGV[1] and vals[2] == ARGV[2] and vals[3] == ARGV[3] then
  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[4]))
  return 1
end
return 0
"#,
    )
});

static AGENT_SCRIPT: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r#"
local vals = redis.call('HMGET', KEYS[1], 'agentId', 'sub', 'clientId')
if not vals[1] then
  return false
end
if vals[2] == ARGV[1] and vals[3] == ARGV[2] then
  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3]))
  return vals[1]
end
return false
"#,
    )
});

static ENSURE_BOUND_OUTLET_SCRIPT: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r#"
local ttl = tonumber(ARGV[5])
local reg_prefix = ARGV[6]
local existing = redis.call('GET', KEYS[1])
if existing then
  local existing_reg = reg_prefix .. existing
  local vals = redis.call('HMGET', existing_reg, 'agentId', 'sub', 'clientId')
  if vals[1] == ARGV[2] and vals[2] == ARGV[3] and vals[3] == ARGV[4] then
    redis.call('EXPIRE', existing_reg, ttl)
    redis.call('EXPIRE', KEYS[1], ttl)
    return existing
  end
end

local candidate = ARGV[1]
local candidate_reg = reg_prefix .. candidate
redis.call('HSET', candidate_reg, 'agentId', ARGV[2], 'sub', ARGV[3], 'clientId', ARGV[4])
redis.call('EXPIRE', candidate_reg, ttl)
redis.call('SET', KEYS[1], candidate, 'EX', ttl)
return candidate
"#,
    )
});

static PUBLISH_DELTA_SCRIPT: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r#"
local reg_agent = redis.call('HGET', KEYS[1], 'agentId')
if not reg_agent then
  return {'ERR', 'NOT_FOUND'}
end
if reg_agent ~= ARGV[1] then
  return {'ERR', 'AGENT_MISMATCH'}
end
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[4]))
redis.call('PUBLISH', ARGV[2], ARGV[3])
return {'OK', '1'}
"#,
    )
});

static PUBLISH_SCRIPT: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r#"
local reg_agent = redis.call('HGET', KEYS[1], 'agentId')
if not reg_agent then
  return {'ERR', 'NOT_FOUND'}
end
if reg_agent ~= ARGV[1] then
  return {'ERR', 'AGENT_MISMATCH'}
end

local kind = ARGV[3]
local existing_reply = redis.call('GET', KEYS[3])
if existing_reply then
  if kind == 'reply' then
    redis.call('EXPIRE', KEYS[1], tonumber(ARGV[7]))
    redis.call('EXPIRE', KEYS[3], tonumber(ARGV[8]))
    if redis.call('EXISTS', KEYS[2]) == 1 then
      redis.call('EXPIRE', KEYS[2], tonumber(ARGV[6]))
    end
    return {'OK', existing_reply}
  else
    return {'ERR', 'ALREADY_TERMINATED'}
  end
end

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local retention_ms = tonumber(ARGV[5])
local cutoff_ms = now_ms - retention_ms
if cutoff_ms < 0 then
  cutoff_ms = 0
end
local minid = string.format('%.0f-0', cutoff_ms)

local event_id = redis.call(
  'XADD', KEYS[2],
  'MINID', '=', minid,
  '*',
  'kind', kind,
  'generationId', ARGV[2],
  'payload', ARGV[4]
)

if kind == 'reply' then
  redis.call('SET', KEYS[3], event_id, 'EX', tonumber(ARGV[8]))
end
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[6]))
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[7]))
local wake = '{"type":"durableWake","id":"' .. event_id .. '","kind":"' .. kind .. '"}'
redis.call('PUBLISH', ARGV[9], wake)
return {'OK', event_id}
"#,
    )
});

static READ_SCRIPT: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r#"
if redis.call('EXISTS', KEYS[1]) == 0 then
  return {}
end

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local retention_ms = tonumber(ARGV[3])
local cutoff_ms = now_ms - retention_ms
if cutoff_ms < 0 then
  cutoff_ms = 0
end
local cutoff_ms_str = string.format('%.0f', cutoff_ms)

local after_ms_str = ARGV[1]
local use_exclusive_after = false
if #after_ms_str > #cutoff_ms_str then
  use_exclusive_after = true
elseif #after_ms_str == #cutoff_ms_str and after_ms_str >= cutoff_ms_str then
  use_exclusive_after = true
end

local start_bound
if use_exclusive_after then
  start_bound = '(' .. after_ms_str .. '-' .. ARGV[2]
else
  start_bound = cutoff_ms_str .. '-0'
end

return redis.call('XRANGE', KEYS[1], start_bound, '+', 'COUNT', tonumber(ARGV[4]))
"#,
    )
});

#[derive(Clone)]
pub(crate) struct RedisDeltaPublisher {
    redis: ConnectionManager,
    channel: String,
}

impl RedisDeltaPublisher {
    pub(crate) async fn publish_delta(&self, signal: &LiveSignal) -> anyhow::Result<()> {
        let payload = serde_json::to_string(signal).context("serialize live delta signal")?;
        let mut con = self.redis.clone();
        redis::cmd("PUBLISH")
            .arg(&self.channel)
            .arg(&payload)
            .query_async::<()>(&mut con)
            .await
            .context("publish live delta to redis")?;
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct RedisBackend {
    redis: ConnectionManager,
    client: Option<::redis::Client>,
    prefix: String,
}

impl RedisBackend {
    pub(crate) fn new(
        redis: ConnectionManager,
        client: Option<::redis::Client>,
        prefix: &str,
    ) -> Self {
        Self {
            redis,
            client,
            prefix: prefix.to_owned(),
        }
    }

    fn reg_prefix(&self) -> String {
        format!("{}outlet:reg:", self.prefix)
    }

    fn reg_key(&self, id: &str) -> String {
        format!("{}outlet:reg:{id}", self.prefix)
    }

    fn agent_outlet_key(&self, binding_hash: &str) -> String {
        format!("{}outlet:agent:{binding_hash}", self.prefix)
    }

    fn msg_outlet_key(&self, binding_hash: &str) -> String {
        format!("{}outlet:msg:{binding_hash}", self.prefix)
    }

    fn stream_key(&self, id: &str) -> String {
        format!("{}outlet:stream:{id}", self.prefix)
    }

    fn live_channel(&self, id: &str) -> String {
        format!("{}outlet:live:{id}", self.prefix)
    }

    fn reply_key(&self, id: &str, generation_id: &str) -> String {
        format!("{}outlet:reply:{id}:{generation_id}", self.prefix)
    }

    pub(crate) async fn register(
        &self,
        agent_id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
    ) -> anyhow::Result<String> {
        let id = new_outlet_id();
        let key = self.reg_key(&id);
        let mut con = self.redis.clone();
        let mut pipe = redis::pipe();
        pipe.atomic()
            .cmd("HSET")
            .arg(&key)
            .arg(REG_AGENT_FIELD)
            .arg(agent_id)
            .arg(REG_SUB_FIELD)
            .arg(sub)
            .arg(REG_CLIENT_FIELD)
            .arg(client_id)
            .ignore()
            .cmd("EXPIRE")
            .arg(&key)
            .arg(config.registration_ttl_secs())
            .ignore();
        pipe.query_async::<()>(&mut con)
            .await
            .context("register outlet stream in redis")?;
        Ok(id)
    }

    pub(crate) async fn ensure_for_agent(
        &self,
        binding_hash: &str,
        agent_id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
    ) -> anyhow::Result<String> {
        self.ensure_bound_outlet(
            self.agent_outlet_key(binding_hash),
            agent_id,
            sub,
            client_id,
            config,
            "ensure canonical outlet for agent in redis",
        )
        .await
    }

    pub(crate) async fn ensure_for_generation(
        &self,
        binding_hash: &str,
        agent_id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
    ) -> anyhow::Result<String> {
        self.ensure_bound_outlet(
            self.msg_outlet_key(binding_hash),
            agent_id,
            sub,
            client_id,
            config,
            "ensure default outlet for generation in redis",
        )
        .await
    }

    async fn ensure_bound_outlet(
        &self,
        binding_key: String,
        agent_id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
        error_context: &'static str,
    ) -> anyhow::Result<String> {
        let candidate = new_outlet_id();
        let mut con = self.redis.clone();
        let id: String = ENSURE_BOUND_OUTLET_SCRIPT
            .key(binding_key)
            .arg(candidate)
            .arg(agent_id)
            .arg(sub)
            .arg(client_id)
            .arg(config.registration_ttl_secs())
            .arg(self.reg_prefix())
            .invoke_async(&mut con)
            .await
            .context(error_context)?;
        Ok(id)
    }

    pub(crate) async fn authorized(
        &self,
        id: &str,
        agent_id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
    ) -> anyhow::Result<bool> {
        let mut con = self.redis.clone();
        let ok: i64 = AUTHORIZED_SCRIPT
            .key(self.reg_key(id))
            .arg(agent_id)
            .arg(sub)
            .arg(client_id)
            .arg(config.registration_ttl_secs())
            .invoke_async(&mut con)
            .await
            .context("check outlet authorization in redis")?;
        Ok(ok == 1)
    }

    pub(crate) async fn agent(
        &self,
        id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
    ) -> anyhow::Result<Option<String>> {
        let mut con = self.redis.clone();
        let agent: Option<String> = AGENT_SCRIPT
            .key(self.reg_key(id))
            .arg(sub)
            .arg(client_id)
            .arg(config.registration_ttl_secs())
            .invoke_async(&mut con)
            .await
            .context("lookup outlet agent in redis")?;
        Ok(agent)
    }

    pub(crate) async fn registered_agent(&self, id: &str) -> anyhow::Result<Option<String>> {
        let mut con = self.redis.clone();
        let agent: Option<String> = redis::cmd("HGET")
            .arg(self.reg_key(id))
            .arg("agentId")
            .query_async(&mut con)
            .await
            .context("lookup registered outlet agent in redis")?;
        Ok(agent)
    }

    pub(crate) fn delta_publisher(&self, id: &str) -> RedisDeltaPublisher {
        RedisDeltaPublisher {
            redis: self.redis.clone(),
            channel: self.live_channel(id),
        }
    }

    pub(crate) async fn publish_delta(
        &self,
        id: &str,
        agent_id: &str,
        signal: &LiveSignal,
        config: Config,
    ) -> anyhow::Result<()> {
        let payload = serde_json::to_string(signal).context("serialize live delta signal")?;
        let mut con = self.redis.clone();
        let (status, value): (String, String) = PUBLISH_DELTA_SCRIPT
            .key(self.reg_key(id))
            .arg(agent_id)
            .arg(self.live_channel(id))
            .arg(payload)
            .arg(config.registration_ttl_secs())
            .invoke_async(&mut con)
            .await
            .context("publish live delta to redis")?;
        match (status.as_str(), value.as_str()) {
            ("OK", _) => Ok(()),
            ("ERR", "NOT_FOUND") => Err(TransportError::StreamNotFound.into()),
            ("ERR", "AGENT_MISMATCH") => Err(TransportError::AgentMismatch.into()),
            _ => anyhow::bail!("unexpected publish_delta script reply: {status} {value}"),
        }
    }

    pub(crate) async fn subscribe(&self, id: &str) -> anyhow::Result<LiveSubscription> {
        let Some(client) = &self.client else {
            return Ok(LiveSubscription::none());
        };
        let mut pubsub = client
            .get_async_pubsub()
            .await
            .context("connect redis pubsub for outlet stream")?;
        pubsub
            .subscribe(self.live_channel(id))
            .await
            .context("subscribe to outlet live channel")?;
        let stream = pubsub.into_on_message().filter_map(|msg| async move {
            let payload: String = msg.get_payload().ok()?;
            serde_json::from_str::<LiveSignal>(&payload).ok()
        });
        Ok(LiveSubscription::redis(Box::pin(stream)))
    }

    pub(crate) async fn publish(
        &self,
        id: &str,
        agent_id: &str,
        generation_id: &str,
        kind: EventKind,
        payload: &Value,
        config: Config,
    ) -> anyhow::Result<String> {
        let payload_json =
            serde_json::to_string(payload).context("serialize stream event payload")?;
        let mut con = self.redis.clone();
        let (status, value): (String, String) = PUBLISH_SCRIPT
            .key(self.reg_key(id))
            .key(self.stream_key(id))
            .key(self.reply_key(id, generation_id))
            .arg(agent_id)
            .arg(generation_id)
            .arg(kind.as_str())
            .arg(payload_json)
            .arg(config.event_retention_ms)
            .arg(config.event_retention_secs())
            .arg(config.registration_ttl_secs())
            .arg(config.reply_ttl_secs())
            .arg(self.live_channel(id))
            .invoke_async(&mut con)
            .await
            .context("publish outlet stream event to redis")?;

        match (status.as_str(), value.as_str()) {
            ("OK", _) => Ok(value),
            ("ERR", "NOT_FOUND") => Err(TransportError::StreamNotFound.into()),
            ("ERR", "AGENT_MISMATCH") => Err(TransportError::AgentMismatch.into()),
            ("ERR", "ALREADY_TERMINATED") => Err(TransportError::ReplyAlreadyPublished.into()),
            _ => anyhow::bail!("unexpected publish script reply: {status} {value}"),
        }
    }

    pub(crate) async fn read(
        &self,
        id: &str,
        after: StreamId,
        config: Config,
    ) -> anyhow::Result<Vec<Event>> {
        let mut con = self.redis.clone();
        let rows: Vec<(String, Vec<String>)> = READ_SCRIPT
            .key(self.stream_key(id))
            .arg(after.ms.to_string())
            .arg(after.seq.to_string())
            .arg(config.event_retention_ms)
            .arg(config.read_limit)
            .invoke_async(&mut con)
            .await
            .context("read outlet stream events from redis")?;

        let mut events = Vec::with_capacity(rows.len());
        for (event_id, fields) in rows {
            let mut kind: Option<String> = None;
            let mut raw_payload: Option<String> = None;
            for pair in fields.as_chunks::<2>().0 {
                match pair[0].as_str() {
                    "kind" => kind = Some(pair[1].clone()),
                    "payload" => raw_payload = Some(pair[1].clone()),
                    _ => {}
                }
            }
            let kind = kind.context("stream entry missing kind field")?;
            let raw_payload = raw_payload.context("stream entry missing payload field")?;
            let payload: Value =
                serde_json::from_str(&raw_payload).context("parse stream entry payload")?;
            events.push(Event {
                id: event_id,
                kind,
                payload,
            });
        }
        Ok(events)
    }
}
