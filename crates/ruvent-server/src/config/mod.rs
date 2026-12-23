//! The server binary's JSON configuration.
//!
//! ```json
//! {
//!   "listen": "127.0.0.1:7400",
//!   "credentials": [
//!     { "name": "workers", "token": "…", "methods": ["claim", "complete", "register_dispatch"] },
//!     { "name": "ops", "token": "…", "methods": ["operate"] }
//!   ],
//!   "memory": { "limit": 8589934592 },
//!   "connection": { "keepalive": { "idle_ms": 15000 } }
//! }
//! ```
//!
//! Everything but `listen` and `credentials` has a default, and every
//! default is the engine's or the server's own (plan chapter 8). A credential without `methods`
//! may use all eight. A grant is methods and nothing narrower; channels and
//! types appear nowhere but in the snapshot's choice (plan 9.15). The
//! sections and their keys are in the crate's README.

use crate::connection::socket::Keepalive;
use crate::connection::{Credentials, ServerOptions};
use ruvent::{EngineConfig, Grant, Grants, MemoryConfig, Method, ProducerConfig, SnapshotConfig};
use serde::Deserialize;
use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Address to listen on, `host:port`.
    pub listen: String,
    pub credentials: Vec<CredentialConfig>,
    #[serde(default)]
    pub engine: EngineJson,
    #[serde(default)]
    pub producers: ProducersJson,
    #[serde(default)]
    pub memory: MemoryJson,
    #[serde(default)]
    pub connection: ConnectionJson,
    #[serde(default)]
    pub snapshot: Option<SnapshotJson>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialConfig {
    pub name: String,
    pub token: String,
    /// Method names: `register_claimable`, `register_dispatch`, `claim`,
    /// `complete`, `delete`, `subscribe`, `unsubscribe`, `operate`. Absent: all.
    #[serde(default)]
    pub methods: Option<Vec<String>>,
}

/// `EngineConfig`'s scalar fields.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineJson {
    pub batch_max: Option<usize>,
    pub inbox: Option<usize>,
    /// Each connection's engine-side buffer, in messages. The connection
    /// owner empties it as it fills and bounds what it holds in bytes (`connection.unsent`).
    pub outbound: Option<usize>,
    pub backlog_page: Option<usize>,
    /// S20: a closed connection's written assignments are due this long after the close.
    pub reconnect_grace_ms: Option<u64>,
    /// S10.
    pub max_follow_ups: Option<usize>,
    /// B24.
    pub stats_top: Option<usize>,
}

/// B4, S15.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProducersJson {
    pub linger_ms: Option<u64>,
    pub linger_max_ms: Option<u64>,
    pub max_entries: Option<usize>,
    pub entry_bytes: Option<u64>,
}

/// S5, S22.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryJson {
    pub limit: Option<u64>,
    pub reserve: Option<f64>,
    pub high_watermark: Option<f64>,
    pub slot_bytes: Option<u64>,
    pub depth_target: Option<u64>,
}

/// `ServerOptions`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectionJson {
    /// B13.
    pub max_body: Option<usize>,
    /// S11.
    pub inline: Option<usize>,
    /// S11.
    pub direct: Option<usize>,
    pub handshake_ms: Option<u64>,
    /// S7.
    pub unsent: Option<u64>,
    /// S20: the deadline of a staged close.
    pub close_ms: Option<u64>,
    pub batch: Option<usize>,
    /// S13.
    #[serde(default)]
    pub keepalive: KeepaliveJson,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeepaliveJson {
    pub idle_ms: Option<u64>,
    pub interval_ms: Option<u64>,
    pub retries: Option<u32>,
    pub user_timeout_ms: Option<u64>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotJson {
    pub directory: PathBuf,
    /// The types to collect, on every channel. Empty or absent: every type.
    #[serde(default)]
    pub types: Vec<u16>,
    #[serde(default)]
    pub max_events: Option<usize>,
    #[serde(default)]
    pub max_age_ms: Option<u64>,
    #[serde(default)]
    pub buffer: Option<usize>,
}

fn method(name: &str) -> Result<Method, String> {
    Ok(match name {
        "register_claimable" => Method::RegisterClaimable,
        "register_dispatch" => Method::RegisterDispatch,
        "claim" => Method::Claim,
        "complete" => Method::Complete,
        "delete" => Method::Delete,
        "subscribe" => Method::Subscribe,
        "unsubscribe" => Method::Unsubscribe,
        "operate" => Method::Operate,
        other => return Err(format!("unknown method {other:?}")),
    })
}

fn ms(value: Option<u64>, default: Duration) -> Duration {
    value.map_or(default, Duration::from_millis)
}

fn fraction(name: &str, value: Option<f64>, default: f64) -> Result<f64, String> {
    let value = value.unwrap_or(default);
    if !(0.0..=1.0).contains(&value) {
        return Err(format!("{name} {value}: expected a fraction between 0 and 1"));
    }
    Ok(value)
}

impl Config {
    pub fn from_json(text: &str) -> Result<Config, String> {
        serde_json::from_str(text).map_err(|error| format!("configuration: {error}"))
    }

    fn grants(&self) -> Result<Grants, String> {
        if self.credentials.is_empty() {
            return Err("at least one credential is needed, or nobody can connect".into());
        }
        let mut names = HashSet::new();
        let mut tokens = HashSet::new();
        let mut grants = Grants::new();
        for credential in &self.credentials {
            if credential.token.is_empty() {
                return Err(format!("credential {:?} has an empty token", credential.name));
            }
            if !names.insert(credential.name.as_str()) {
                return Err(format!("credential {:?} is listed twice", credential.name));
            }
            if !tokens.insert(credential.token.as_str()) {
                return Err(format!("two credentials share the token of {:?}", credential.name));
            }
            let methods = match &credential.methods {
                Some(methods) => methods.iter().map(|name| method(name)).collect::<Result<Vec<_>, _>>()?,
                None => Method::ALL.to_vec(),
            };
            grants.insert(credential.name.clone(), Grant { methods });
        }
        Ok(grants)
    }

    /// The engine configuration this file describes.
    pub fn engine_config(&self) -> Result<EngineConfig, String> {
        let defaults = EngineConfig::default();
        let snapshot = self.snapshot.as_ref().map(|snapshot| {
            let mut config = SnapshotConfig::new(snapshot.directory.clone(), snapshot.types.clone());
            if let Some(max_events) = snapshot.max_events {
                config.max_events = max_events;
            }
            if let Some(max_age_ms) = snapshot.max_age_ms {
                config.max_age = Duration::from_millis(max_age_ms);
            }
            if let Some(buffer) = snapshot.buffer {
                config.buffer = buffer;
            }
            config
        });
        let engine = &self.engine;
        let p = &self.producers;
        let producers = ProducerConfig {
            linger: ms(p.linger_ms, defaults.producers.linger),
            linger_max: ms(p.linger_max_ms, defaults.producers.linger_max),
            max_entries: p.max_entries.unwrap_or(defaults.producers.max_entries),
            entry_bytes: p.entry_bytes.unwrap_or(defaults.producers.entry_bytes),
        };
        let m = &self.memory;
        let d = &defaults.memory;
        let memory = MemoryConfig {
            limit: m.limit.or(d.limit),
            reserve: fraction("memory.reserve", m.reserve, d.reserve)?,
            high_watermark: fraction("memory.high_watermark", m.high_watermark, d.high_watermark)?,
            slot_bytes: m.slot_bytes.unwrap_or(d.slot_bytes),
            depth_target: m.depth_target.unwrap_or(d.depth_target),
        };
        Ok(EngineConfig {
            batch_max: engine.batch_max.unwrap_or(defaults.batch_max),
            inbox: engine.inbox.unwrap_or(defaults.inbox),
            outbound: engine.outbound.unwrap_or(defaults.outbound),
            backlog_page: engine.backlog_page.unwrap_or(defaults.backlog_page),
            grants: Some(self.grants()?),
            snapshot,
            producers,
            reconnect_grace: ms(engine.reconnect_grace_ms, defaults.reconnect_grace),
            max_follow_ups: engine.max_follow_ups.unwrap_or(defaults.max_follow_ups),
            memory,
            stats_top: engine.stats_top.unwrap_or(defaults.stats_top),
            // The server has no way to read the counters out yet (`Engine::ledger_profile`).
            profile: defaults.profile,
        })
    }

    pub fn credentials(&self) -> Result<Credentials, String> {
        self.grants()?;
        Ok(Credentials::new(self.credentials.iter().map(|credential| (credential.name.clone(), credential.token.clone()))))
    }

    pub fn options(&self) -> ServerOptions {
        let defaults = ServerOptions::default();
        let c = &self.connection;
        let k = &c.keepalive;
        ServerOptions {
            max_body: c.max_body.unwrap_or(defaults.max_body),
            inline: c.inline.unwrap_or(defaults.inline),
            direct: c.direct.unwrap_or(defaults.direct),
            handshake: ms(c.handshake_ms, defaults.handshake),
            unsent: c.unsent.unwrap_or(defaults.unsent),
            close: ms(c.close_ms, defaults.close),
            keepalive: Keepalive {
                idle: ms(k.idle_ms, defaults.keepalive.idle),
                interval: ms(k.interval_ms, defaults.keepalive.interval),
                retries: k.retries.unwrap_or(defaults.keepalive.retries),
                user_timeout: ms(k.user_timeout_ms, defaults.keepalive.user_timeout),
            },
            batch: c.batch.unwrap_or(defaults.batch),
            features: defaults.features,
        }
    }
}

#[cfg(test)]
mod tests;
