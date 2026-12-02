use super::{Conn, Connector};
use crate::remote::Refused;
use async_trait::async_trait;
use parking_lot::Mutex;
use ruvent::{Engine, Session};
use ruvent_contract::{Call, Closed, Hello, Link, Outbound};
use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use tokio::sync::mpsc;

/// Engines in this process by name. A name may be pointed at another engine
/// at any time (a restart): connections to the old one end with it.
///
/// | key | server name |
/// | --- | --- |
/// | scope | this connector |
/// | lifetime | `insert` ~ `remove` or the next `insert` under the name |
/// | bound | names inserted |
/// | cleared by | the caller |
pub struct Local {
    engines: Mutex<HashMap<String, Engine>>,
    /// Capacity of the channel a connection's messages arrive on.
    queue: usize,
}

impl Default for Local {
    fn default() -> Self {
        Local { engines: Mutex::default(), queue: 65_536 }
    }
}

impl Local {
    pub fn new() -> Self {
        Self::default()
    }

    /// Serves `name` from `engine` from now on.
    pub fn insert(&self, name: impl Into<String>, engine: Engine) {
        self.engines.lock().insert(name.into(), engine);
    }

    /// No engine answers `name` any more; new connections are refused.
    pub fn remove(&self, name: &str) -> Option<Engine> {
        self.engines.lock().remove(name)
    }
}

struct LocalLink {
    session: Session,
}

#[async_trait]
impl Link for LocalLink {
    async fn send(&self, call: Call) -> Result<(), Closed> {
        self.session.call(call).await
    }
}

/// The lease left at arrival, from the engine's absolute `until`.
fn arrived(message: Outbound, engine: &Engine) -> Outbound {
    match message {
        Outbound::Assign(mut assignment) => {
            assignment.until = assignment.until.saturating_sub(engine.uptime());
            Outbound::Assign(assignment)
        }
        Outbound::Claimed { req, mut assignment } => {
            assignment.until = assignment.until.saturating_sub(engine.uptime());
            Outbound::Claimed { req, assignment }
        }
        other => other,
    }
}

#[async_trait]
impl Connector for Local {
    async fn open(&self, server: &str, hello: Hello) -> io::Result<Conn> {
        let engine = self.engines.lock().get(server).cloned().ok_or_else(|| io::Error::new(io::ErrorKind::ConnectionRefused, format!("no engine is named {server}")))?;
        let (session, mut messages) = engine.open(hello).await.map_err(|_| io::Error::new(io::ErrorKind::ConnectionRefused, "the engine is closed"))?;
        let welcome = match messages.recv().await {
            Some(Outbound::Welcome(welcome)) => welcome,
            Some(Outbound::Bye(reason)) => return Err(Refused::error(reason)),
            Some(other) => return Err(io::Error::new(io::ErrorKind::InvalidData, format!("expected a welcome, got {other:?}"))),
            None => return Err(io::Error::new(io::ErrorKind::ConnectionReset, "the engine closed the connection")),
        };
        let (sink, outbound) = mpsc::channel(self.queue.max(1));
        tokio::spawn(async move {
            while let Some(message) = messages.recv().await {
                let bye = matches!(message, Outbound::Bye(_));
                if sink.send(arrived(message, &engine)).await.is_err() || bye {
                    break;
                }
            }
        });
        Ok(Conn { link: Arc::new(LocalLink { session }), outbound, welcome, features: ruvent_protocol::features::ALL })
    }
}
