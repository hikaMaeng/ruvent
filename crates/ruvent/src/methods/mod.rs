//! Shared client operations and the in-process connection to an engine.

pub use ruvent_contract::methods::*;

use crate::engine::ops::{Call, Hello};
use crate::engine::{Closed, Engine, Session};
use async_trait::async_trait;
use std::sync::Arc;

struct Local {
    session: Session,
}

#[async_trait]
impl Link for Local {
    async fn send(&self, call: Call) -> Result<(), Closed> {
        self.session.call(call).await
    }
}

/// Connects in-process: the same operations, no socket. Returns once the
/// server answered `Hello`.
pub async fn connect(engine: &Engine, hello: Hello, inbox: usize) -> Result<(Client, Inbox), ConnectError> {
    let role = hello.role;
    let (session, mut outbound) = engine.open(hello).await.map_err(|_| ConnectError::Closed)?;
    let (client, demux, inbox) = client(Arc::new(Local { session }), role, inbox);
    tokio::spawn(async move {
        while let Some(message) = outbound.recv().await {
            if !demux.route(message).await {
                break;
            }
        }
        demux.close().await;
    });
    client.welcomed().await?;
    Ok((client, inbox))
}
