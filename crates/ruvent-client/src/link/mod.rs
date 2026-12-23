//! One connection to one server, below the role logic: calls go out as they
//! are (the line numbers them), everything the server sends comes back in
//! order. Two ways to reach a server, behind one [`Connector`]:
//!
//! * [`Tcp`]: a socket and wire v7 ([`crate::remote::open_raw`]);
//! * `Local` (the `local` feature): an engine in this process, for
//!   tests and embedded use. The same producer, worker and
//!   observer run on either.
//!
//! [`Conn`] normalises the one thing the two paths say differently: an
//! assignment's `until`. Over TCP the server writes the lease left at the
//! moment it starts writing; in-process the engine hands over the absolute
//! uptime. A [`Conn`] always carries the lease left, in ms, when it arrived.

use crate::remote::{self, Options};
use async_trait::async_trait;
use ruvent_contract::{Hello, Link, Outbound, Welcome};
use std::io;
use std::sync::Arc;
use tokio::sync::mpsc;

#[cfg(feature = "local")]
mod local;
#[cfg(feature = "local")]
pub use local::Local;
mod outbox;
pub(crate) use outbox::Outbox;

/// One welcomed connection.
pub struct Conn {
    pub link: Arc<dyn Link>,
    /// Ends after `Bye` or when the connection closes.
    pub outbound: mpsc::Receiver<Outbound>,
    pub welcome: Welcome,
    /// What the server implements.
    pub features: u64,
}

/// Opens connections to servers named by their address in the server list.
#[async_trait]
pub trait Connector: Send + Sync + 'static {
    /// Says `hello` to `server` and waits for `Welcome`. A `Bye` instead is an
    /// error carrying [`crate::remote::Refused`].
    async fn open(&self, server: &str, hello: Hello) -> io::Result<Conn>;
}

/// Servers over TCP, all with one service credential's token.
pub struct Tcp {
    token: String,
    options: Options,
}

impl Tcp {
    pub fn new(token: impl Into<String>) -> Self {
        Tcp { token: token.into(), options: Options::default() }
    }

    pub fn with_options(mut self, options: Options) -> Self {
        self.options = options;
        self
    }
}

#[async_trait]
impl Connector for Tcp {
    async fn open(&self, server: &str, hello: Hello) -> io::Result<Conn> {
        let raw = remote::open_raw(server, &self.token, hello, self.options).await?;
        Ok(Conn { link: raw.link, outbound: raw.outbound, welcome: raw.welcome, features: raw.features })
    }
}
