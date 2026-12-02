//! Envelopes, session operations and client methods shared by ruvent transports.

pub mod envelope;
pub mod methods;
pub mod names;
pub mod ops;

pub use async_trait::async_trait;
pub use bytes::Bytes;
pub use envelope::{Channel, Envelope, EventId, Kind, ProducerId, WorkKey, WorkerId, SERVER_TYPE};
pub use methods::{client, Backlog, CandidatePage, Client, ConnectError, Demux, Inbox, Incoming, Link, Methods};
pub use names::Name;
pub use ops::{
    delete_outcome, Assignment, ByeReason, Call, Candidate, Counters, DeleteFailure, FaultKind, Hello, IdleLane, Outbound, Pressure, Refusal, Role, SessionId, Stats, TypeStat, Welcome, MAX_CANDIDATES,
};

use std::fmt;

/// The engine is gone; nothing was sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Closed;

impl fmt::Display for Closed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the engine is closed")
    }
}

impl std::error::Error for Closed {}
