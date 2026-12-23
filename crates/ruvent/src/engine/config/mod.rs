//! What the engine is told at start.
//!
//! Nothing here is policy about events. Retry limits, dead letters, expiry,
//! ordering and back-pressure belong to the workers and proxies (requirement
//! 6, plan 9.15); the server counts failures and never acts on the count.
//!
//! Every value of the plan's chapter 8 that is left is a field here with its
//! default, not a constant (v4.6).

mod limits;

pub use crate::snapshot::SnapshotConfig;
pub use limits::{MemoryConfig, ProducerConfig};
use std::collections::HashMap;
use std::time::Duration;

/// What a credential may be granted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Method {
    /// `Register` of a claimable event.
    RegisterClaimable,
    /// `Register` of a dispatch event, from a production or a work connection.
    RegisterDispatch,
    /// `Join` and explicit `Claim`.
    Claim,
    /// `Complete`, `Extend`, `Release`.
    Complete,
    Delete,
    Subscribe,
    Unsubscribe,
    /// `Stats` and `Drain` (2.11).
    Operate,
}

impl Method {
    pub const ALL: [Method; 8] = [Method::RegisterClaimable, Method::RegisterDispatch, Method::Claim, Method::Complete, Method::Delete, Method::Subscribe, Method::Unsubscribe, Method::Operate];
}

/// What one service credential may do: its methods, nothing narrower.
/// Channels and types do not matter — a channel is an id, and knowing it is
/// what lets a connection name it. A deployment that needs separate scopes
/// runs separate servers (plan 9.15).
#[derive(Clone, Debug)]
pub struct Grant {
    pub methods: Vec<Method>,
}

impl Grant {
    /// Every method.
    pub fn all() -> Self {
        Grant { methods: Method::ALL.to_vec() }
    }

    pub fn allows(&self, method: Method) -> bool {
        self.methods.contains(&method)
    }
}

/// Grants by credential name. `None` in [`EngineConfig::grants`] means every
/// credential may do everything (an embedded engine with in-process workers).
pub type Grants = HashMap<String, Grant>;

#[derive(Clone, Debug)]
pub struct EngineConfig {
    /// Most operations applied before what they produced goes out.
    pub batch_max: usize,
    /// Capacity of the operation inbox. Callers wait when it is full.
    pub inbox: usize,
    /// Capacity of each connection's send buffer. A connection whose buffer is
    /// full when the engine hands it something is disconnected; the
    /// connection owner bounds it in bytes before that (S7).
    pub outbound: usize,
    /// Most entries in a subscription backlog or a worker candidate page.
    pub backlog_page: usize,
    pub grants: Option<Grants>,
    pub snapshot: Option<SnapshotConfig>,
    /// B4, S15: the producer sequence table.
    pub producers: ProducerConfig,
    /// S20: a closed connection's fully written assignments are due at most
    /// this long after the close.
    pub reconnect_grace: Duration,
    /// S10: most follow-ups one completion may register.
    pub max_follow_ups: usize,
    /// S5, S22: managed memory and what happens when it is full.
    pub memory: MemoryConfig,
    /// B24: entries in each top-K list of `Stats`.
    pub stats_top: usize,
    /// Counts where the ledger task spends its time ([`crate::engine::profile`]),
    /// read with `Engine::ledger_profile`. Off: no clock is read.
    pub profile: bool,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            batch_max: 2048,
            inbox: 65_536,
            outbound: 65_536,
            backlog_page: 1024,
            grants: None,
            snapshot: None,
            producers: ProducerConfig::default(),
            reconnect_grace: Duration::from_secs(3),
            max_follow_ups: 1024,
            memory: MemoryConfig::default(),
            stats_top: 16,
            profile: false,
        }
    }
}
