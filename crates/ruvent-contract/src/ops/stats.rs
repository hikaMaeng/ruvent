//! The answer to `Stats` (2.8, B24): values copied out of the ledger when asked.
//! Nothing is reported periodically.

use crate::envelope::Channel;

/// Counters since the engine started. They only grow.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// Sequenced operations at or below the producer's last applied number, dropped.
    pub retransmits: u64,
    /// Registrations dropped because an active event had the id and the same digest.
    pub duplicates: u64,
    /// Completions, extensions and releases that named no current claim (the event and the worker did not both match).
    pub stale: u64,
    /// Leases that ran out.
    pub reclaimed: u64,
    /// Faults of any kind, told or not.
    pub faults: u64,
    /// Claimable registrations not taken because the memory budget was full.
    pub overloaded: u64,
}

/// Memory as of the last ledger batch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Pressure {
    /// Managed memory in use.
    pub memory_used: u64,
    /// The limit minus the reserve: past it no claimable registration is taken.
    pub memory_budget: u64,
    pub memory_limit: u64,
}

/// One type in the top-K by waiting events.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypeStat {
    pub event_type: u16,
    /// Waiting events.
    pub waiting: u64,
    /// Age in ms of its oldest waiting event (by registration time).
    pub oldest_ms: u64,
}

/// A (channel, type) with waiting events and no join that selects it: nobody will take them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdleLane {
    pub channel: Channel,
    pub event_type: u16,
    pub waiting: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Events waiting in a lane.
    pub waiting: u64,
    /// Events delayed until a visibility time.
    pub delayed: u64,
    /// Events claimed.
    pub claimed: u64,
    /// Age in ms of the oldest waiting event.
    pub oldest_ms: u64,
    /// Managed memory in use, the budget (limit − reserve) and the limit, in bytes.
    pub memory_used: u64,
    pub memory_budget: u64,
    pub memory_limit: u64,
    /// Events the budget holds at the configured metadata size, and the target (S22).
    pub depth_capacity: u64,
    pub depth_target: u64,
    pub draining: bool,
    pub counters: Counters,
    pub types: Vec<TypeStat>,
    pub idle_lanes: Vec<IdleLane>,
}
