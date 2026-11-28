//! Where the ledger task spends its time. Opt-in: [`EngineConfig::profile`].
//!
//! The ledger is one task. It waits in one `select!`, handles the wake, then
//! does its upkeep. Each bucket below is wall time on that task, measured
//! with `std::time::Instant` around that part, in nanoseconds. Nothing is
//! sampled and no timer runs: the counters only grow while the engine runs,
//! and a reader takes the difference between two [`LedgerProfile::read`]s.
//! The top of the loop (the shutdown check, finding the next due time) falls
//! in no bucket, so the buckets add up to a little less than the task's time.
//!
//! | | |
//! | --- | --- |
//! | key | none: one set per engine |
//! | scope | the engine's ledger task writes; anyone holding the `Arc` reads |
//! | lifetime | the engine's run; never reset |
//! | bound | fixed: fourteen `u64` counters |
//! | cleared by | nobody (monotonic) |
//!
//! [`EngineConfig::profile`]: super::config::EngineConfig::profile

use std::sync::atomic::{AtomicU64, Ordering};

/// The counters the ledger adds to. Read them with [`LedgerProfile::read`].
#[derive(Debug, Default)]
pub struct LedgerProfile {
    /// Waiting in `select!`: nothing received, landed, read or due.
    pub idle_ns: AtomicU64,
    /// A received batch applied to `State`: `begin`, then every op.
    pub state_ns: AtomicU64,
    /// `State::take` after a received batch.
    pub take_ns: AtomicU64,
    /// `route` after a received batch: sends handed to connection buffers,
    /// records queued for the journal, connections that could not take a send closed.
    pub route_ns: AtomicU64,
    /// A journal flight landed: gated sends released, the next batch's state.
    pub landed_ns: AtomicU64,
    /// The wheel's earliest time came: lease ends, delays, their routing.
    pub due_ns: AtomicU64,
    /// Payload reads, checkpoint answers, chores, and their routing.
    pub other_ns: AtomicU64,
    /// After every wake: checkpoint tending, launching the next flight, the gauge.
    pub upkeep_ns: AtomicU64,
    /// Times `select!` returned.
    pub wakes: AtomicU64,
    /// Received batches (`recv_many` returned at least one op).
    pub batches: AtomicU64,
    /// Ops in those batches.
    pub ops: AtomicU64,
    /// The largest received batch.
    pub batch_max: AtomicU64,
    /// Sends `route` handled, from every caller (handed or held).
    pub sends: AtomicU64,
    /// Journal flights launched.
    pub flights: AtomicU64,
}

/// One reading of [`LedgerProfile`]: plain numbers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LedgerTimes {
    pub idle_ns: u64,
    pub state_ns: u64,
    pub take_ns: u64,
    pub route_ns: u64,
    pub landed_ns: u64,
    pub due_ns: u64,
    pub other_ns: u64,
    pub upkeep_ns: u64,
    pub wakes: u64,
    pub batches: u64,
    pub ops: u64,
    pub batch_max: u64,
    pub sends: u64,
    pub flights: u64,
}

impl LedgerProfile {
    /// The counters now. Each is read on its own (`Relaxed`), so a reading
    /// taken while the engine runs can mix two neighbouring wakes.
    pub fn read(&self) -> LedgerTimes {
        let get = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        LedgerTimes {
            idle_ns: get(&self.idle_ns),
            state_ns: get(&self.state_ns),
            take_ns: get(&self.take_ns),
            route_ns: get(&self.route_ns),
            landed_ns: get(&self.landed_ns),
            due_ns: get(&self.due_ns),
            other_ns: get(&self.other_ns),
            upkeep_ns: get(&self.upkeep_ns),
            wakes: get(&self.wakes),
            batches: get(&self.batches),
            ops: get(&self.ops),
            batch_max: get(&self.batch_max),
            sends: get(&self.sends),
            flights: get(&self.flights),
        }
    }
}

impl LedgerTimes {
    /// Every bucket but `idle_ns`.
    pub fn busy_ns(&self) -> u64 {
        self.state_ns + self.take_ns + self.route_ns + self.landed_ns + self.due_ns + self.other_ns + self.upkeep_ns
    }

    /// What happened between `earlier` and this reading. `batch_max` is kept
    /// as read (a maximum has no difference).
    pub fn since(&self, earlier: &LedgerTimes) -> LedgerTimes {
        LedgerTimes {
            idle_ns: self.idle_ns - earlier.idle_ns,
            state_ns: self.state_ns - earlier.state_ns,
            take_ns: self.take_ns - earlier.take_ns,
            route_ns: self.route_ns - earlier.route_ns,
            landed_ns: self.landed_ns - earlier.landed_ns,
            due_ns: self.due_ns - earlier.due_ns,
            other_ns: self.other_ns - earlier.other_ns,
            upkeep_ns: self.upkeep_ns - earlier.upkeep_ns,
            wakes: self.wakes - earlier.wakes,
            batches: self.batches - earlier.batches,
            ops: self.ops - earlier.ops,
            batch_max: self.batch_max,
            sends: self.sends - earlier.sends,
            flights: self.flights - earlier.flights,
        }
    }
}
