//! The event server's engine: one task owns the ledger; connections talk to
//! it with [`Call`]s and read [`Outbound`]s.
//!
//! ```text
//! connections ──Op──► inbox ──recv_many──► State (single writer) ──Effects──┐
//!                                                                            ├─► send buffers (try_send; full = disconnect)
//!                                          snapshot collector ◄── try_send ──┘
//!                          timing wheel ──(earliest due only)──► State
//! ```
//!
//! The engine never waits on a socket or a disk. It waits on the inbox and
//! the earliest lease end or visibility time in the ledger's wheel — one
//! one-shot sleep to that time, none when the wheel is empty.
//!
//! Everything it holds is in memory. An engine that stops, for whatever
//! reason, forgets every event, claim and producer sequence, and the next one
//! starts empty under a new server id. Keeping a record of work that must
//! outlive the server is the producers' and workers' business.
//!
//! The clock is the time since the engine started, in ms.

pub mod config;
mod gauge;
pub mod ops;
pub mod profile;
pub mod state;

use crate::envelope::{EventId, WorkerId};
use crate::snapshot::{Collector, SnapshotStats};
use config::EngineConfig;
use gauge::Gauge;
use ops::{Call, Hello, Outbound, Pressure, SessionId};
use profile::LedgerProfile;
use state::{Effects, FastMap, IdSource, State, V7};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};

/// Why the engine stopped, when it was not asked to.
#[derive(Clone, Debug)]
pub struct EngineError(pub Arc<str>);

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for EngineError {}

pub use ruvent_contract::Closed;

enum Op {
    Open { session: SessionId, hello: Hello, out: mpsc::Sender<Outbound>, max_body: usize },
    Close { session: SessionId, unwritten: Vec<EventId> },
    Call { session: SessionId, call: Call },
    Drain,
    Shutdown { done: oneshot::Sender<()> },
}

type Stop = Option<Result<(), EngineError>>;

/// The time since the engine started.
#[derive(Clone, Copy)]
struct Clock {
    epoch: tokio::time::Instant,
}

impl Clock {
    fn now(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}

/// A handle to a running engine. Cheap to clone.
#[derive(Clone)]
pub struct Engine {
    ops: mpsc::Sender<Op>,
    next_session: Arc<AtomicU64>,
    stopped: watch::Receiver<Stop>,
    outbound: usize,
    snapshot: Option<Arc<SnapshotStats>>,
    clock: Clock,
    generation: u32,
    server_id: [u8; 16],
    gauge: Arc<Gauge>,
    profile: Option<Arc<LedgerProfile>>,
}

/// One connection to the engine, below the client API: send calls, read
/// [`Outbound`] in order. Dropping it closes the connection with every
/// assignment counted as written.
pub struct Session {
    pub id: SessionId,
    ops: mpsc::Sender<Op>,
    closed: bool,
}

impl Session {
    /// Hands a call to the engine. Waits only while the engine's inbox is full.
    pub async fn call(&self, call: Call) -> Result<(), Closed> {
        self.ops.send(Op::Call { session: self.id, call }).await.map_err(|_| Closed)
    }

    /// Closes the connection. `unwritten` are the event ids of assignments the
    /// connection owner had not finished writing to the socket: they go back
    /// to waiting at once (2.4).
    pub async fn close(mut self, unwritten: Vec<EventId>) {
        self.closed = true;
        let _ = self.ops.send(Op::Close { session: self.id, unwritten }).await;
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        if !self.closed {
            // Best effort. If the inbox is full the engine still finds out at
            // the next thing it hands this connection, whose buffer is gone.
            let _ = self.ops.try_send(Op::Close { session: self.id, unwritten: Vec::new() });
        }
    }
}

impl Engine {
    /// Starts an empty engine on the current runtime.
    pub async fn start(config: EngineConfig) -> Engine {
        Self::start_with(config, Box::new(V7)).await
    }

    /// [`Engine::start`] with a chosen source of fresh ids. For tests that need
    /// to force an id collision; production uses UUIDv7.
    pub async fn start_with(config: EngineConfig, ids: Box<dyn IdSource>) -> Engine {
        let state = State::new(&config, ids);
        let clock = Clock { epoch: tokio::time::Instant::now() };
        let collector = config.snapshot.clone().map(Collector::spawn);
        let snapshot = collector.as_ref().map(|collector| collector.stats.clone());
        let (ops, inbox) = mpsc::channel(config.inbox.max(1));
        let (stop, stopped) = watch::channel(None);
        let generation = state.generation();
        let server_id = state.server_id();
        let gauge = Arc::new(Gauge::default());
        gauge.set(state.pressure());
        let profile = config.profile.then(|| Arc::new(LedgerProfile::default()));
        let core = Core { state, inbox, conns: FastMap::default(), batch_max: config.batch_max.max(1), collector, clock, stop, shutdown: Vec::new(), gauge: gauge.clone(), profile: profile.clone() };
        tokio::spawn(core.run());
        Engine { ops, next_session: Arc::new(AtomicU64::new(1)), stopped, outbound: config.outbound.max(1), snapshot, clock, generation, server_id, gauge, profile }
    }

    /// Opens a connection. Its first message is `Welcome`, or `Bye`.
    pub async fn open(&self, hello: Hello) -> Result<(Session, mpsc::Receiver<Outbound>), Closed> {
        self.open_with_body_limit(hello, usize::MAX).await
    }

    /// Opens a connection whose candidate listings and explicit claims must
    /// fit the transport's payload limit. An event at the limit fits.
    pub async fn open_with_body_limit(&self, hello: Hello, max_body: usize) -> Result<(Session, mpsc::Receiver<Outbound>), Closed> {
        let session = self.next_session.fetch_add(1, Ordering::Relaxed);
        let (out, rx) = mpsc::channel(self.outbound);
        self.ops.send(Op::Open { session, hello, out, max_body }).await.map_err(|_| Closed)?;
        Ok((Session { id: session, ops: self.ops.clone(), closed: false }, rx))
    }

    /// Starts draining without an operator connection: what `Call::Drain`
    /// does, asked by the process that owns the engine (a server shutting
    /// down, 2.8). New production connections are sent away; every open one
    /// gets its final `Committed`, then `Bye{draining}`.
    pub async fn drain(&self) -> Result<(), Closed> {
        self.ops.send(Op::Drain).await.map_err(|_| Closed)
    }

    /// Stops accepting calls, ends every connection and waits until the engine
    /// is gone. What it held is forgotten.
    pub async fn shutdown(&self) -> Result<(), EngineError> {
        let (done, wait) = oneshot::channel();
        if self.ops.send(Op::Shutdown { done }).await.is_ok() {
            let _ = wait.await;
        }
        self.stopped().await
    }

    /// The operational snapshot's counters, if one is configured.
    pub fn snapshot_stats(&self) -> Option<Arc<SnapshotStats>> {
        self.snapshot.clone()
    }

    /// Where the ledger task spends its time, if `EngineConfig::profile` is on.
    pub fn ledger_profile(&self) -> Option<Arc<LedgerProfile>> {
        self.profile.clone()
    }

    /// The time since the engine started, in ms: the clock of `Assignment::until`.
    pub fn uptime(&self) -> u64 {
        self.clock.now()
    }

    /// The generation of this run's work keys. Always 1: a run is told apart
    /// from the one before it by [`Engine::server_id`].
    pub fn generation(&self) -> u32 {
        self.generation
    }

    /// This run's id, fresh at every start.
    pub fn server_id(&self) -> [u8; 16] {
        self.server_id
    }

    /// Memory after the last ledger batch (2.6).
    pub fn pressure(&self) -> Pressure {
        self.gauge.get()
    }

    /// Resolves when the engine stops: `Ok` after a shutdown, `Err` with the
    /// reason when it stopped on its own.
    pub async fn stopped(&self) -> Result<(), EngineError> {
        let mut stopped = self.stopped.clone();
        let outcome = match stopped.wait_for(Option::is_some).await {
            Ok(state) => state.clone().unwrap_or(Ok(())),
            Err(_) => Err(EngineError("the engine task ended without saying why".into())),
        };
        outcome
    }
}

/// The earliest due time in the ledger; never resolves when there is none.
async fn due(after: Option<u64>) {
    match after {
        Some(millis) => tokio::time::sleep(Duration::from_millis(millis)).await,
        None => std::future::pending().await,
    }
}

/// The event a message hands to a worker, and that worker's uuid.
fn assigned(message: &Outbound) -> Option<(EventId, WorkerId)> {
    match message {
        Outbound::Assign(assignment) | Outbound::Claimed { assignment, .. } => assignment.event.worker.map(|worker| (assignment.event.id, worker)),
        _ => None,
    }
}

struct Core {
    state: State,
    inbox: mpsc::Receiver<Op>,
    /// Each open connection's send buffer.
    ///
    /// | key | session id |
    /// | --- | --- |
    /// | lifetime | from `Open` to `Close`, or until a send finds the buffer full or gone |
    /// | bound | open connections |
    /// | cleared by | `Core::apply` on `Close`, `Core::route` |
    conns: FastMap<SessionId, mpsc::Sender<Outbound>>,
    batch_max: usize,
    collector: Option<Collector>,
    clock: Clock,
    stop: watch::Sender<Stop>,
    shutdown: Vec<oneshot::Sender<()>>,
    gauge: Arc<Gauge>,
    /// Time counters (`EngineConfig::profile`); `None`: no clock is read.
    profile: Option<Arc<LedgerProfile>>,
}

impl Core {
    async fn run(mut self) {
        let mut batch = Vec::with_capacity(self.batch_max);
        while self.shutdown.is_empty() {
            let after = self.state.next_due().map(|at| at.saturating_sub(self.clock.now()));
            let waited = self.mark();
            let received = tokio::select! {
                biased;
                received = self.inbox.recv_many(&mut batch, self.batch_max) => Some(received),
                () = due(after) => None,
            };
            let woke = self.lap(waited, |profile| &profile.idle_ns);
            if let Some(profile) = &self.profile {
                profile.wakes.fetch_add(1, Ordering::Relaxed);
            }
            let handled = match received {
                // Every handle and every connection is gone.
                Some(0) => break,
                Some(_) => {
                    self.apply(&mut batch);
                    self.mark()
                }
                None => {
                    self.state.begin(self.clock.now());
                    let effects = self.state.take();
                    self.route(effects);
                    self.lap(woke, |profile| &profile.due_ns)
                }
            };
            self.gauge.set(self.state.pressure());
            self.lap(handled, |profile| &profile.upkeep_ns);
        }
        self.conns.clear();
        // The collector writes its last unit once its sender is gone.
        if let Some(collector) = self.collector.take() {
            drop(collector.sender);
            let _ = collector.task.await;
        }
        for done in self.shutdown.drain(..) {
            let _ = done.send(());
        }
        let _ = self.stop.send(Some(Ok(())));
    }

    fn apply(&mut self, batch: &mut Vec<Op>) {
        let started = self.mark();
        if let Some(profile) = &self.profile {
            profile.batches.fetch_add(1, Ordering::Relaxed);
            profile.ops.fetch_add(batch.len() as u64, Ordering::Relaxed);
            profile.batch_max.fetch_max(batch.len() as u64, Ordering::Relaxed);
        }
        self.state.begin(self.clock.now());
        for op in batch.drain(..) {
            match op {
                Op::Open { session, hello, out, max_body } => {
                    self.conns.insert(session, out);
                    self.state.open_with_body_limit(session, hello, max_body);
                }
                Op::Close { session, unwritten } => {
                    self.conns.remove(&session);
                    self.state.close(session, &unwritten);
                }
                Op::Call { session, call } => self.state.call(session, call),
                Op::Drain => self.state.start_drain(),
                Op::Shutdown { done } => self.shutdown.push(done),
            }
        }
        let applied = self.lap(started, |profile| &profile.state_ns);
        let effects = self.state.take();
        let taken = self.lap(applied, |profile| &profile.take_ns);
        self.route(effects);
        self.lap(taken, |profile| &profile.route_ns);
    }

    /// The time now, if the ledger is profiled.
    fn mark(&self) -> Option<std::time::Instant> {
        self.profile.as_ref().map(|_| std::time::Instant::now())
    }

    /// Adds the time since `since` to one bucket; returns the time now.
    fn lap(&self, since: Option<std::time::Instant>, bucket: fn(&LedgerProfile) -> &AtomicU64) -> Option<std::time::Instant> {
        let (Some(profile), Some(since)) = (&self.profile, since) else { return None };
        let now = std::time::Instant::now();
        bucket(profile).fetch_add(u64::try_from(now.duration_since(since).as_nanos()).unwrap_or(u64::MAX), Ordering::Relaxed);
        Some(now)
    }

    /// Hands every message to its connection without waiting. A full or closed
    /// buffer disconnects it: that is the connection's signal that it lost
    /// messages. The assignments it did not get go back to waiting at once.
    fn route(&mut self, mut effects: Effects) {
        loop {
            if let Some(profile) = &self.profile {
                profile.sends.fetch_add(effects.sends.len() as u64, Ordering::Relaxed);
            }
            let mut dropped: Vec<SessionId> = Vec::new();
            let mut unsent: Vec<(EventId, WorkerId)> = Vec::new();
            for send in effects.sends {
                let Some(out) = self.conns.get(&send.session) else {
                    unsent.extend(send.message.as_ref().and_then(assigned));
                    continue;
                };
                let Some(message) = send.message else {
                    self.conns.remove(&send.session);
                    continue;
                };
                if let Err(refused) = out.try_send(message) {
                    unsent.extend(assigned(&refused.into_inner()));
                    self.conns.remove(&send.session);
                    dropped.push(send.session);
                }
            }
            if let Some(collector) = &self.collector {
                for event in effects.observed {
                    if collector.sender.try_send(event).is_err() {
                        collector.stats.dropped.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            if dropped.is_empty() && unsent.is_empty() {
                return;
            }
            // What the closed connections change in the ledger is routed like
            // any other batch.
            self.state.begin(self.clock.now());
            for session in dropped {
                self.state.close(session, &[]);
            }
            self.state.unsent(&unsent);
            effects = self.state.take();
        }
    }
}
