//! The worker joins each server to discover waiting events. It reserves a
//! service slot before claiming a candidate and starts the handler only after
//! the server grants that claim. Pending claims and running handlers share
//! the service's limit across all servers.
//!
//! Handlers can emit events while running and finish with a completion or
//! a release. Leases extend at half their duration. On reconnect the worker
//! resends unacknowledged completions and extends its existing runs. During
//! shutdown it stops claiming, gives handlers the configured grace period,
//! and releases unfinished work without increasing its failure count.

mod context;
mod extend;
mod handler;
mod pull;
mod run;
mod service;
mod shutdown;
pub mod windows;

pub use context::{Context, EmitError};
pub use handler::Retry;
pub use pull::Admission;
pub(crate) use service::Selection;
pub use service::Service;

use crate::line::backoff::Reconnect;
use crate::line::{Event, Line, Spec};
use crate::link::Connector;
use crate::producer::Producer;
use crate::servers::{Server, ServerList};
use crate::workline::{Completion, Request, WorkLine};
use handler::HandlerFn;
use parking_lot::Mutex;
use pull::{Action, Pull};
use ruvent_contract::{Assignment, ByeReason, Call, Closed, Envelope, EventId, Hello, Name, Outbound, Refusal, WorkerId};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::Instant;
use windows::Seat;

/// Every value is a field with its default (chapter 8).
#[derive(Clone, Debug)]
pub struct WorkerConfig {
    /// The credential an in-process connection runs under (over TCP the token decides).
    pub credential: String,
    /// S20.
    pub reconnect: Reconnect,
    /// S8: completion bytes per line before further completions are held.
    pub unacked_bytes: u64,
    /// How long running handlers may finish after a shutdown began.
    pub shutdown_grace: Duration,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        WorkerConfig { credential: String::new(), reconnect: Reconnect::default(), unacked_bytes: 64 << 20, shutdown_grace: Duration::from_secs(30) }
    }
}

/// Counters since start.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WorkerStats {
    /// Runs started.
    pub runs: u64,
    pub completed: u64,
    /// `Release{failed: false}` and `Release{failed: true}` from handlers and limits.
    pub released_later: u64,
    pub released_failed: u64,
    /// Unexpected push assignments returned by this pull worker.
    pub overflow: u64,
    /// Legacy push windows sent (zero for active-pull workers).
    pub windows: u64,
    /// Candidate queries issued, including continuation pages.
    pub candidate_queries: u64,
    /// Claims sent after reserving a service slot.
    pub claim_requests: u64,
    /// Candidate claims refused because another worker won or the event disappeared.
    pub claim_misses: u64,
    /// Malformed replies or unexpected refusals that required a new connection.
    pub protocol_errors: u64,
    /// Requests a server refused.
    pub refused: u64,
    /// Restarts noticed (`Welcome` with another server id or generation).
    pub restarts: u64,
}

/// One run's name: the server that assigned it and the event. (The claim is
/// the event and this worker's uuid; there is one run per claim.)
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct RunKey {
    pub server: Server,
    pub id: EventId,
}

/// How a run ended.
pub(crate) enum End {
    Complete(Vec<Envelope>),
    Release { delay: Duration, failed: bool },
}

/// What runs tell the worker, in order per run.
pub(crate) enum Message {
    Emit { key: RunKey, event: Envelope, done: oneshot::Sender<Result<(), Closed>> },
    Done { key: RunKey, end: End },
}

enum Command {
    Shutdown(oneshot::Sender<()>),
}

#[derive(Default)]
struct Counters {
    runs: AtomicU64,
    completed: AtomicU64,
    released_later: AtomicU64,
    released_failed: AtomicU64,
    overflow: AtomicU64,
    candidate_queries: AtomicU64,
    claim_requests: AtomicU64,
    claim_misses: AtomicU64,
    refused: AtomicU64,
    protocol_errors: AtomicU64,
    restarts: AtomicU64,
}

/// What a handle reads while the worker runs.
struct Shared {
    pulls: Mutex<Vec<(Name, Pull)>>,
    counters: Counters,
    refused: Mutex<Option<ByeReason>>,
}

/// Starts a worker: see [`Worker::builder`].
pub struct Builder {
    connector: Arc<dyn Connector>,
    servers: watch::Receiver<BTreeSet<Server>>,
    services: Vec<Service>,
    producer: Option<Producer>,
    config: WorkerConfig,
}

impl Builder {
    pub fn service(mut self, service: Service) -> Self {
        self.services.push(service);
        self
    }

    /// The producer [`Context::send`] registers through.
    pub fn producer(mut self, producer: Producer) -> Self {
        self.producer = Some(producer);
        self
    }

    pub fn config(mut self, config: WorkerConfig) -> Self {
        self.config = config;
        self
    }

    /// Starts connecting to every server. Returns at once.
    pub fn start(self) -> Worker {
        let pulls = self.services.iter().map(|service| (service.label(), Pull::new(service.slots, service.window_bytes))).collect();
        let shared = Arc::new(Shared { pulls: Mutex::new(pulls), counters: Counters::default(), refused: Mutex::default() });
        let (commands, command_rx) = mpsc::channel(4);
        let (messages, message_rx) = mpsc::channel(1024);
        let mut hello = Hello::worker(&self.config.credential);
        hello.acks = true;
        // The worker's uuid: every claim names it. One per worker, on every server.
        let worker = hello.producer.unwrap_or_else(|| EventId::new_v7().0);
        let actor = Actor {
            shared: shared.clone(),
            connector: self.connector,
            hello,
            worker,
            services: self.services,
            producer: self.producer,
            config: self.config,
            lines: HashMap::new(),
            runs: HashMap::new(),
            messages,
            shutting: None,
            done: Vec::new(),
        };
        let task = tokio::spawn(actor.run(self.servers, command_rx, message_rx));
        Worker { shared, commands, task }
    }
}

/// A running worker. Dropping it without [`Worker::shutdown`] stops it as a crash would.
pub struct Worker {
    shared: Arc<Shared>,
    commands: mpsc::Sender<Command>,
    task: JoinHandle<()>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Worker {
    pub fn builder(connector: Arc<dyn Connector>, servers: &dyn ServerList) -> Builder {
        Builder { connector, servers: servers.watch(), services: Vec::new(), producer: None, config: WorkerConfig::default() }
    }

    /// The shutdown procedure (2.9 "종료"). Returns when every run ended or
    /// was given back and the connections are closed.
    pub async fn shutdown(mut self) {
        let (done, wait) = oneshot::channel();
        if self.commands.send(Command::Shutdown(done)).await.is_ok() {
            let _ = wait.await;
        }
        let _ = (&mut self.task).await;
    }

    /// Legacy window counters. This worker never opens a push window.
    pub fn windows(&self) -> Vec<(Name, Server, Seat)> {
        self.admission().into_iter().map(|(service, server, state)| (service, server, Seat { connected: state.connected, window: 0, in_flight: state.running as u32, starving: false })).collect()
    }

    /// Pull admission by service and server, including unconfirmed claims.
    pub fn admission(&self) -> Vec<(Name, Server, Admission)> {
        self.shared.pulls.lock().iter().flat_map(|(name, pull)| pull.diagnostics().map(move |(server, state)| (name.clone(), server.clone(), state))).collect()
    }

    pub fn stats(&self) -> WorkerStats {
        let counters = &self.shared.counters;
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        WorkerStats {
            runs: load(&counters.runs),
            completed: load(&counters.completed),
            released_later: load(&counters.released_later),
            released_failed: load(&counters.released_failed),
            overflow: load(&counters.overflow),
            windows: 0,
            candidate_queries: load(&counters.candidate_queries),
            claim_requests: load(&counters.claim_requests),
            claim_misses: load(&counters.claim_misses),
            refused: load(&counters.refused),
            protocol_errors: load(&counters.protocol_errors),
            restarts: load(&counters.restarts),
        }
    }

    /// A permanent handshake refusal, including [`ByeReason::Version`] when a peer lacks work pull.
    pub fn refused(&self) -> Option<ByeReason> {
        *self.shared.refused.lock()
    }
}

/// One run in flight.
struct Running {
    service: usize,
    id: EventId,
    lease: Duration,
    /// When the next `Extend` is due.
    extend_at: Instant,
    abort: AbortGuard,
}

/// Aborts the run's task when the run is dropped (shutdown past its grace, a crash).
struct AbortGuard(AbortHandle);

impl Drop for AbortGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct Actor {
    shared: Arc<Shared>,
    connector: Arc<dyn Connector>,
    hello: Hello,
    /// The worker uuid its joins and claims name (its work connections' producer id).
    worker: WorkerId,
    services: Vec<Service>,
    producer: Option<Producer>,
    config: WorkerConfig,
    lines: HashMap<Server, WorkLine>,
    runs: HashMap<RunKey, Running>,
    messages: mpsc::Sender<Message>,
    /// The end of the shutdown grace, once shutting down.
    shutting: Option<Instant>,
    done: Vec<oneshot::Sender<()>>,
}

impl Actor {
    async fn run(mut self, mut list: watch::Receiver<BTreeSet<Server>>, mut commands: mpsc::Receiver<Command>, mut messages: mpsc::Receiver<Message>) {
        let (events, mut incoming) = mpsc::channel::<Event>(1024);
        let mut listed = true;
        // The list's owner may drop it: the servers named last stay.
        let mut watching = true;
        loop {
            if listed && self.shutting.is_none() {
                let wanted = list.borrow_and_update().clone();
                self.follow_list(&wanted, &events);
                listed = false;
            }
            if self.shutting.is_none() {
                self.pull();
            }
            if self.shutting.is_some() && self.settled() {
                break;
            }
            let extend_at = self.runs.values().map(|run| run.extend_at).min();
            tokio::select! {
                changed = list.changed(), if watching && self.shutting.is_none() => match changed {
                    Ok(()) => listed = true,
                    Err(_) => watching = false,
                },
                Some(event) = incoming.recv() => self.event(event),
                Some(message) = messages.recv() => self.message(message),
                command = commands.recv() => match command {
                    Some(Command::Shutdown(done)) => {
                        self.done.push(done);
                        self.begin_shutdown();
                    }
                    None => {
                        if self.shutting.is_none() {
                            self.begin_shutdown();
                        }
                    }
                },
                _ = extend::until(extend_at) => self.extend_due(),
                _ = shutdown::grace(self.shutting) => {
                    self.cut_off();
                    self.shutting = Some(Instant::now() + shutdown::LAST_CALLS);
                    break;
                }
            }
        }
        // What was decided last still has to leave; a server that does not
        // read gets no longer than the grace for it.
        let lines = std::mem::take(&mut self.lines);
        let flushed = async {
            for line in lines.into_values() {
                line.finish().await;
            }
        };
        tokio::select! {
            () = flushed => {}
            () = shutdown::grace(self.shutting) => {}
        }
        for done in self.done.drain(..) {
            let _ = done.send(());
        }
    }

    /// Shutting down and nothing is left: no run, nothing unacknowledged.
    fn settled(&self) -> bool {
        self.runs.is_empty() && self.lines.values().all(|line| (line.settled() && !line.has_claims()) || line.live.is_none())
    }

    fn follow_list(&mut self, wanted: &BTreeSet<Server>, events: &mpsc::Sender<Event>) {
        let gone: Vec<Server> = self.lines.keys().filter(|server| !wanted.contains(*server)).cloned().collect();
        for server in gone {
            self.lines.remove(&server);
            self.disconnected(&server);
        }
        for server in wanted {
            if self.lines.contains_key(server) {
                continue;
            }
            let spec = Spec { server: server.clone(), hello: self.hello.clone(), connector: self.connector.clone(), reconnect: self.config.reconnect };
            self.lines.insert(server.clone(), WorkLine::new(Line::requiring(spec, events.clone(), ruvent_protocol::features::WORK_PULL), self.config.unacked_bytes));
        }
    }

    fn event(&mut self, event: Event) {
        match event {
            Event::Up { server, line_id, epoch, link, welcome, restarted, .. } => {
                if self.lines.get(&server).is_none_or(|line| line.line.id != line_id) {
                    return;
                }
                if restarted {
                    self.shared.counters.restarts.fetch_add(1, Ordering::Relaxed);
                }
                let services: Vec<(usize, Selection, Duration)> =
                    self.services.iter().enumerate().filter(|(_, service)| !service.handlers.is_empty()).map(|(index, service)| (index, service.selection(), service.lease)).collect();
                let Some(line) = self.lines.get_mut(&server) else { return };
                line.up(epoch, link, &welcome);
                for (index, selection, lease) in services {
                    line.join(index, self.worker, selection, lease, false);
                }
            }
            Event::Message { server, epoch, message, .. } => {
                if !self.lines.get(&server).is_some_and(|line| line.is(epoch)) {
                    return;
                }
                self.outbound(server, *message);
            }
            Event::Down { server, epoch, .. } => {
                let Some(line) = self.lines.get_mut(&server) else { return };
                if !line.down(epoch) {
                    return;
                }
                self.disconnected(&server);
            }
            Event::Fatal { server, line_id, reason } => {
                if self.lines.get(&server).is_some_and(|line| line.line.id == line_id) {
                    *self.shared.refused.lock() = Some(reason);
                }
            }
        }
    }

    fn disconnected(&self, server: &Server) {
        for (_, pull) in self.shared.pulls.lock().iter_mut() {
            pull.disconnect(server);
        }
    }

    fn pull(&mut self) {
        let blocked: HashSet<_> = self.lines.iter().filter(|(_, line)| line.backpressured()).map(|(server, _)| server.clone()).collect();
        for service in 0..self.services.len() {
            // Completion and extension identify the worker and event, even
            // when a newer registration moved the ID to a different service.
            let actions = {
                let mut pulls = self.shared.pulls.lock();
                let (before, rest) = pulls.split_at_mut(service);
                let ((_, current), after) = rest.split_first_mut().expect("registered service");
                current.schedule(&blocked, |server, id| before.iter().chain(after.iter()).any(|(_, other)| other.holds(server, id)))
            };
            for (server, action) in actions {
                let Some(line) = self.lines.get_mut(&server) else { continue };
                match action {
                    Action::Query { join, after, limit } => {
                        self.shared.counters.candidate_queries.fetch_add(1, Ordering::Relaxed);
                        line.ask(Request::Candidates { service, after, limit }, |req| Call::Candidates { req, join, after, limit });
                    }
                    Action::Claim { id, key, payload_bytes } => {
                        let Some(join) = line.join_of(service) else { continue };
                        self.shared.counters.claim_requests.fetch_add(1, Ordering::Relaxed);
                        line.ask(Request::Claim { service, id, key, bytes: payload_bytes }, |req| Call::ClaimCandidate { req, join, id, key });
                    }
                }
            }
        }
    }

    fn outbound(&mut self, server: Server, message: Outbound) {
        let Some(line) = self.lines.get_mut(&server) else { return };
        match message {
            Outbound::Joined { req } => {
                if let Some(Request::Join(service)) = line.take(req, |request| matches!(request, Request::Join(_))) {
                    line.joined(service, req);
                    self.joined(&server, service);
                }
            }
            Outbound::Candidates { req, events, more } => {
                let Some(Request::Candidates { service, after, limit }) = line.take(req, |request| matches!(request, Request::Candidates { .. })) else { return };
                let mut cursor = after;
                let mut ids = HashSet::new();
                let ordered = events.iter().all(|candidate| {
                    let key = candidate.event.key;
                    let advances = key.is_some() && key > cursor;
                    cursor = key;
                    advances && ids.insert(candidate.event.id) && self.services[service].selects(&candidate.event)
                });
                if !ordered || events.len() > limit as usize || (more && events.is_empty()) {
                    self.protocol_error(&server);
                } else {
                    self.shared.pulls.lock()[service].1.page(&server, events, more);
                }
            }
            Outbound::Claimed { req, assignment } => {
                let request = line.take(req, |request| matches!(request, Request::Claim { .. }));
                let Some(Request::Claim { service, id, key, bytes }) = request else { return };
                let event = &assignment.event;
                let valid = assignment.until > 0
                    && event.id == id
                    && event.key == Some(key)
                    && event.worker == Some(self.worker)
                    && event.payload.len() as u64 == bytes
                    && self.services[service].selects(event);
                if self.shutting.is_none() && valid && self.shared.pulls.lock()[service].1.confirmed(&server, id) {
                    self.start_run(server, service, assignment);
                } else {
                    self.shared.pulls.lock()[service].1.finish(&server, id);
                    if event.worker == Some(self.worker) && !self.runs.contains_key(&RunKey { server: server.clone(), id: event.id }) {
                        line.tell(Call::Release { id: event.id, worker: self.worker, delay_ms: 0, failed: false });
                    }
                }
            }
            Outbound::Refused { req, reason } => {
                let service = match line.take(req, |_| true) {
                    Some(Request::Claim { service, id, .. }) => {
                        self.shared.pulls.lock()[service].1.finish(&server, id);
                        if matches!(reason, Refusal::Missing | Refusal::AlreadyClaimed) {
                            self.shared.counters.claim_misses.fetch_add(1, Ordering::Relaxed);
                            return;
                        }
                        service
                    }
                    Some(Request::Candidates { service, .. }) => service,
                    Some(Request::Join(service)) if matches!(reason, Refusal::Malformed | Refusal::Overlap) => {
                        self.shared.pulls.lock()[service].1.refuse(&server, reason);
                        self.shared.counters.refused.fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                    Some(Request::Join(service)) => service,
                    None => return,
                };
                self.shared.counters.refused.fetch_add(1, Ordering::Relaxed);
                if reason == Refusal::Forbidden {
                    self.shared.pulls.lock()[service].1.refuse(&server, reason);
                } else {
                    self.protocol_error(&server);
                }
            }
            Outbound::Pending { join } => {
                if let Some(service) = line.service_of(join) {
                    self.shared.pulls.lock()[service].1.pending(&server);
                }
            }
            Outbound::Assign(assignment) => {
                self.shared.counters.overflow.fetch_add(1, Ordering::Relaxed);
                line.tell(Call::Release { id: assignment.event.id, worker: self.worker, delay_ms: 0, failed: false });
            }
            Outbound::Committed { seq } => line.committed(seq),
            Outbound::Bye(_) => self.disconnected(&server),
            _ => {}
        }
    }

    fn protocol_error(&mut self, server: &Server) {
        self.shared.counters.protocol_errors.fetch_add(1, Ordering::Relaxed);
        if let Some(line) = self.lines.get_mut(server) {
            line.reconnect();
        }
        self.disconnected(server);
    }

    /// The join took effect on a new connection: extend this server's runs of
    /// the service there before querying the initial candidate page.
    fn joined(&mut self, server: &Server, index: usize) {
        let now = Instant::now();
        let mut extends = Vec::new();
        for (key, run) in self.runs.iter_mut() {
            if key.server == *server && run.service == index {
                extends.push(Call::Extend { id: key.id, worker: self.worker });
                run.extend_at = extend::due(now, run.lease, run.lease);
            }
        }
        if let Some(line) = self.lines.get(server) {
            for call in extends {
                line.tell(call);
            }
        }
        if let Some(join) = self.lines.get(server).and_then(|line| line.join_of(index)) {
            self.shared.pulls.lock()[index].1.joined(server, join);
        }
    }

    fn start_run(&mut self, server: Server, index: usize, assignment: Assignment) {
        let Assignment { event, lease_ms, until, .. } = assignment;
        let id = event.id;
        let handler: HandlerFn = self.services[index].handlers[&event.event_type].clone();
        let service = &self.services[index];
        let lease = Duration::from_millis(lease_ms);
        let now = Instant::now();
        let left = Duration::from_millis(until);
        let key = RunKey { server, id };
        let context = Context::new(event, key.clone(), self.messages.clone(), self.producer.clone());
        let abort = run::spawn(handler, context, service.run_limit, service.retry_delay, key.clone(), self.messages.clone());
        self.shared.counters.runs.fetch_add(1, Ordering::Relaxed);
        self.runs.insert(key, Running { service: index, id, lease, extend_at: extend::due(now, left, lease), abort: AbortGuard(abort) });
    }

    fn message(&mut self, message: Message) {
        match message {
            Message::Emit { key, event, done } => {
                let call = Call::Register { seq: None, event };
                match self.lines.get(&key.server) {
                    Some(line) => line.emit(call, done),
                    None => {
                        let _ = done.send(Err(Closed));
                    }
                }
            }
            Message::Done { key, end } => {
                let Some(run) = self.runs.remove(&key) else { return };
                self.shared.pulls.lock()[run.service].1.finish(&key.server, key.id);
                let Some(line) = self.lines.get_mut(&key.server) else { return };
                match end {
                    End::Complete(follow_ups) => {
                        self.shared.counters.completed.fetch_add(1, Ordering::Relaxed);
                        line.complete(Completion { id: run.id, worker: self.worker, follow_ups });
                    }
                    End::Release { delay, failed } => {
                        let counter = if failed { &self.shared.counters.released_failed } else { &self.shared.counters.released_later };
                        counter.fetch_add(1, Ordering::Relaxed);
                        let delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
                        line.tell(Call::Release { id: run.id, worker: self.worker, delay_ms, failed });
                    }
                }
            }
        }
    }

    /// Extends due leases on live connections. Disconnected runs resume on rejoin.
    fn extend_due(&mut self) {
        let now = Instant::now();
        let mut calls: Vec<(Server, Call)> = Vec::new();
        for (key, run) in self.runs.iter_mut() {
            if run.extend_at > now {
                continue;
            }
            let live = self.lines.get(&key.server).is_some_and(|line| line.live.is_some());
            if !live {
                // Extended at the reconnection instead; do not wake for it until then.
                run.extend_at = now + run.lease;
                continue;
            }
            calls.push((key.server.clone(), Call::Extend { id: run.id, worker: self.worker }));
            run.extend_at = extend::due(now, run.lease, run.lease);
        }
        for (server, call) in calls {
            if let Some(line) = self.lines.get(&server) {
                line.tell(call);
            }
        }
    }

    fn begin_shutdown(&mut self) {
        if self.shutting.is_none() {
            self.shutting = Some(Instant::now() + self.config.shutdown_grace);
        }
    }

    /// 2.9 "종료" 4: past the grace, cut the handlers off and give their
    /// events back as not their fault.
    fn cut_off(&mut self) {
        for line in self.lines.values_mut() {
            line.cancel_claims(self.worker);
        }
        let runs: Vec<(RunKey, Running)> = self.runs.drain().collect();
        for (key, run) in runs {
            drop(run.abort);
            self.shared.counters.released_later.fetch_add(1, Ordering::Relaxed);
            if let Some(line) = self.lines.get(&key.server) {
                line.tell(Call::Release { id: run.id, worker: self.worker, delay_ms: 0, failed: false });
            }
        }
    }
}
