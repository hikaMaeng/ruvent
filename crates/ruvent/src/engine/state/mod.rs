//! The ledger: the engine's state and the rules the server keeps — nothing else.
//!
//! The rules: producer sequences and cumulative commit acknowledgement,
//! windows and round-robin assignment, leases and delays, failure counts,
//! Strict visibility. What to do after so many failures, how long an event
//! may live, and how fast producers may go are the workers' and proxies'
//! business (0.3, requirement 6, plan 9.15).
//!
//! This is a plain state machine: calls go in, [`Effects`] come out. It owns
//! no task, no socket and no clock; the engine feeds it the time, the commit
//! number of the batch it is filling (`carrying`) and the last one on disk
//! (`durable`).
//!
//! ## State (2.10, the ledger's rows)
//!
//! | state | key | scope | lifetime | bound | cleared by |
//! | --- | --- | --- | --- | --- | --- |
//! | ledger metadata | slot (`Slots`, id → slot) | server | registration ~ completion, deletion | the events not completed; payloads page out (2.5) | ledger |
//! | waiting order | (channel, type) → work key (`Lane`) | server | while waiting | as the metadata | ledger |
//! | uptime | server | server, in every journal batch | from the first start | 8 bytes | ledger |
//! | producer table | producer id (`Producers`) | server, journaled | first connection ~ last close + linger | `max_entries` × entry bytes | ledger |
//! | unacknowledged commits | producer (`Producers::acks`, `Producer::waits`) | ledger | apply ~ `Committed` | connected producers | ledger (landing batch and batch end) |
//! | joins and windows | (work connection, `Join` req) → selection, window, held, signal bit (`Join`) | server | `Join` ~ close | the window | ledger |
//! | joins by type | type → joins without a channel (`type_joins`) | server | `Join` ~ close or a replacing `Join` | joins × their types | ledger |
//! | lanes by type | type → lanes (`typed_lanes`) | server | while a lane of that type exists | the lanes | ledger (`tidy`) |
//! | timing wheel | (time, slot, generation) (`Wheel`) | server | assignment, delay ~ due | claimed + delayed | ledger |
//! | subscriptions | channel → connections (`Subscribers`) | server | subscribe ~ unsubscribe, close | subscriptions | ledger |
//! | drain mark | server | server | `Drain` ~ stop | 1 | operator |
//! | body cache | slot (`Slot::payload`; release order in `cache`) | server | registration or read-ahead ~ released at the watermark, or the event leaves | managed memory: released past the high watermark | ledger (`release_cache`) |
//! | unlocated registrations | serial → slot (`unlocated`) | ledger | durable registration ~ its write lands | registrations in flight | ledger (`wrote`) |
//! | reads ahead | slot (`warming`) | ledger | asked ~ answered | `read_ahead` × cold heads out | ledger (`warmed`) |
//! | segment book, frees, relocation | segment (`disk::Book`) | log directory | reported ~ removed | segments on disk | ledger, on the container's reports |
//! | checkpoint walk | slot cursor (`checkpoint::Scan`) | one checkpoint | begin ~ durable or aborted | one | ledger |
//!
//! Fault dedup per (connection, kind) lives in `Session::faults`: the
//! connection owner may dedup again; the ledger does it so a misconfigured
//! producer cannot fill the send buffer with faults.

mod candidates;
mod checkpoint;
mod consume;
mod disk;
mod lanes;
mod legacy_push;
mod lifecycle;
mod memory;
mod observe;
mod produce;
mod producers;
mod recover;
mod slots;
mod wheel;

pub use disk::Warm;

use super::config::{EngineConfig, Grants, Method};
use super::ops::{ByeReason, Call, Counters, FaultKind, Hello, Outbound, Refusal, Role, SessionId, Welcome};
use crate::envelope::{Channel, Envelope, EventId, ProducerId, WorkKey, WorkerId};
use crate::journal::{Location, Record, Spooled};
use crate::names::{Name, Names};
use lanes::{LaneKey, Routing};
use producers::Producers;
use slots::{Index, Slots};
use std::collections::{HashMap, HashSet, VecDeque};
use wheel::Wheel;

/// Only a completion can carry server-owned spool handles across the engine inbox.
pub(super) enum ReceivedCall {
    Call(Call),
    CompleteSpooled { seq: u64, id: EventId, worker: WorkerId, follow_ups: Vec<Envelope>, spooled: Vec<(u32, Spooled)> },
}

/// Where fresh ids come from. UUIDv7 unless a test supplies its own.
pub trait IdSource: Send + 'static {
    fn next(&mut self) -> EventId;
}

/// UUIDv7.
pub struct V7;

impl IdSource for V7 {
    fn next(&mut self) -> EventId {
        EventId::new_v7()
    }
}

/// Something to hand a connection.
#[derive(Debug)]
pub struct Outgoing {
    pub session: SessionId,
    /// `None`: close the connection after everything before it.
    pub message: Option<Outbound>,
    /// Released only once the batch with this commit number is on disk.
    pub gate: Option<u64>,
    /// The event's payload is only on disk here: read it into the message's
    /// envelope before it goes out (2.5, the read path).
    pub read: Option<Location>,
}

/// What the ledger produced since the last [`State::take`].
#[derive(Default, Debug)]
pub struct Effects {
    pub records: Vec<Record>,
    /// The serial of `records[0]`.
    pub first_serial: u64,
    pub sends: Vec<Outgoing>,
    /// Copies for the operational snapshot.
    pub observed: Vec<Envelope>,
    /// Payloads to read ahead into the cache; answer each with [`State::warmed`].
    pub warm: Vec<Warm>,
    /// Payloads to copy to the long-lived lane; answer with [`State::relocated`].
    pub relocate: Vec<Location>,
    /// Segments that may be removed once no read pins them.
    pub delete: Vec<u32>,
}

/// One open connection.
///
/// | key | session id |
/// | --- | --- |
/// | lifetime | `open` to `close` |
/// | bound | open connections |
/// | cleared by | `State::close` |
struct Session {
    role: Role,
    max_body: u64,
    credential: Name,
    producer: Option<ProducerId>,
    acks: bool,
    /// Its subscriptions.
    channels: HashSet<Channel>,
    /// Fault kinds already told on this connection (2.7).
    faults: u8,
}

/// Who receives what on a channel.
///
/// | key | channel |
/// | --- | --- |
/// | lifetime | subscribe ~ unsubscribe or close |
/// | bound | subscriptions |
/// | cleared by | `State::unsubscribe_from`, `State::close` |
#[derive(Default)]
struct Subscribers {
    exact: HashMap<Channel, Vec<SessionId>>,
}

fn remove_from<K: std::hash::Hash + Eq, V: PartialEq>(map: &mut HashMap<K, Vec<V>>, name: &K, item: V) {
    if let Some(list) = map.get_mut(name) {
        list.retain(|held| *held != item);
        if list.is_empty() {
            map.remove(name);
        }
    }
}

impl Subscribers {
    fn add(&mut self, channel: Channel, session: SessionId) {
        let list = self.exact.entry(channel).or_default();
        if !list.contains(&session) {
            list.push(session);
        }
    }

    fn remove(&mut self, channel: &Channel, session: SessionId) {
        remove_from(&mut self.exact, channel, session);
    }

    /// Subscribers of `channel`; with `dispatch`, also the joins that take
    /// the channel's dispatch events.
    fn of(&self, channel: &Channel, dispatch: impl Iterator<Item = SessionId>) -> Vec<SessionId> {
        let mut found: Vec<SessionId> = self.exact.get(channel).cloned().unwrap_or_default();
        found.extend(dispatch);
        if found.len() > 1 {
            found.sort_unstable();
            found.dedup();
        }
        found
    }
}

pub struct State {
    config: EngineConfig,
    names: Names,
    server_id: [u8; 16],
    generation: u32,
    arrival: u64,
    /// Accumulated uptime (ms) of the batch being applied.
    now: u64,
    /// The last commit number on disk.
    durable: u64,
    /// The commit number of the batch this batch's records go in.
    carrying: u64,
    /// The serial the next record takes.
    serial: u64,
    journaled: bool,
    strict: bool,
    memory_limit: u64,
    slots: Slots,
    routing: Routing,
    wheel: Wheel,
    producers: Producers,
    /// Bytes counted for every slot.
    slot_bytes: u64,
    sessions: HashMap<SessionId, Session>,
    subscribers: Subscribers,
    /// Lanes that got events still waiting for the disk (Strict): offered when it lands.
    awaiting: VecDeque<(u64, LaneKey)>,
    /// Work for the end of the current step.
    to_offer: Vec<LaneKey>,
    draining: bool,
    counters: Counters,
    id_source: Box<dyn IdSource>,
    effects: Effects,
    book: disk::Book,
    unlocated: VecDeque<(u64, Index, u32)>,
    cache: VecDeque<(Index, u32)>,
    warming: HashSet<Index>,
    scan: Option<checkpoint::Scan>,
}

impl State {
    pub fn new(config: &EngineConfig, id_source: Box<dyn IdSource>) -> Self {
        State {
            config: config.clone(),
            names: Names::default(),
            server_id: config.server_id.unwrap_or_else(|| EventId::new_v7().0),
            generation: 0,
            arrival: 0,
            now: 0,
            durable: 0,
            carrying: 1,
            serial: 0,
            journaled: true,
            strict: config.durability == super::config::Durability::Strict,
            memory_limit: config.memory.resolved_limit(),
            slots: Slots::default(),
            routing: Routing::default(),
            wheel: Wheel::default(),
            producers: Producers::default(),
            slot_bytes: 0,
            sessions: HashMap::new(),
            subscribers: Subscribers::default(),
            awaiting: VecDeque::new(),
            to_offer: Vec::new(),
            draining: false,
            counters: Counters::default(),
            id_source,
            effects: Effects::default(),
            book: disk::Book::default(),
            unlocated: VecDeque::new(),
            cache: VecDeque::new(),
            warming: HashSet::new(),
            scan: None,
        }
    }

    pub fn generation(&self) -> u32 {
        self.generation
    }

    pub fn server_id(&self) -> [u8; 16] {
        self.server_id
    }

    /// Claimable events held, in any state.
    pub fn live(&self) -> usize {
        self.slots.len()
    }

    pub fn draining(&self) -> bool {
        self.draining
    }

    /// The earliest uptime at which a lease ends or a delay is over.
    pub fn next_due(&self) -> Option<u64> {
        self.wheel.next()
    }

    /// Starts a batch at uptime `now`. `durable` is the last commit number on
    /// disk; `carrying` the one this batch's records will be written under.
    pub fn begin(&mut self, now: u64, durable: u64, carrying: u64) {
        self.now = self.now.max(now);
        self.durable = durable;
        self.carrying = carrying;
        if self.effects.records.is_empty() {
            self.effects.first_serial = self.serial;
        }
    }

    /// Ends a batch: what is due, expired, the producers' sequences and
    /// acknowledgements, the memory check; then hands over what it produced.
    pub fn take(&mut self) -> Effects {
        self.process_due();
        self.settle();
        self.flush_producers();
        self.check_memory();
        self.settle();
        self.tend_disk();
        let effects = std::mem::take(&mut self.effects);
        self.effects.first_serial = self.serial;
        effects
    }

    /// The batch with commit number `commit` is on disk.
    pub fn landed(&mut self, commit: u64) {
        self.durable = self.durable.max(commit);
        self.apply_frees(commit);
        while self.producers.acks.front().is_some_and(|(waiting, _)| *waiting <= commit) {
            let Some((_, id)) = self.producers.acks.pop_front() else { break };
            if let Some(producer) = self.producers.entries.get_mut(&id) {
                producer.landed(commit);
                let session = producer.session;
                let quiet = producer.quiet;
                if let Some(seq) = producer.ack(self.config.ack_every) {
                    if let (Some(session), false) = (session, quiet) {
                        self.send(session, Outbound::Committed { seq }, None);
                    }
                }
            }
        }
        while self.awaiting.front().is_some_and(|(waiting, _)| *waiting <= commit) {
            let Some((_, lane)) = self.awaiting.pop_front() else { break };
            self.to_offer.push(lane);
        }
        self.settle();
    }

    fn record(&mut self, record: Record) -> u64 {
        let serial = self.serial;
        self.serial += 1;
        self.effects.records.push(record);
        serial
    }

    /// Records a change of the slot at `index` and stamps it with the commit
    /// number and serial (2.1: the last change's).
    fn record_for(&mut self, index: Index, record: Record) {
        let serial = self.record(record);
        let carrying = self.carrying;
        if let Some(slot) = self.slots.get_mut(index) {
            slot.commit = carrying;
            slot.serial = serial;
        }
    }

    fn send(&mut self, session: SessionId, message: Outbound, gate: Option<u64>) {
        self.effects.sends.push(Outgoing { session, message: Some(message), gate, read: None });
    }

    /// A message carrying the event at `index`: its payload is read first if
    /// it is cold.
    fn send_event(&mut self, session: SessionId, message: Outbound, gate: Option<u64>, index: Index) {
        let read = self.slots.get(index).filter(|slot| slot.cold()).and_then(|slot| slot.at);
        self.effects.sends.push(Outgoing { session, message: Some(message), gate, read });
    }

    /// Tells the connection why, closes it after everything sent before, and
    /// forgets it now: nothing it sent later is applied.
    fn close_session(&mut self, session: SessionId, bye: Option<ByeReason>) {
        if let Some(reason) = bye {
            self.send(session, Outbound::Bye(reason), None);
        }
        self.effects.sends.push(Outgoing { session, message: None, gate: None, read: None });
        self.close(session, &[]);
    }

    /// A fault, told once per (connection, kind) and counted always.
    fn fault(&mut self, session: SessionId, kind: FaultKind, detail: &'static str) {
        self.counters.faults += 1;
        if let Some(open) = self.sessions.get_mut(&session) {
            if open.faults & kind.bit() == 0 {
                open.faults |= kind.bit();
                self.send(session, Outbound::Fault { kind, detail }, None);
            }
        }
    }

    fn allowed(&self, credential: &Name, method: Method) -> bool {
        allowed(&self.config.grants, credential, method)
    }

    fn fresh_id(&mut self) -> EventId {
        loop {
            let id = self.id_source.next();
            if !id.is_nil() && !self.slots.contains_id(&id) {
                return id;
            }
        }
    }

    fn next_key(&mut self) -> WorkKey {
        let key = WorkKey { generation: self.generation, arrival: self.arrival };
        self.arrival += 1;
        key
    }

    /// Whether other connections may see the event now (Strict, 2.7).
    fn visible(&self, slot: &slots::Slot) -> bool {
        !(self.strict && slot.fixed.durable && slot.fixed.visible_from > self.durable)
    }

    /// The commit number a send about this slot must wait for under Strict.
    fn gate_for(&self, index: Index) -> Option<u64> {
        let slot = self.slots.get(index)?;
        (self.strict && slot.fixed.durable && slot.fixed.visible_from > self.durable).then_some(slot.fixed.visible_from)
    }

    /// Opens a connection. Its first message is `Welcome`, or `Bye`.
    pub fn open(&mut self, session: SessionId, hello: Hello) {
        self.open_with_body_limit(session, hello, usize::MAX);
    }

    pub(super) fn open_with_body_limit(&mut self, session: SessionId, hello: Hello, max_body: usize) {
        let credential = self.names.adopt(&hello.credential);
        self.sessions.insert(session, Session { role: hello.role, max_body: max_body as u64, credential: credential.clone(), producer: None, acks: hello.acks, channels: HashSet::new(), faults: 0 });
        let mut resume = 0;
        let mut superseded = false;
        let mut gate = None;
        if hello.role != Role::Observe {
            let Some(id) = hello.producer else {
                return self.close_session(session, Some(ByeReason::Protocol));
            };
            if hello.role == Role::Produce && self.draining {
                return self.close_session(session, Some(ByeReason::Draining));
            }
            if hello.role == Role::Produce && !(self.allowed(&credential, Method::RegisterClaimable) || self.allowed(&credential, Method::RegisterDispatch)) {
                return self.close_session(session, Some(ByeReason::Forbidden));
            }
            let linger = hello.linger_ms.unwrap_or(millis(self.config.producers.linger)).min(millis(self.config.producers.linger_max));
            if !self.producers.entries.contains_key(&id) {
                self.producers.make_room(self.config.producers.max_entries);
                self.producers.entries.insert(id, producers::Producer::new(hello.nonce, linger));
            }
            let previous = self.producers.entries.get(&id).and_then(|producer| producer.session.map(|old| (old, producer.nonce)));
            if let Some((old, nonce)) = previous {
                // The same process reconnecting replaces its old connection
                // quietly; another instance under the same id pushes it out.
                if nonce == hello.nonce {
                    self.close_session(old, None);
                } else {
                    superseded = true;
                    self.close_session(old, Some(ByeReason::Superseded));
                }
            }
            self.producers.attach(&id, session);
            if let Some(producer) = self.producers.entries.get_mut(&id) {
                producer.nonce = hello.nonce;
                producer.linger_ms = producer.linger_ms.max(linger);
                producer.quiet = !hello.acks;
                resume = producer.applied;
                gate = producer.last_wait();
            }
            if let Some(open) = self.sessions.get_mut(&session) {
                open.producer = Some(id);
            }
        }
        let welcome = Welcome { server_id: self.server_id, generation: self.generation, credential, resume, superseded };
        self.send(session, Outbound::Welcome(welcome), gate);
    }

    /// A connection closed. `unwritten` are the event ids of assignments its
    /// owner had not finished writing: they go back to waiting at once, with
    /// their failure count unchanged. Fully written ones are due within the
    /// reconnect grace (2.4).
    pub fn close(&mut self, session: SessionId, unwritten: &[EventId]) {
        let Some(gone) = self.sessions.remove(&session) else { return };
        for channel in &gone.channels {
            self.subscribers.remove(channel, session);
        }
        self.part(session, unwritten);
        if let Some(id) = gone.producer {
            self.producers.detach(&id, session, self.now);
        }
        self.settle();
    }

    /// Applies one call from `session`. A call from a connection that is no
    /// longer open has nobody to answer and is dropped.
    pub fn call(&mut self, session: SessionId, call: Call) {
        self.receive(session, ReceivedCall::Call(call));
    }

    pub(super) fn receive(&mut self, session: SessionId, received: ReceivedCall) {
        let (call, spooled) = match received {
            ReceivedCall::Call(call) => (call, Vec::new()),
            ReceivedCall::CompleteSpooled { seq, id, worker, follow_ups, spooled } => (Call::Complete { seq, id, worker, follow_ups }, spooled),
        };
        let Some((role, credential, producer)) = self.sessions.get(&session).map(|open| (open.role, open.credential.clone(), open.producer)) else { return };
        let (sender, sequenced, request) = match &call {
            Call::Register { seq: Some(seq), .. } | Call::Delete { seq, .. } => (Role::Produce, Some(*seq), None),
            Call::Complete { seq, .. } => (Role::Work, Some(*seq), None),
            Call::Join { req, .. } | Call::Candidates { req, .. } | Call::ClaimCandidate { req, .. } | Call::Claim { req, .. } => (Role::Work, None, Some(*req)),
            Call::Register { seq: None, .. } | Call::Window { .. } | Call::Extend { .. } | Call::Release { .. } => (Role::Work, None, None),
            Call::Subscribe { req, .. } | Call::Unsubscribe { req, .. } | Call::Stats { req } | Call::Drain { req } => (Role::Observe, None, Some(*req)),
        };
        if sender != role {
            self.fault(session, FaultKind::Malformed, "this call is not one this connection's role sends");
            if let Some(req) = request {
                self.send(session, Outbound::Refused { req, reason: Refusal::Malformed }, None);
            }
            return;
        }
        // Sequenced calls: drop retransmissions, close on a gap.
        let mut numbered = None;
        if let (Some(seq), Some(id)) = (sequenced, producer) {
            let applied = self.producers.entries.get(&id).map_or(0, |producer| producer.applied);
            if seq <= applied {
                self.counters.retransmits += 1;
                return;
            }
            if seq > applied + 1 {
                self.fault(session, FaultKind::SequenceGap, "sequence number skipped ahead");
                return self.close_session(session, Some(ByeReason::Protocol));
            }
            if let Some(entry) = self.producers.entries.get_mut(&id) {
                entry.applied = seq;
            }
            self.producers.touch(id);
            numbered = Some((id, seq));
        }
        let before = self.effects.records.len();
        match call {
            Call::Register { event, .. } => self.register(session, role, &credential, event),
            Call::Delete { id, result, key, .. } => self.delete(session, &credential, id, result, key),
            Call::Join { req, worker, channel, types, lease_ms, dispatch } => self.join(session, &credential, req, worker, channel, types, lease_ms, dispatch),
            Call::ClaimCandidate { req, join, id, key } => self.claim_candidate(session, &credential, req, join, id, key),
            Call::Candidates { req, join, after, limit } => self.candidates(session, &credential, req, join, after, limit),
            Call::Window { join, count, bytes } => self.window(session, join, count, bytes),
            Call::Complete { id, worker, follow_ups, .. } => self.complete(session, &credential, id, worker, follow_ups, spooled),
            Call::Extend { id, worker } => self.extend(session, id, worker),
            Call::Release { id, worker, delay_ms, failed } => self.give_back(session, &credential, id, worker, delay_ms, failed),
            Call::Claim { req, id, worker, lease_ms } => self.claim(session, &credential, req, id, worker, lease_ms),
            Call::Subscribe { req, channel, after } => self.subscribe(session, &credential, req, channel, after),
            Call::Unsubscribe { req, channel } => {
                if let Some(open) = self.sessions.get_mut(&session) {
                    open.channels.remove(&channel);
                }
                self.subscribers.remove(&channel, session);
                self.send(session, Outbound::Unsubscribed { req }, None);
            }
            Call::Stats { req } => self.stats(session, &credential, req),
            Call::Drain { req } => self.drain(session, &credential, req),
        }
        if let Some((id, seq)) = numbered {
            if self.effects.records.len() > before {
                let carrying = self.carrying;
                self.producers.wait_for(id, carrying, seq);
            }
        }
        self.settle();
    }

    /// Puts the producers' sequences in this batch and tells them `Committed`
    /// where the rule says so (2.3).
    fn flush_producers(&mut self) {
        let touched = std::mem::take(&mut self.producers.touched);
        for id in touched {
            let Some(producer) = self.producers.entries.get_mut(&id) else { continue };
            if std::mem::take(&mut producer.durable_now) && self.journaled {
                let seq = producer.applied;
                let (number, define) = match producer.number {
                    Some(number) => (number, false),
                    None => {
                        let number = self.producers.next_number;
                        producer.number = Some(number);
                        (number, true)
                    }
                };
                if define {
                    self.producers.next_number += 1;
                    self.record(Record::ProducerDef { number, id });
                }
                self.record(Record::Producer { number, seq });
            }
            self.ack_producer(&id);
        }
    }

    fn ack_producer(&mut self, id: &ProducerId) {
        let every = self.config.ack_every;
        let Some(producer) = self.producers.entries.get_mut(id) else { return };
        let session = producer.session;
        let quiet = producer.quiet;
        if let Some(seq) = producer.ack(every) {
            if let (Some(session), false) = (session, quiet) {
                self.send(session, Outbound::Committed { seq }, None);
            }
        }
    }

    /// Runs the work a step left: fills joins that got room, then offers the
    /// lanes that got events.
    fn settle(&mut self) {
        loop {
            if let Some(join) = self.routing.next_fill() {
                self.fill_window(&join);
                continue;
            }
            if self.to_offer.is_empty() {
                break;
            }
            let mut lanes = std::mem::take(&mut self.to_offer);
            lanes.sort();
            lanes.dedup();
            for lane in lanes {
                if self.offer_to_windows(&lane) {
                    self.signal_pending(&lane);
                }
            }
        }
    }
}

fn millis(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn allowed(grants: &Option<Grants>, credential: &Name, method: Method) -> bool {
    match grants {
        None => true,
        Some(grants) => grants.get(credential.as_str()).is_some_and(|grant| grant.allows(method)),
    }
}

#[cfg(test)]
mod tests;
