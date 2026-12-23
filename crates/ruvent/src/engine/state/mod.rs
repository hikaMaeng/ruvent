//! The ledger: the engine's state and the rules the server keeps — nothing else.
//!
//! The rules: producer sequences and cumulative commit acknowledgement,
//! windows and round-robin assignment, leases and delays, failure counts and
//! the memory budget. What to do after so many failures, how long an event
//! may live, and what must survive a restart are the workers' and proxies'
//! business (0.3, requirement 6, plan 9.15).
//!
//! This is a plain state machine: calls go in, [`Effects`] come out. It owns
//! no task, no socket and no clock; the engine feeds it the time.
//!
//! ## State (2.10, the ledger's rows)
//!
//! | state | key | scope | lifetime | bound | cleared by |
//! | --- | --- | --- | --- | --- | --- |
//! | ledger metadata | slot (`Slots`, id → slot) | server | registration ~ completion, deletion | the memory budget (`memory`), plus follow-ups | ledger |
//! | waiting order | (channel, type) → work key (`Lane`) | server | while waiting | as the metadata | ledger |
//! | producer table | producer id (`Producers`) | server | first connection ~ last close + linger | `max_entries` × entry bytes | ledger |
//! | joins and windows | (work connection, `Join` req) → selection, window, held, signal bit (`Join`) | server | `Join` ~ close | the window | ledger |
//! | joins by type | type → joins without a channel (`type_joins`) | server | `Join` ~ close or a replacing `Join` | joins × their types | ledger |
//! | lanes by type | type → lanes (`typed_lanes`) | server | while a lane of that type exists | the lanes | ledger (`tidy`) |
//! | timing wheel | (time, slot, generation) (`Wheel`) | server | assignment, delay ~ due | twice the held events, plus a constant | ledger |
//! | subscriptions | channel → connections (`Subscribers`) | server | subscribe ~ unsubscribe, close | subscriptions | ledger |
//! | overload mark | server (`overloaded`) | server | a registration did not fit ~ memory below the high watermark | 1 | ledger (`check_memory`) |
//! | drain mark | server | server | `Drain` ~ stop | 1 | operator |
//!
//! Fault dedup per (connection, kind) lives in `Session::faults`: the
//! connection owner may dedup again; the ledger does it so a misconfigured
//! producer cannot fill the send buffer with faults.

mod candidates;
mod consume;
mod hash;
mod lanes;
mod legacy_push;
mod lifecycle;
mod memory;
mod observe;
mod produce;
mod producers;
mod slots;
mod wheel;

pub(super) use hash::FastMap;

use super::config::{EngineConfig, Grants, Method};
use super::ops::{ByeReason, Call, Counters, FaultKind, Hello, Outbound, Refusal, Role, SessionId, Welcome};
use crate::envelope::{Channel, Envelope, EventId, ProducerId, WorkKey};
use crate::names::{Name, Names};
use hash::FastSet;
use lanes::{LaneKey, Routing};
use producers::Producers;
use slots::Slots;
use wheel::Wheel;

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
}

/// What the ledger produced since the last [`State::take`].
#[derive(Default, Debug)]
pub struct Effects {
    pub sends: Vec<Outgoing>,
    /// Copies for the operational snapshot.
    pub observed: Vec<Envelope>,
}

/// A credential's methods, looked up once when its connection opens: grants
/// do not change while the engine runs.
#[derive(Clone, Copy)]
struct Granted(u8);

impl Granted {
    fn of(grants: &Option<Grants>, credential: &Name) -> Self {
        let Some(grants) = grants else { return Granted(u8::MAX) };
        let methods = grants.get(credential.as_str()).map_or(&[][..], |grant| &grant.methods);
        Granted(methods.iter().fold(0, |bits, method| bits | 1 << *method as u8))
    }

    fn allows(self, method: Method) -> bool {
        self.0 & 1 << method as u8 != 0
    }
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
    /// What its credential may do.
    granted: Granted,
    producer: Option<ProducerId>,
    acks: bool,
    /// Its subscriptions.
    channels: FastSet<Channel>,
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
    exact: FastMap<Channel, Vec<SessionId>>,
}

fn remove_from<K: std::hash::Hash + Eq, V: PartialEq>(map: &mut FastMap<K, Vec<V>>, name: &K, item: V) {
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

    fn any(&self, channel: &Channel) -> bool {
        self.exact.contains_key(channel)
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
    /// The time (ms since the start) of the batch being applied.
    now: u64,
    memory_limit: u64,
    memory_budget: u64,
    memory_high: u64,
    /// A registration was not taken for want of memory, and memory has not
    /// fallen below the high watermark since.
    overloaded: bool,
    slots: Slots,
    routing: Routing,
    wheel: Wheel,
    producers: Producers,
    /// Bytes counted for every slot.
    slot_bytes: u64,
    sessions: FastMap<SessionId, Session>,
    subscribers: Subscribers,
    /// Work for the end of the current step.
    to_offer: Vec<LaneKey>,
    draining: bool,
    counters: Counters,
    id_source: Box<dyn IdSource>,
    effects: Effects,
}

impl State {
    pub fn new(config: &EngineConfig, id_source: Box<dyn IdSource>) -> Self {
        let memory_limit = config.memory.resolved_limit();
        let memory_budget = memory_limit.saturating_sub((memory_limit as f64 * config.memory.reserve) as u64);
        State {
            config: config.clone(),
            names: Names::default(),
            server_id: EventId::new_v7().0,
            generation: 1,
            arrival: 0,
            now: 0,
            memory_limit,
            memory_budget,
            memory_high: (memory_budget as f64 * config.memory.high_watermark) as u64,
            overloaded: false,
            slots: Slots::default(),
            routing: Routing::default(),
            wheel: Wheel::default(),
            producers: Producers::default(),
            slot_bytes: 0,
            sessions: FastMap::default(),
            subscribers: Subscribers::default(),
            to_offer: Vec::new(),
            draining: false,
            counters: Counters::default(),
            id_source,
            effects: Effects::default(),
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

    /// Starts a batch at uptime `now`.
    pub fn begin(&mut self, now: u64) {
        self.now = self.now.max(now);
    }

    /// Ends a batch: what is due, the producers' acknowledgements, the
    /// upkeep; then hands over what it produced.
    pub fn take(&mut self) -> Effects {
        self.process_due();
        self.settle();
        self.flush_producers();
        self.check_memory();
        self.sweep_wheel();
        std::mem::take(&mut self.effects)
    }

    fn send(&mut self, session: SessionId, message: Outbound) {
        self.effects.sends.push(Outgoing { session, message: Some(message) });
    }

    /// Tells the connection why, closes it after everything sent before, and
    /// forgets it now: nothing it sent later is applied.
    fn close_session(&mut self, session: SessionId, bye: Option<ByeReason>) {
        if let Some(reason) = bye {
            self.send(session, Outbound::Bye(reason));
        }
        self.effects.sends.push(Outgoing { session, message: None });
        self.close(session, &[]);
    }

    /// A fault, told once per (connection, kind) and counted always.
    fn fault(&mut self, session: SessionId, kind: FaultKind, detail: &'static str) {
        self.counters.faults += 1;
        if let Some(open) = self.sessions.get_mut(&session) {
            if open.faults & kind.bit() == 0 {
                open.faults |= kind.bit();
                self.send(session, Outbound::Fault { kind, detail });
            }
        }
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

    /// Opens a connection. Its first message is `Welcome`, or `Bye`.
    pub fn open(&mut self, session: SessionId, hello: Hello) {
        self.open_with_body_limit(session, hello, usize::MAX);
    }

    pub(super) fn open_with_body_limit(&mut self, session: SessionId, hello: Hello, max_body: usize) {
        let credential = self.names.adopt(&hello.credential);
        let granted = Granted::of(&self.config.grants, &credential);
        self.sessions.insert(session, Session { role: hello.role, max_body: max_body as u64, granted, producer: None, acks: hello.acks, channels: FastSet::default(), faults: 0 });
        let mut resume = 0;
        let mut superseded = false;
        if hello.role != Role::Observe {
            let Some(id) = hello.producer else {
                return self.close_session(session, Some(ByeReason::Protocol));
            };
            if hello.role == Role::Produce && self.draining {
                return self.close_session(session, Some(ByeReason::Draining));
            }
            if hello.role == Role::Produce && !(granted.allows(Method::RegisterClaimable) || granted.allows(Method::RegisterDispatch)) {
                return self.close_session(session, Some(ByeReason::Forbidden));
            }
            let linger = hello.linger_ms.unwrap_or(millis(self.config.producers.linger)).min(millis(self.config.producers.linger_max));
            self.producers.expire(self.now);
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
                producer.acked = producer.applied;
            }
            if let Some(open) = self.sessions.get_mut(&session) {
                open.producer = Some(id);
            }
        }
        let welcome = Welcome { server_id: self.server_id, generation: self.generation, credential, resume, superseded };
        self.send(session, Outbound::Welcome(welcome));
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
        let Some((role, granted, producer)) = self.sessions.get(&session).map(|open| (open.role, open.granted, open.producer)) else { return };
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
                self.send(session, Outbound::Refused { req, reason: Refusal::Malformed });
            }
            return;
        }
        // Sequenced calls: drop retransmissions, close on a gap.
        if let (Some(seq), Some(id)) = (sequenced, producer) {
            let Some(entry) = self.producers.entries.get_mut(&id) else { return };
            if seq <= entry.applied {
                self.counters.retransmits += 1;
                return;
            }
            if seq > entry.applied + 1 {
                self.fault(session, FaultKind::SequenceGap, "sequence number skipped ahead");
                return self.close_session(session, Some(ByeReason::Protocol));
            }
            entry.applied = seq;
            self.producers.touch(id);
        }
        match call {
            Call::Register { event, .. } => self.register(session, role, granted, event),
            Call::Delete { id, result, key, .. } => self.delete(session, granted, id, result, key),
            Call::Join { req, worker, channel, types, lease_ms, dispatch } => self.join(session, granted, req, worker, channel, types, lease_ms, dispatch),
            Call::ClaimCandidate { req, join, id, key } => self.claim_candidate(session, granted, req, join, id, key),
            Call::Candidates { req, join, after, limit } => self.candidates(session, granted, req, join, after, limit),
            Call::Window { join, count, bytes } => self.window(session, join, count, bytes),
            Call::Complete { id, worker, follow_ups, .. } => self.complete(session, granted, id, worker, follow_ups),
            Call::Extend { id, worker } => self.extend(session, id, worker),
            Call::Release { id, worker, delay_ms, failed } => self.give_back(session, granted, id, worker, delay_ms, failed),
            Call::Claim { req, id, worker, lease_ms } => self.claim(session, granted, req, id, worker, lease_ms),
            Call::Subscribe { req, channel, after } => self.subscribe(session, granted, req, channel, after),
            Call::Unsubscribe { req, channel } => {
                if let Some(open) = self.sessions.get_mut(&session) {
                    open.channels.remove(&channel);
                }
                self.subscribers.remove(&channel, session);
                self.send(session, Outbound::Unsubscribed { req });
            }
            Call::Stats { req } => self.stats(session, granted, req),
            Call::Drain { req } => self.drain(session, granted, req),
        }
        self.settle();
    }

    /// Tells every producer that sent something in this batch how far it was
    /// applied: one `Committed` per batch, whatever the batch held (2.3).
    fn flush_producers(&mut self) {
        let mut touched = std::mem::take(&mut self.producers.touched);
        for id in touched.drain(..) {
            let Some(producer) = self.producers.entries.get_mut(&id) else { continue };
            if producer.applied == producer.acked {
                continue;
            }
            producer.acked = producer.applied;
            if let (Some(session), false) = (producer.session, producer.quiet) {
                let seq = producer.applied;
                self.send(session, Outbound::Committed { seq });
            }
        }
        self.producers.touched = touched;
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
            if lanes.len() > 1 {
                lanes.sort_unstable();
                lanes.dedup();
            }
            for lane in lanes.drain(..) {
                if self.offer_to_windows(&lane) {
                    self.signal_pending(&lane);
                }
            }
            // Offering queues no lane: the emptied list keeps its room.
            self.to_offer = lanes;
        }
    }
}

fn millis(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests;
