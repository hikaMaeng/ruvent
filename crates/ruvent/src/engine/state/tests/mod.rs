//! The ledger's rules, decided against the state machine alone: no task, no
//! socket, no clock. A harness feeds it the time.

mod candidates;
mod consume;
mod invariants;
mod observe;
mod produce;
mod resources;
mod timing;

use super::slots::{JoinId, Place, Slot};
use super::*;
use crate::engine::config::{Grant, MemoryConfig};
use crate::engine::ops::{Assignment, ByeReason, FaultKind, Hello, Outbound, Refusal, Role};
use crate::envelope::WorkerId;
use bytes::Bytes;
use std::collections::HashMap;
use std::time::Duration;

pub const P: SessionId = 1;
pub const W1: SessionId = 2;
pub const W2: SessionId = 3;
pub const O: SessionId = 4;

/// A ledger with a clock under the test's control.
pub struct H {
    pub s: State,
    pub now: u64,
    /// The next sequence number per numbered connection.
    seqs: HashMap<SessionId, u64>,
    /// The `req` of each (connection, channel label) join made through [`H::join`].
    joined: HashMap<(SessionId, String), u32>,
}

/// A test channel: a UUIDv7-shaped id derived from a label, the same every time.
pub fn ch(label: &str) -> Channel {
    let fnv = |seed: u64| label.bytes().fold(seed, |hash, byte| (hash ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3));
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&fnv(0xcbf2_9ce4_8422_2325).to_le_bytes());
    bytes[8..].copy_from_slice(&fnv(0x9e37_79b9_7f4a_7c15).to_le_bytes());
    bytes[6] = (bytes[6] & 0x0f) | 0x70;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Channel(bytes)
}

/// The tests' engine: a memory limit far from every test's size,
/// so nothing is turned away unless the test asks for it.
pub fn config() -> EngineConfig {
    EngineConfig { memory: MemoryConfig { limit: Some(1 << 40), ..MemoryConfig::default() }, ..EngineConfig::default() }
}

pub fn hello(role: Role, byte: u8) -> Hello {
    Hello { role, credential: "svc".into(), producer: (role != Role::Observe).then_some([byte; 16]), nonce: [byte; 16], linger_ms: None, acks: true }
}

/// The worker uuid the tests' session `session` claims under.
pub fn wid(session: SessionId) -> WorkerId {
    [0x50 + session as u8; 16]
}

pub fn id(byte: u8) -> EventId {
    let mut bytes = [byte; 16];
    bytes[6] = 0x70 | (byte & 0x0f);
    bytes[8] = 0x80 | (byte & 0x3f);
    EventId(bytes)
}

/// A claimable event of type 1 on the channel labelled `channel`.
pub fn work(channel: &str) -> Envelope {
    Envelope::claimable(ch(channel), 1, Bytes::from_static(b"p"))
}

/// What `session` was sent, in order (closes left out).
pub fn sent(effects: &Effects, session: SessionId) -> Vec<Outbound> {
    effects.sends.iter().filter(|send| send.session == session).filter_map(|send| send.message.clone()).collect()
}

pub fn assigned(effects: &Effects, session: SessionId) -> Vec<Assignment> {
    sent(effects, session)
        .into_iter()
        .filter_map(|message| match message {
            Outbound::Assign(assignment) => Some(assignment),
            _ => None,
        })
        .collect()
}

pub fn committed(effects: &Effects, session: SessionId) -> Vec<u64> {
    sent(effects, session)
        .into_iter()
        .filter_map(|message| match message {
            Outbound::Committed { seq } => Some(seq),
            _ => None,
        })
        .collect()
}

pub fn faults(effects: &Effects, session: SessionId) -> Vec<FaultKind> {
    sent(effects, session)
        .into_iter()
        .filter_map(|message| match message {
            Outbound::Fault { kind, .. } => Some(kind),
            _ => None,
        })
        .collect()
}

pub fn closed(effects: &Effects, session: SessionId) -> bool {
    effects.sends.iter().any(|send| send.session == session && send.message.is_none())
}

impl H {
    pub fn with(config: EngineConfig) -> H {
        H { s: State::new(&config, Box::new(V7)), now: 0, seqs: HashMap::new(), joined: HashMap::new() }
    }

    pub fn new() -> H {
        Self::with(config())
    }

    /// The usual cast: a producer, two workers, an observer.
    pub fn cast(mut self) -> H {
        self.open(P, hello(Role::Produce, 1));
        self.open(W1, hello(Role::Work, 2));
        self.open(W2, hello(Role::Work, 3));
        self.open(O, hello(Role::Observe, 4));
        self
    }

    pub fn step(&mut self, apply: impl FnOnce(&mut State)) -> Effects {
        self.s.begin(self.now);
        apply(&mut self.s);
        self.s.take()
    }

    pub fn advance(&mut self, millis: u64) -> Effects {
        self.now += millis;
        self.step(|_| {})
    }

    pub fn open(&mut self, session: SessionId, hello: Hello) -> Effects {
        self.step(|state| state.open(session, hello))
    }

    pub fn close(&mut self, session: SessionId, unwritten: &[EventId]) -> Effects {
        let unwritten = unwritten.to_vec();
        self.step(move |state| state.close(session, &unwritten))
    }

    pub fn call(&mut self, session: SessionId, call: Call) -> Effects {
        self.step(|state| state.call(session, call))
    }

    pub fn next_seq(&mut self, session: SessionId) -> u64 {
        let next = self.seqs.entry(session).or_insert(1);
        let seq = *next;
        *next += 1;
        seq
    }

    /// `Register` from the producer `session`, under its next sequence number.
    pub fn produce(&mut self, session: SessionId, event: Envelope) -> Effects {
        let seq = self.next_seq(session);
        self.call(session, Call::Register { seq: Some(seq), event })
    }

    /// Registers a claimable event with a fresh id and returns the id.
    pub fn register(&mut self, channel: &str) -> EventId {
        let id = EventId::new_v7();
        self.produce(P, work(channel).with_id(id));
        id
    }

    /// Joins the channel labelled `channel` for every type (a fresh `req`
    /// per connection, from 100) and opens a window of `count`.
    pub fn join(&mut self, session: SessionId, channel: &str, count: u32) -> Effects {
        self.join_as(session, wid(session), channel, count)
    }

    /// [`H::join`] as the worker uuid `worker` (a reconnected worker keeps its uuid).
    pub fn join_as(&mut self, session: SessionId, worker: WorkerId, channel: &str, count: u32) -> Effects {
        let req = 100 + self.joined.keys().filter(|(joiner, _)| *joiner == session).count() as u32;
        let req = *self.joined.entry((session, channel.to_string())).or_insert(req);
        let mut effects = self.call(session, Call::Join { req, worker, channel: Some(ch(channel)), types: Vec::new(), lease_ms: 30_000, dispatch: false });
        let more = self.call(session, Call::Window { join: req, count, bytes: 0 });
        effects.sends.extend(more.sends);
        effects
    }

    /// The join id [`H::join`] gave `session` on the channel labelled `channel`.
    pub fn join_id(&self, session: SessionId, channel: &str) -> JoinId {
        (session, self.joined[&(session, channel.to_string())])
    }

    pub fn complete(&mut self, session: SessionId, assignment: &Assignment, follow_ups: Vec<Envelope>) -> Effects {
        let seq = self.next_seq(session);
        self.call(session, Call::Complete { seq, id: assignment.event.id, worker: wid(session), follow_ups })
    }

    /// The slot holding `id`.
    pub fn slot(&self, id: EventId) -> Option<&Slot> {
        self.s.slots.by_id(&id).and_then(|index| self.s.slots.get(index))
    }

    pub fn waiting(&self, channel: &str) -> usize {
        self.s.routing.queues().filter(|(key, _)| key.0 == ch(channel)).map(|(_, queue)| queue.len()).sum()
    }
}
