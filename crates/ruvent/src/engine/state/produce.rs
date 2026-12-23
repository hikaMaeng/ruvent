//! The production path: admission, registration, deletion, dispatch (2.3).

use super::slots::{Fixed, Index, Place, Slot};
use super::wheel::Due;
use super::{Granted, State};
use crate::engine::config::Method;
use crate::engine::ops::{DeleteFailure, FaultKind, Outbound, Role, SessionId};
use crate::envelope::{Channel, Digest, Envelope, EventId, Kind, WorkKey, SERVER_TYPE};
use bytes::{BufMut, Bytes, BytesMut};

fn delete_payload(id: EventId, failure: Option<DeleteFailure>) -> Bytes {
    let mut payload = BytesMut::with_capacity(17);
    payload.put_slice(&id.0);
    payload.put_u8(failure.map_or(0, |failure| failure as u8));
    payload.freeze()
}

impl State {
    /// Checks a registration request or a follow-up. Faults (once per kind)
    /// and returns `None` when it may not be applied.
    pub(super) fn admit(&mut self, session: SessionId, granted: Granted, event: Envelope) -> Option<Envelope> {
        if event.failures != 0 || event.key.is_some() || event.worker.is_some() {
            self.fault(session, FaultKind::Malformed, "a request may not carry failures, a work key or a worker");
            return None;
        }
        if !event.channel.is_valid() {
            self.fault(session, FaultKind::Malformed, "the channel is not a UUIDv7");
            return None;
        }
        if event.event_type == SERVER_TYPE {
            self.fault(session, FaultKind::Malformed, "type 0 is the server's own");
            return None;
        }
        if event.kind == Kind::Dispatch && event.not_before.is_some() {
            self.fault(session, FaultKind::Malformed, "not_before is for claimable events");
            return None;
        }
        if !event.id.is_nil() && !event.id.is_uuid() {
            self.fault(session, FaultKind::InvalidId, "the id is neither nil nor a UUID");
            return None;
        }
        let method = match event.kind {
            Kind::Claimable => Method::RegisterClaimable,
            Kind::Dispatch => Method::RegisterDispatch,
        };
        if !granted.allows(method) {
            self.fault(session, FaultKind::Forbidden, "the credential may not register this kind");
            return None;
        }
        Some(event)
    }

    /// `Register` from a production connection, or an emit from a work connection.
    pub(super) fn register(&mut self, session: SessionId, role: Role, granted: Granted, event: Envelope) {
        if role == Role::Work && event.kind == Kind::Claimable {
            return self.fault(session, FaultKind::Malformed, "a work connection registers dispatch events only");
        }
        let Some(event) = self.admit(session, granted, event) else { return };
        match event.kind {
            Kind::Dispatch => self.deliver(event),
            Kind::Claimable => {
                if !event.id.is_nil() {
                    if let Some(index) = self.slots.by_id(&event.id) {
                        return self.same_id(session, index, &event, FaultKind::IdConflict);
                    }
                }
                if !self.has_memory(event.payload.len()) {
                    self.overloaded = true;
                    self.counters.overloaded += 1;
                    return self.fault(session, FaultKind::Overloaded, "the server is out of memory for waiting events; this registration was not taken");
                }
                self.enqueue(event);
            }
        }
    }

    /// An active event already has this id: the same content is a duplicate
    /// and is dropped silently; other content is a conflict (2.3).
    fn same_id(&mut self, session: SessionId, index: Index, event: &Envelope, conflict: FaultKind) {
        let same = self.slots.get(index).is_some_and(|slot| slot.digest() == Digest::of(&event.payload));
        if same {
            self.counters.duplicates += 1;
        } else {
            self.fault(session, conflict, "an active event has this id with other content");
        }
    }

    /// Queues an admitted claimable event (its id may still be nil).
    pub(super) fn enqueue(&mut self, mut event: Envelope) {
        // An id the server chose is never offered twice, so only a chosen
        // one needs its digest kept.
        let digest = (!event.id.is_nil()).then(|| Digest::of(&event.payload));
        if digest.is_none() {
            event.id = self.fresh_id();
        }
        let key = self.next_key();
        let not_before = event.not_before.map(|delay| self.now.saturating_add(delay));
        let fixed = Fixed { id: event.id, key, event_type: event.event_type, not_before, registered_at: self.now, digest };
        let slot = Slot { fixed, channel: event.channel, failures: 0, place: Place::Waiting, payload: event.payload };
        if self.collects(event.event_type) {
            self.effects.observed.push(slot.envelope());
        }
        self.slot_bytes += self.usage(&slot);
        let index = self.slots.insert(slot);
        match not_before {
            Some(until) if until > self.now => {
                if let Some(slot) = self.slots.get_mut(index) {
                    slot.place = Place::Delayed { until };
                }
                let generation = self.slots.generation(index);
                self.wheel.wake_at(until, index, generation, Due::Visible);
            }
            _ => self.wait(index),
        }
    }

    /// Hands a dispatch event to the channel's subscribers and dispatch joins
    /// as of now, and forgets it.
    pub(super) fn deliver(&mut self, event: Envelope) {
        for session in self.subscribers.of(&event.channel, self.routing.dispatch_sessions(&event.channel)) {
            self.send(session, Outbound::Delivery(event.clone()));
        }
        if self.collects(event.event_type) {
            self.effects.observed.push(event);
        }
    }

    /// Whether the operational snapshot takes events of this type.
    fn collects(&self, event_type: u16) -> bool {
        self.config.snapshot.as_ref().is_some_and(|snapshot| snapshot.wants(event_type))
    }

    /// `Delete`: a waiting (or delayed) event goes; the outcome is a dispatch
    /// event of type 0 on `result` either way.
    pub(super) fn delete(&mut self, session: SessionId, granted: Granted, id: EventId, result: Channel, key: Option<WorkKey>) {
        if !result.is_valid() {
            return self.fault(session, FaultKind::Malformed, "the result channel is not a UUIDv7");
        }
        if !granted.allows(Method::Delete) {
            return self.fault(session, FaultKind::Forbidden, "the credential may not delete");
        }
        let found = self.slots.by_id(&id);
        let failure = match found.and_then(|index| self.slots.get(index).map(|slot| (index, slot))) {
            None => Some(DeleteFailure::Missing),
            Some((_, slot)) if key.is_some_and(|key| key != slot.fixed.key) => Some(DeleteFailure::OtherRegistration),
            Some((_, slot)) if slot.attempt().is_some() => Some(DeleteFailure::Claimed),
            Some(_) => None,
        };
        if let (None, Some(index)) = (failure, found) {
            self.remove_event(index);
        }
        let notice = Envelope { id: self.fresh_id(), ..Envelope::dispatch(result, SERVER_TYPE, delete_payload(id, failure)) };
        self.deliver(notice);
    }
}
