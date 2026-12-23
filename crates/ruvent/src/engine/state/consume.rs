//! Session joins, claim acquisition, lease extension and disconnect.

use super::lanes::{LaneKey, Subscription};
use super::slots::{Attempt, Index, JoinId, Place, Slot};
use super::wheel::Due;
use super::{Granted, State};
use crate::engine::config::Method;
use crate::engine::ops::{Assignment, FaultKind, Outbound, Refusal, SessionId};
use crate::envelope::{Channel, Envelope, EventId, WorkKey, WorkerId};

impl State {
    /// `Join`: needs the claim grant (2.7) and a worker uuid (never nil). The
    /// channel, if any, must be a UUIDv7.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn join(&mut self, session: SessionId, granted: Granted, req: u32, worker: WorkerId, channel: Option<Channel>, types: Vec<u16>, lease_ms: u64, dispatch: bool) {
        let refuse = |state: &mut State, reason| state.send(session, Outbound::Refused { req, reason });
        if worker == [0; 16] || (channel.is_none() && (types.is_empty() || dispatch)) || channel.is_some_and(|channel| !channel.is_valid()) {
            return refuse(self, Refusal::Malformed);
        }
        let mut types = types;
        types.sort_unstable();
        types.dedup();
        if !granted.allows(Method::Claim) {
            return refuse(self, Refusal::Forbidden);
        }
        let id = (session, req);
        match self.routing.install(id, Subscription { channel, types, worker, lease_ms, dispatch }) {
            Err(reason) => return refuse(self, reason),
            Ok(Some(old)) if old != id => {
                for index in self.routing.attempts(&id) {
                    if let Some(Place::Claimed(attempt)) = self.slots.get_mut(index).map(|slot| &mut slot.place) {
                        if attempt.join == Some(old) {
                            attempt.join = Some(id);
                        }
                    }
                }
            }
            Ok(_) => {}
        }
        self.send(session, Outbound::Joined { req });
    }

    /// Releases the disconnected session's unwritten assignments and shortens its other leases.
    pub(super) fn part(&mut self, session: SessionId, unwritten: &[EventId]) {
        let attempts = self.routing.part_session(session);
        let grace = super::millis(self.config.reconnect_grace);
        for index in attempts {
            let generation = self.slots.generation(index);
            let now = self.now;
            let Some(slot) = self.slots.get_mut(index) else { continue };
            let id = slot.fixed.id;
            let Place::Claimed(attempt) = &mut slot.place else { continue };
            attempt.join = None;
            if unwritten.contains(&id) {
                // Never fully written: the worker cannot have started it.
                self.release_unwritten(index);
            } else {
                let until = now.saturating_add(grace);
                if until < attempt.until {
                    attempt.until = until;
                    self.wheel.wake_at(until, index, generation, Due::Lease);
                }
            }
        }
    }

    /// Assignments that found their connection gone: their workers never saw
    /// them, so the events wait again at once, their failure count unchanged.
    /// Called after the connections were closed.
    pub fn unsent(&mut self, assignments: &[(EventId, WorkerId)]) {
        for (id, worker) in assignments {
            let Some(index) = self.slots.by_id(id) else { continue };
            if self.slots.get(index).and_then(|slot| slot.attempt()).is_some_and(|attempt| attempt.worker == *worker) {
                self.release_unwritten(index);
            }
        }
    }

    pub(super) fn signal_pending(&mut self, lane: &LaneKey) {
        for (session, join) in self.routing.signal_lane(lane) {
            self.send(session, Outbound::Pending { join });
        }
    }

    /// Marks the event claimed by `attempt` — its worker uuid, and the lease
    /// on the wheel — and returns it as it goes out.
    pub(super) fn start(&mut self, index: Index, attempt: Attempt) -> Option<Envelope> {
        let generation = self.slots.generation(index);
        let slot = self.slots.get_mut(index)?;
        let until = attempt.until;
        self.routing.start_claim(&slot.lane(), &slot.fixed.key, attempt.join, index, slot.len());
        slot.place = Place::Claimed(attempt);
        let event = slot.envelope();
        self.wheel.wake_at(until, index, generation, Due::Lease);
        Some(event)
    }

    /// Explicit `Claim{id}`: the event with this id, whichever lane it waits
    /// in.
    pub(super) fn claim(&mut self, session: SessionId, granted: Granted, req: u32, id: EventId, worker: WorkerId, lease_ms: u64) {
        let refuse = |state: &mut State, reason| state.send(session, Outbound::Refused { req, reason });
        if worker == [0; 16] {
            return refuse(self, Refusal::Malformed);
        }
        let Some((index, slot)) = self.slot_for_id(&id) else { return refuse(self, Refusal::Missing) };
        if !granted.allows(Method::Claim) {
            return refuse(self, Refusal::Forbidden);
        }
        let join = self.routing.join_for(session, &slot.lane(), &worker);
        self.claim_slot(session, req, index, join, worker, lease_ms);
    }

    /// A client can select an event from an earlier page. Its work key names
    /// that registration even if the producer later reuses the same event id.
    pub(super) fn claim_candidate(&mut self, session: SessionId, granted: Granted, req: u32, join: u32, id: EventId, key: WorkKey) {
        let refuse = |state: &mut State, reason| state.send(session, Outbound::Refused { req, reason });
        if !granted.allows(Method::Claim) {
            return refuse(self, Refusal::Forbidden);
        }
        let join = (session, join);
        let Some((lease_ms, worker)) = self.routing.lease(&join) else { return refuse(self, Refusal::Malformed) };
        let Some((index, slot)) = self.slot_for_id(&id) else { return refuse(self, Refusal::Missing) };
        if key != slot.fixed.key || !self.routing.selects(&join, &slot.lane()) {
            return refuse(self, Refusal::Missing);
        }
        self.claim_slot(session, req, index, Some(join), worker, lease_ms);
    }

    fn slot_for_id(&self, id: &EventId) -> Option<(Index, &Slot)> {
        let index = self.slots.by_id(id)?;
        Some((index, self.slots.get(index)?))
    }

    fn claim_slot(&mut self, session: SessionId, req: u32, index: Index, join: Option<JoinId>, worker: WorkerId, lease_ms: u64) {
        let Some(connection) = self.sessions.get(&session) else { return };
        match self.slots.get(index).filter(|slot| slot.len() <= connection.max_body).map(|slot| &slot.place) {
            Some(Place::Waiting) => {}
            Some(Place::Claimed(_)) => return self.send(session, Outbound::Refused { req, reason: Refusal::AlreadyClaimed }),
            _ => return self.send(session, Outbound::Refused { req, reason: Refusal::Missing }),
        }
        let until = self.now.saturating_add(lease_ms);
        if let Some(event) = self.start(index, Attempt { lease_ms, until, worker, join }) {
            self.send(session, Outbound::Claimed { req, assignment: Assignment { event, lease_ms, until, more: false } });
        }
    }

    /// The claimed event `id` if `worker` holds it: both must match. A report
    /// that matches nothing — the claim ran out and went elsewhere, or the
    /// event is gone — is late or stale: counted, not told (2.7). A nil
    /// worker is a fault: every claim names one.
    pub(super) fn attempt_for(&mut self, session: SessionId, id: EventId, worker: WorkerId) -> Option<Index> {
        if worker == [0; 16] {
            self.fault(session, FaultKind::Malformed, "a report on a claim must name the worker uuid");
            return None;
        }
        let current = self.slots.by_id(&id).and_then(|index| self.slots.get(index).and_then(|slot| slot.attempt()).map(|attempt| (index, attempt.worker)));
        match current {
            Some((index, holder)) if holder == worker => Some(index),
            _ => {
                self.counters.stale += 1;
                None
            }
        }
    }

    /// `Extend`: re-arms the lease at its length from now, and moves the
    /// attempt to this connection's join that selects its lane, if it has one (2.4).
    pub(super) fn extend(&mut self, session: SessionId, id: EventId, worker: WorkerId) {
        let Some(index) = self.attempt_for(session, id, worker) else { return };
        let generation = self.slots.generation(index);
        let now = self.now;
        let Some(slot) = self.slots.get_mut(index) else { return };
        let (len, lane) = (slot.len(), slot.lane());
        let Place::Claimed(attempt) = &mut slot.place else { return };
        let until = now.saturating_add(attempt.lease_ms);
        if attempt.until != until {
            attempt.until = until;
            self.wheel.wake_at(until, index, generation, Due::Lease);
        }
        if let Some(target) = self.routing.join_for(session, &lane, &worker) {
            if attempt.join != Some(target) {
                let previous = attempt.join.replace(target);
                self.routing.transfer_claim(previous, target, index, len);
            }
        }
    }
}
