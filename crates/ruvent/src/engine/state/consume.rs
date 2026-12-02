//! Session joins, claim acquisition, lease extension and disconnect.

use super::lanes::{LaneKey, Subscription};
use super::slots::{Attempt, Index, JoinId, Place, Slot};
use super::wheel::Due;
use super::State;
use crate::engine::config::Method;
use crate::engine::ops::{Assignment, FaultKind, Outbound, Refusal, SessionId};
use crate::envelope::{Channel, EventId, WorkKey, WorkerId};
use crate::journal::Record;
use crate::names::Name;

impl State {
    /// `Join`: needs the claim grant (2.7) and a worker uuid (never nil). The
    /// channel, if any, must be a UUIDv7.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn join(&mut self, session: SessionId, credential: &Name, req: u32, worker: WorkerId, channel: Option<Channel>, types: Vec<u16>, lease_ms: u64, dispatch: bool) {
        let refuse = |state: &mut State, reason| state.send(session, Outbound::Refused { req, reason }, None);
        if worker == [0; 16] || (channel.is_none() && (types.is_empty() || dispatch)) || channel.is_some_and(|channel| !channel.is_valid()) {
            return refuse(self, Refusal::Malformed);
        }
        let mut types = types;
        types.sort_unstable();
        types.dedup();
        if !self.allowed(credential, Method::Claim) {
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
        self.send(session, Outbound::Joined { req }, None);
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
                attempt.until = attempt.until.min(now.saturating_add(grace));
                let until = attempt.until;
                self.wheel.wake_at(until, index, generation, Due::Lease);
            }
        }
    }

    pub(super) fn signal_pending(&mut self, lane: &LaneKey) {
        for member in self.routing.candidates(lane) {
            if self.routing.signal(&member) {
                self.send(member.0, Outbound::Pending { join: member.1 }, None);
            }
        }
    }

    /// Marks the event claimed by `attempt`: its worker uuid, the lease on the
    /// wheel, and `Claim` journaled.
    pub(super) fn start(&mut self, index: Index, attempt: Attempt) -> Option<()> {
        let generation = self.slots.generation(index);
        let slot = self.slots.get_mut(index)?;
        let (until, lease_ms, worker) = (attempt.until, attempt.lease_ms, attempt.worker);
        self.routing.start_claim(&slot.lane(), &slot.fixed.key, attempt.join, index, slot.len());
        slot.place = Place::Claimed(attempt);
        let (durable, key) = (slot.fixed.durable, slot.fixed.key);
        self.wheel.wake_at(until, index, generation, Due::Lease);
        if durable {
            self.record_for(index, Record::Claim { key, lease_ms, worker });
        }
        Some(())
    }

    /// Explicit `Claim{id}`: the event with this id, whichever lane it waits
    /// in. Under Strict the response to this legacy call waits for the
    /// registration to reach disk (2.7).
    pub(super) fn claim(&mut self, session: SessionId, credential: &Name, req: u32, id: EventId, worker: WorkerId, lease_ms: u64) {
        let refuse = |state: &mut State, reason| state.send(session, Outbound::Refused { req, reason }, None);
        if worker == [0; 16] {
            return refuse(self, Refusal::Malformed);
        }
        let Some((index, slot)) = self.slot_for_id(&id) else { return refuse(self, Refusal::Missing) };
        if !self.allowed(credential, Method::Claim) {
            return refuse(self, Refusal::Forbidden);
        }
        let join = self.routing.join_for(session, &slot.lane(), &worker);
        self.claim_slot(session, req, index, join, worker, lease_ms);
    }

    /// A client can select an event from an earlier page. Its work key names
    /// that registration even if the producer later reuses the same event id.
    pub(super) fn claim_candidate(&mut self, session: SessionId, credential: &Name, req: u32, join: u32, id: EventId, key: WorkKey) {
        let refuse = |state: &mut State, reason| state.send(session, Outbound::Refused { req, reason }, None);
        if !self.allowed(credential, Method::Claim) {
            return refuse(self, Refusal::Forbidden);
        }
        let join = (session, join);
        let Some((lease_ms, worker)) = self.routing.lease(&join) else { return refuse(self, Refusal::Malformed) };
        let Some((index, slot)) = self.slot_for_id(&id) else { return refuse(self, Refusal::Missing) };
        if !self.visible(slot) || key != slot.fixed.key || !self.routing.selects(&join, &slot.lane()) {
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
            Some(Place::Claimed(_)) => return self.send(session, Outbound::Refused { req, reason: Refusal::AlreadyClaimed }, None),
            _ => return self.send(session, Outbound::Refused { req, reason: Refusal::Missing }, None),
        }
        let until = self.now.saturating_add(lease_ms);
        if self.start(index, Attempt { lease_ms, until, worker, join }).is_none() {
            return;
        }
        let gate = self.gate_for(index);
        if let Some(event) = self.slots.get(index).map(|slot| slot.envelope()) {
            self.send_event(session, Outbound::Claimed { req, assignment: Assignment { event, lease_ms, until, more: false } }, gate, index);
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
    /// Never journaled: a restart re-arms every lease anyway.
    pub(super) fn extend(&mut self, session: SessionId, id: EventId, worker: WorkerId) {
        let Some(index) = self.attempt_for(session, id, worker) else { return };
        let generation = self.slots.generation(index);
        let now = self.now;
        let Some(slot) = self.slots.get_mut(index) else { return };
        let len = slot.len();
        let lane = slot.lane();
        let Some(target) = self.routing.join_for(session, &lane, &worker) else {
            let Some(Place::Claimed(attempt)) = self.slots.get_mut(index).map(|slot| &mut slot.place) else { return };
            attempt.until = now.saturating_add(attempt.lease_ms);
            let until = attempt.until;
            self.wheel.wake_at(until, index, generation, Due::Lease);
            return;
        };
        let Some(slot) = self.slots.get_mut(index) else { return };
        let Place::Claimed(attempt) = &mut slot.place else { return };
        attempt.until = now.saturating_add(attempt.lease_ms);
        let until = attempt.until;
        if attempt.join != Some(target) {
            let previous = attempt.join.replace(target);
            self.routing.transfer_claim(previous, target, index, len);
        }
        self.wheel.wake_at(until, index, generation, Due::Lease);
    }
}
