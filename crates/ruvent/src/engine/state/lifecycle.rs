//! An event's way out and back: completion, release, lease expiry, and the
//! moves between lane and wheel (2.4). The server counts failures and never
//! acts on the count: what to do after so many is the worker's (requirement 6).

use super::hash::FastMap;
use super::lanes::ClaimEnd;
use super::slots::{Index, Place, Slot};
use super::wheel::{Due, Entry};
use super::{Granted, State};
use crate::engine::config::Method;
use crate::engine::ops::{FaultKind, Outbound, SessionId};
use crate::envelope::{Digest, Envelope, EventId, Kind, WorkerId};

impl State {
    /// `Complete`: everything is checked before anything changes. Either the
    /// event goes and every follow-up is registered in the same step, or
    /// nothing happens.
    pub(super) fn complete(&mut self, session: SessionId, granted: Granted, id: EventId, worker: WorkerId, follow_ups: Vec<Envelope>) {
        let Some(index) = self.attempt_for(session, id, worker) else { return };
        if !granted.allows(Method::Complete) {
            return self.fault(session, FaultKind::Forbidden, "the credential may not complete");
        }
        if follow_ups.len() > self.config.max_follow_ups {
            return self.fault(session, FaultKind::Malformed, "more follow-ups than one completion may register");
        }
        // A follow-up whose id is active, or repeats a sibling's, is dropped
        // when the content is the same and refuses the completion when not (2.3).
        let mut chosen: FastMap<EventId, Digest> = FastMap::default();
        let mut kept = Vec::with_capacity(follow_ups.len());
        for follow_up in follow_ups {
            let Some(follow_up) = self.admit(session, granted, follow_up) else { return };
            if follow_up.kind == Kind::Claimable && !follow_up.id.is_nil() {
                let digest = Digest::of(&follow_up.payload);
                // The parent leaves in this step, so its own id is free for a follow-up.
                if let Some(active) = self.slots.by_id(&follow_up.id).filter(|active| *active != index) {
                    if self.slots.get(active).is_some_and(|slot| slot.digest() == digest) {
                        continue;
                    }
                    return self.fault(session, FaultKind::FollowUpConflict, "a follow-up's id is active with other content");
                }
                match chosen.insert(follow_up.id, digest) {
                    Some(earlier) if earlier == digest => continue,
                    Some(_) => return self.fault(session, FaultKind::FollowUpConflict, "two follow-ups share an id with different content"),
                    None => {}
                }
            }
            kept.push(follow_up);
        }

        if self.remove_event(index).is_none() {
            return;
        }
        for follow_up in kept {
            match follow_up.kind {
                Kind::Claimable => self.enqueue(follow_up),
                Kind::Dispatch => self.deliver(follow_up),
            }
        }
    }

    /// `Release`: the worker uuid leaves the event, which waits again (after
    /// `delay_ms`); with `failed`, a failure report, its failure count rises
    /// first. Another worker may then claim it.
    pub(super) fn give_back(&mut self, session: SessionId, granted: Granted, id: EventId, worker: WorkerId, delay_ms: u64, failed: bool) {
        let Some(index) = self.attempt_for(session, id, worker) else { return };
        if !granted.allows(Method::Complete) {
            return self.fault(session, FaultKind::Forbidden, "the credential may not release");
        }
        if !self.end_attempt(index, ClaimEnd::Released) {
            return;
        }
        let Some(slot) = self.slots.get_mut(index) else { return };
        if failed {
            slot.failures = slot.failures.saturating_add(1);
        }
        if delay_ms == 0 {
            return self.wait(index);
        }
        let until = self.now.saturating_add(delay_ms);
        slot.place = Place::Delayed { until };
        let generation = self.slots.generation(index);
        self.wheel.wake_at(until, index, generation, Due::Visible);
    }

    /// A closed connection's assignment that was never fully written goes back
    /// at once, its failure count unchanged (2.4).
    pub(super) fn release_unwritten(&mut self, index: Index) {
        if self.end_attempt(index, ClaimEnd::Released) {
            self.wait(index);
        }
    }

    /// The lease ran out: the event waits again in its place, one failure
    /// more, and the join's window closes (2.4).
    fn reclaim(&mut self, index: Index) {
        if !self.end_attempt(index, ClaimEnd::Expired) {
            return;
        }
        self.counters.reclaimed += 1;
        let Some(slot) = self.slots.get_mut(index) else { return };
        slot.failures = slot.failures.saturating_add(1);
        self.wait(index);
    }

    /// Ends the attempt at `index`: the join gets its room back. The slot is left with no place; the caller gives it one.
    fn end_attempt(&mut self, index: Index, reason: ClaimEnd) -> bool {
        let Some(slot) = self.slots.get_mut(index) else { return false };
        let Some(attempt) = slot.attempt() else { return false };
        if let Some(id) = attempt.join {
            self.routing.release_claim(&id, index, slot.len(), reason);
        }
        slot.place = Place::Waiting;
        true
    }

    /// Takes an event out of the ledger wherever it is: lane, wheel, attempt.
    pub(super) fn remove_event(&mut self, index: Index) -> Option<Slot> {
        let slot = self.slots.remove(index)?;
        match &slot.place {
            Place::Waiting => self.routing.remove_waiting(&slot.lane(), &slot.fixed.key),
            Place::Delayed { .. } => {}
            Place::Claimed(attempt) => {
                if let Some(id) = attempt.join {
                    self.routing.release_claim(&id, index, slot.len(), ClaimEnd::Released);
                }
            }
        }
        self.slot_bytes = self.slot_bytes.saturating_sub(self.usage(&slot));
        Some(slot)
    }

    /// Puts the event in its lane: waiting, announced, offered.
    pub(super) fn wait(&mut self, index: Index) {
        let Some(slot) = self.slots.get_mut(index) else { return };
        slot.place = Place::Waiting;
        let (lane, key) = (slot.lane(), slot.fixed.key);
        if self.subscribers.any(&lane.0) {
            let notice = slot.envelope().notice();
            for session in self.subscribers.of(&lane.0, std::iter::empty()) {
                self.send(session, Outbound::Notice(notice.clone()));
            }
        }
        self.routing.enqueue(&lane, key, index);
        self.to_offer.push(lane);
    }

    /// Drops the wheel's stale entries once they are the majority.
    pub(super) fn sweep_wheel(&mut self) {
        if !self.wheel.crowded(self.slots.len()) {
            return;
        }
        let slots = &self.slots;
        self.wheel.sweep(|entry: &Entry| {
            slots.current(entry.index, entry.generation).is_some_and(|slot| match (&slot.place, entry.due) {
                (Place::Claimed(attempt), Due::Lease) => attempt.until == entry.at,
                (Place::Delayed { until }, Due::Visible) => *until == entry.at,
                _ => false,
            })
        });
    }

    /// Leases that ran out and delays that are over.
    pub(super) fn process_due(&mut self) {
        while let Some(entry) = self.wheel.pop_due(self.now) {
            let Some(slot) = self.slots.current(entry.index, entry.generation) else { continue };
            let now = self.now;
            let reclaim = match (entry.due, &slot.place) {
                (Due::Lease, Place::Claimed(attempt)) if attempt.until <= now => Some(true),
                (Due::Visible, Place::Delayed { until }) if *until <= now => Some(false),
                _ => None,
            };
            match reclaim {
                Some(true) => self.reclaim(entry.index),
                Some(false) => self.wait(entry.index),
                None => {}
            }
        }
    }
}
