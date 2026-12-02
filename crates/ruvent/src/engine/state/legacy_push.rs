//! Legacy positive windows grant the server permission to push assignments.
//! Pull workers leave their windows closed and claim a candidate explicitly.

use super::lanes::LaneKey;
use super::slots::{Attempt, Index, JoinId};
use super::State;
use crate::engine::ops::{Assignment, FaultKind, Outbound, SessionId};
use crate::envelope::WorkKey;

impl State {
    /// `Window`: the absolute number of assignments and bytes this join may hold (2.4).
    pub(super) fn window(&mut self, session: SessionId, join: u32, count: u32, bytes: u64) {
        let id: JoinId = (session, join);
        let Some(room) = self.routing.set_window(&id, count, bytes) else {
            return self.fault(session, FaultKind::Malformed, "a window for a join this connection does not have");
        };
        // A window said while full (0 included) and work it could take
        // already waits is told `Pending` now, not only when more work
        // arrives: a worker that joins a server with a backlog hears it
        // (2.4, at most once per `Window`).
        if !room {
            self.signal_waiting(&id);
        }
    }

    /// Gives a join that has room the earliest eligible head of its lanes,
    /// until it is full or nothing fits (2.4). A join without a channel looks
    /// at every lane of its types: the cost is one head per such lane, and a
    /// lane only it takes exists only while it has waiting events.
    pub(super) fn fill_window(&mut self, id: &JoinId) {
        loop {
            if !self.routing.has_room(id) {
                return;
            }
            let lanes = self.routing.lanes_of(id);
            let mut best: Option<(WorkKey, Index, LaneKey)> = None;
            for lane in lanes {
                if let Some((key, index, len)) = self.head(&lane) {
                    let fits = self.routing.fits(id, len);
                    if fits && best.as_ref().is_none_or(|(best, _, _)| key < *best) {
                        best = Some((key, index, lane));
                    }
                }
            }
            let Some((_, index, lane)) = best else { return };
            self.push_assignment(id, &lane, index);
        }
    }

    /// Assigns the lane's eligible heads to members with room, round robin in
    /// join order. Returns true when visible work remains for a notification.
    pub(super) fn offer_to_windows(&mut self, lane: &LaneKey) -> bool {
        loop {
            let Some((_, index, len)) = self.head(lane) else { return false };
            let Some(member) = self.routing.pick(lane, len) else {
                return true;
            };
            self.push_assignment(&member, lane, index);
        }
    }

    /// `Pending` to one join whose lanes have an eligible head.
    fn signal_waiting(&mut self, id: &JoinId) {
        if self.routing.signalled(id) {
            return;
        }
        for lane in self.routing.lanes_of(id) {
            if self.head(&lane).is_some() {
                self.routing.signal(id);
                self.send(id.0, Outbound::Pending { join: id.1 }, None);
                return;
            }
        }
    }

    /// The first event of the lane that may be assigned now: its head, or,
    /// under Strict, nothing while the head's registration is not on disk —
    /// the rest of the lane is newer (2.7).
    fn head(&self, key: &LaneKey) -> Option<(WorkKey, Index, u64)> {
        let (&work_key, &index) = self.routing.queue(key)?.first_key_value()?;
        let slot = self.slots.get(index)?;
        if !self.visible(slot) {
            return None;
        }
        Some((work_key, index, slot.len()))
    }

    /// Hands the event to the join: one step for assignment, claim and delivery.
    fn push_assignment(&mut self, id: &JoinId, lane: &LaneKey, index: Index) {
        let Some((lease_ms, worker)) = self.routing.lease(id) else { return };
        let until = self.now.saturating_add(lease_ms);
        let attempt = Attempt { lease_ms, until, worker, join: Some(*id) };
        if self.start(index, attempt).is_none() {
            return;
        }
        let more = self.routing.more_after_assignment(id);
        if let Some((event, cold)) = self.slots.get(index).map(|slot| (slot.envelope(), slot.cold())) {
            self.send_event(id.0, Outbound::Assign(Assignment { event, lease_ms, until, more }), None, index);
            if cold {
                self.read_ahead(lane);
            }
        }
    }
}
