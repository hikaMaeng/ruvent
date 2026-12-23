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
            let mut best: Option<(WorkKey, Index)> = None;
            for lane in lanes {
                if let Some((key, index, len)) = self.head(&lane) {
                    let fits = self.routing.fits(id, len);
                    if fits && best.as_ref().is_none_or(|(best, _)| key < *best) {
                        best = Some((key, index));
                    }
                }
            }
            let Some((_, index)) = best else { return };
            self.push_assignment(id, index);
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
            self.push_assignment(&member, index);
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
                self.send(id.0, Outbound::Pending { join: id.1 });
                return;
            }
        }
    }

    /// The first event of the lane.
    fn head(&self, key: &LaneKey) -> Option<(WorkKey, Index, u64)> {
        let (&work_key, &index) = self.routing.queue(key)?.first_key_value()?;
        Some((work_key, index, self.slots.get(index)?.len()))
    }

    /// Hands the event to the join: one step for assignment, claim and delivery.
    fn push_assignment(&mut self, id: &JoinId, index: Index) {
        let Some((lease_ms, worker)) = self.routing.lease(id) else { return };
        let until = self.now.saturating_add(lease_ms);
        let attempt = Attempt { lease_ms, until, worker, join: Some(*id) };
        let Some(event) = self.start(index, attempt) else { return };
        let more = self.routing.more_after_assignment(id);
        self.send(id.0, Outbound::Assign(Assignment { event, lease_ms, until, more }));
    }
}
