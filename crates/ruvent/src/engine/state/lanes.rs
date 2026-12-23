//! Lanes and joins.

use super::hash::{FastMap, FastSet};
use super::slots::{Index, JoinId};
use crate::engine::ops::{Refusal, SessionId};
use crate::envelope::{Channel, WorkKey, WorkerId};
use std::collections::BTreeMap;

/// A lane's key: (channel, type). Waiting order is per lane, because workers
/// join by type and one lane per channel would let an unsupported type at the
/// head block the rest (2.1).
pub(super) type LaneKey = (Channel, u16);

/// One lane.
///
/// | key | (channel, type) |
/// | --- | --- |
/// | scope | one engine |
/// | lifetime | while it has waiting events or members |
/// | bound | the waiting events of the lane, plus its members |
/// | cleared by | the ledger, when the queue and the members are both empty (`Routing::tidy`) |
#[derive(Debug, Default)]
struct Lane {
    /// Waiting events by work key: the waiting order.
    queue: BTreeMap<WorkKey, Index>,
    /// The channel joins that take from this lane, in join order. Joins
    /// without a channel are not stored here (`Routing::taker` adds them),
    /// so a lane only they take goes when its queue is empty and a channel per
    /// request leaves no lane behind.
    members: Vec<JoinId>,
    /// Where the next round-robin pick starts, over the members and then the
    /// joins by type ([`Routing::taker`]). It may point past the end after a
    /// join left; a pick takes it modulo the count.
    cursor: usize,
}

impl Lane {
    pub fn is_idle(&self) -> bool {
        self.queue.is_empty() && self.members.is_empty()
    }

    pub fn drop_member(&mut self, join: &JoinId) {
        if let Some(at) = self.members.iter().position(|member| member == join) {
            self.members.remove(at);
            if self.cursor > at {
                self.cursor -= 1;
            }
        }
    }
}

/// One join: a work connection taking a selection of lanes.
///
/// | key | (work connection, the `req` of its `Join`) |
/// | --- | --- |
/// | scope | one engine |
/// | lifetime | `Join` to the connection's close |
/// | bound | the window the worker opened (`count`, `bytes`) |
/// | cleared by | the ledger, at the connection's close |
#[derive(Debug)]
struct Join {
    /// `None`: every channel.
    channel: Option<Channel>,
    /// Empty: every type.
    types: Vec<u16>,
    /// The worker uuid its assignments are claimed under (its `Join` said it).
    worker: WorkerId,
    lease_ms: u64,
    /// The window: assignments and payload bytes (`0`: no byte bound) held at once.
    count: u32,
    bytes: u64,
    /// Total payload bytes of the held attempts. The set itself gives the count.
    claimed_bytes: u64,
    /// `Pending` (or `more`) was sent since the last `Window`.
    signalled: bool,
    /// Join order, for round robin.
    order: u64,
    /// The channel's dispatch events come to this connection.
    dispatch: bool,
    /// The lanes it is a member of: a channel join's only. A join without a
    /// channel finds its lanes by type (`Routing::typed_lanes`).
    lanes: Vec<LaneKey>,
    /// The attempts that count against it.
    attempts: FastSet<Index>,
}

impl Join {
    /// Whether it selects the lane.
    fn selects(&self, lane: &LaneKey) -> bool {
        self.channel.is_none_or(|channel| channel == lane.0) && (self.types.is_empty() || self.types.contains(&lane.1))
    }

    /// Whether it is this selection.
    fn is(&self, channel: &Option<Channel>, types: &[u16]) -> bool {
        self.channel == *channel && self.types == types
    }

    /// Whether some lane is selected by both it and this selection.
    fn overlaps(&self, channel: &Option<Channel>, types: &[u16]) -> bool {
        let channels = match (&self.channel, channel) {
            (Some(own), Some(other)) => own == other,
            _ => true,
        };
        channels && (self.types.is_empty() || types.is_empty() || types.iter().any(|kind| self.types.contains(kind)))
    }

    fn has_room(&self) -> bool {
        self.attempts.len() < self.count as usize && (self.bytes == 0 || self.claimed_bytes < self.bytes)
    }

    /// Whether an event of `len` payload bytes fits. A join holding nothing
    /// takes one event over its byte bound, or a big event would block the
    /// lane for good (2.4, like `fetch.max.bytes`).
    fn fits(&self, len: u64) -> bool {
        self.attempts.len() < self.count as usize && (self.bytes == 0 || self.attempts.is_empty() || self.claimed_bytes + len <= self.bytes)
    }
}

/// All routing indexes and join occupancy share one mutation boundary. Slot
/// state and outbound effects are still owned by the ledger.
#[derive(Default)]
pub(super) struct Routing {
    lanes: FastMap<LaneKey, Lane>,
    joins: FastMap<JoinId, Join>,
    channel_joins: FastMap<Channel, Vec<JoinId>>,
    type_joins: FastMap<u16, Vec<JoinId>>,
    typed_lanes: FastMap<u16, FastSet<LaneKey>>,
    session_joins: FastMap<SessionId, Vec<u32>>,
    dispatch: FastMap<Channel, Vec<JoinId>>,
    next_order: u64,
    to_fill: Vec<JoinId>,
}

#[derive(Clone, Copy)]
pub(super) enum ClaimEnd {
    Released,
    Expired,
}

pub(super) struct Subscription {
    pub channel: Option<Channel>,
    pub types: Vec<u16>,
    pub worker: WorkerId,
    pub lease_ms: u64,
    pub dispatch: bool,
}

impl Routing {
    pub(super) fn queues(&self) -> impl Iterator<Item = (&LaneKey, &BTreeMap<WorkKey, Index>)> {
        self.lanes.iter().map(|(key, lane)| (key, &lane.queue))
    }

    pub(super) fn queue(&self, key: &LaneKey) -> Option<&BTreeMap<WorkKey, Index>> {
        self.lanes.get(key).map(|lane| &lane.queue)
    }

    pub(super) fn enqueue(&mut self, lane: &LaneKey, key: WorkKey, index: Index) {
        self.lane_mut(lane).queue.insert(key, index);
    }

    pub(super) fn remove_waiting(&mut self, lane: &LaneKey, key: &WorkKey) {
        if let Some(found) = self.lanes.get_mut(lane) {
            found.queue.remove(key);
        }
        self.tidy(lane);
    }

    pub(super) fn start_claim(&mut self, lane: &LaneKey, key: &WorkKey, id: Option<JoinId>, index: Index, len: u64) {
        self.remove_waiting(lane, key);
        if let Some(id) = id {
            self.hold(&id, index, len);
        }
    }

    fn hold(&mut self, id: &JoinId, index: Index, len: u64) {
        if let Some(join) = self.joins.get_mut(id) {
            if join.attempts.insert(index) {
                join.claimed_bytes += len;
            }
        }
    }

    pub(super) fn release_claim(&mut self, id: &JoinId, index: Index, len: u64, reason: ClaimEnd) {
        if let Some(join) = self.joins.get_mut(id) {
            if join.attempts.remove(&index) {
                join.claimed_bytes -= len;
                match reason {
                    ClaimEnd::Released => self.to_fill.push(*id),
                    ClaimEnd::Expired => join.count = 0,
                }
            }
        }
    }

    pub(super) fn transfer_claim(&mut self, previous: Option<JoinId>, target: JoinId, index: Index, len: u64) {
        if let Some(previous) = previous {
            self.release_claim(&previous, index, len, ClaimEnd::Released);
        }
        self.hold(&target, index, len);
    }

    pub(super) fn set_window(&mut self, id: &JoinId, count: u32, bytes: u64) -> Option<bool> {
        let join = self.joins.get_mut(id)?;
        join.count = count;
        join.bytes = bytes;
        join.signalled = false;
        self.to_fill.push(*id);
        Some(join.has_room())
    }

    pub(super) fn next_fill(&mut self) -> Option<JoinId> {
        self.to_fill.pop()
    }

    pub(super) fn join_for(&self, session: SessionId, lane: &LaneKey, worker: &WorkerId) -> Option<JoinId> {
        self.session_joins.get(&session)?.iter().map(|req| (session, *req)).find(|id| self.joins.get(id).is_some_and(|join| join.worker == *worker && join.selects(lane)))
    }

    pub(super) fn dispatch_sessions(&self, channel: &Channel) -> impl Iterator<Item = SessionId> + '_ {
        self.dispatch.get(channel).into_iter().flatten().map(|id| id.0)
    }

    pub(super) fn selects(&self, id: &JoinId, lane: &LaneKey) -> bool {
        self.joins.get(id).is_some_and(|join| join.selects(lane))
    }

    pub(super) fn lease(&self, id: &JoinId) -> Option<(u64, WorkerId)> {
        self.joins.get(id).map(|join| (join.lease_ms, join.worker))
    }

    pub(super) fn has_room(&self, id: &JoinId) -> bool {
        self.joins.get(id).is_some_and(Join::has_room)
    }

    pub(super) fn fits(&self, id: &JoinId, len: u64) -> bool {
        self.joins.get(id).is_some_and(|join| join.fits(len))
    }

    pub(super) fn signalled(&self, id: &JoinId) -> bool {
        self.joins.get(id).is_none_or(|join| join.signalled)
    }

    /// A page acknowledges the last pending notification. The next arrival,
    /// release or visibility transition can notify the same join again.
    pub(super) fn rearm(&mut self, id: &JoinId) -> bool {
        let Some(join) = self.joins.get_mut(id) else { return false };
        join.signalled = false;
        true
    }

    pub(super) fn signal(&mut self, id: &JoinId) -> bool {
        self.joins.get_mut(id).is_some_and(|join| !std::mem::replace(&mut join.signalled, true))
    }

    pub(super) fn more_after_assignment(&mut self, id: &JoinId) -> bool {
        let more = !self.has_room(id) && self.lanes_of(id).iter().any(|lane| self.queue(lane).is_some_and(|queue| !queue.is_empty()));
        if more {
            self.signal(id);
        }
        more
    }

    pub(super) fn attempts(&self, id: &JoinId) -> impl Iterator<Item = Index> + '_ {
        self.joins.get(id).into_iter().flat_map(|join| join.attempts.iter().copied())
    }

    /// The lane, created with its members if it is new.
    fn lane_mut(&mut self, key: &LaneKey) -> &mut Lane {
        if !self.lanes.contains_key(key) {
            let mut members: Vec<(u64, JoinId)> = Vec::new();
            for join_id in self.channel_joins.get(&key.0).into_iter().flatten() {
                if let Some(join) = self.joins.get_mut(join_id) {
                    if join.selects(key) {
                        join.lanes.push(*key);
                        members.push((join.order, *join_id));
                    }
                }
            }
            members.sort();
            self.lanes.insert(*key, Lane { members: members.into_iter().map(|(_, join)| join).collect(), ..Lane::default() });
            self.typed_lanes.entry(key.1).or_default().insert(*key);
        }
        self.lanes.entry(*key).or_default()
    }

    /// Drops a lane that has neither events nor members.
    fn tidy(&mut self, key: &LaneKey) {
        if self.lanes.get(key).is_some_and(Lane::is_idle) {
            self.lanes.remove(key);
            if let Some(lanes) = self.typed_lanes.get_mut(&key.1) {
                lanes.remove(key);
                if lanes.is_empty() {
                    self.typed_lanes.remove(&key.1);
                }
            }
        }
    }

    /// How many joins may take from the lane.
    pub(super) fn takers(&self, key: &LaneKey) -> usize {
        self.lanes.get(key).map_or(0, |lane| lane.members.len()) + self.type_joins.get(&key.1).map_or(0, Vec::len)
    }

    /// The `at`th join that may take from the lane, in join order: its channel
    /// joins, then the joins without a channel that take its type.
    fn taker(&self, key: &LaneKey, at: usize) -> Option<JoinId> {
        let members = self.lanes.get(key).map_or(&[][..], |lane| &lane.members);
        members.get(at).or_else(|| self.type_joins.get(&key.1)?.get(at - members.len())).copied()
    }

    /// Marks every join that may take from the lane as told that work waits;
    /// returns those that were not.
    pub(super) fn signal_lane(&mut self, key: &LaneKey) -> Vec<JoinId> {
        let members = self.lanes.get(key).into_iter().flat_map(|lane| &lane.members);
        let typed = self.type_joins.get(&key.1).into_iter().flatten();
        let joins = &mut self.joins;
        members.chain(typed).filter(|id| joins.get_mut(id).is_some_and(|join| !std::mem::replace(&mut join.signalled, true))).copied().collect()
    }

    /// The lanes the join may take from (see [`Routing::taker`]).
    pub(super) fn lanes_of(&self, id: &JoinId) -> Vec<LaneKey> {
        let Some(join) = self.joins.get(id) else { return Vec::new() };
        if join.channel.is_some() {
            return join.lanes.clone();
        }
        let mut found = Vec::new();
        for kind in &join.types {
            found.extend(self.typed_lanes.get(kind).into_iter().flatten());
        }
        found
    }

    /// The next member with room for `len` bytes, starting at the cursor.
    pub(super) fn pick(&mut self, lane: &LaneKey, len: u64) -> Option<JoinId> {
        let cursor = self.lanes.get(lane)?.cursor;
        let count = self.takers(lane);
        for step in 0..count {
            let at = (cursor + step) % count;
            let member = self.taker(lane, at)?;
            if self.fits(&member, len) {
                if let Some(found) = self.lanes.get_mut(lane) {
                    found.cursor = (at + 1) % count;
                }
                return Some(member);
            }
        }
        None
    }

    /// Replace the matching selection and preserve its position, window and
    /// held attempts. The caller updates claimed slots if the join was renamed.
    pub(super) fn install(&mut self, id: JoinId, spec: Subscription) -> Result<Option<JoinId>, Refusal> {
        let Subscription { channel, types, worker, lease_ms, dispatch } = spec;
        let mine = self.session_joins.get(&id.0).into_iter().flatten().map(|req| (id.0, *req));
        let previous = mine.clone().find(|id| self.joins.get(id).is_some_and(|join| join.is(&channel, &types)));
        if mine.clone().any(|id| Some(id) != previous && self.joins.get(&id).is_some_and(|join| join.overlaps(&channel, &types))) {
            return Err(Refusal::Overlap);
        }
        if self.joins.contains_key(&id) && previous != Some(id) {
            return Err(Refusal::Malformed);
        }
        let held = previous.and_then(|old| self.unlink(&old));
        let (count, bytes, claimed_bytes, attempts, order) = match held {
            Some(join) => (join.count, join.bytes, join.claimed_bytes, join.attempts, join.order),
            None => {
                let order = self.next_order;
                self.next_order += 1;
                (0, 0, 0, FastSet::default(), order)
            }
        };
        let mut join = Join { channel, types, worker, lease_ms, count, bytes, claimed_bytes, signalled: false, order, dispatch, lanes: Vec::new(), attempts };
        if let Some(channel) = &channel {
            let covered: Vec<LaneKey> = self.lanes.keys().filter(|key| join.selects(key)).cloned().collect();
            for key in &covered {
                if let Some(lane) = self.lanes.get_mut(key) {
                    let at = lane.members.iter().position(|member| self.joins.get(member).is_some_and(|other| other.order > order)).unwrap_or(lane.members.len());
                    lane.members.insert(at, id);
                }
            }
            join.lanes = covered;
            insert_ordered(self.channel_joins.entry(*channel).or_default(), &self.joins, id, order);
            if dispatch {
                self.dispatch.entry(*channel).or_default().push(id);
            }
        } else {
            for kind in join.types.clone() {
                insert_ordered(self.type_joins.entry(kind).or_default(), &self.joins, id, order);
            }
        }
        self.joins.insert(id, join);
        self.to_fill.push(id);
        self.session_joins.entry(id.0).or_default().push(id.1);
        Ok(previous)
    }

    /// Drop every selection of the disconnected session before the ledger
    /// requeues unwritten assignments or shortens the remaining leases.
    pub(super) fn part_session(&mut self, session: SessionId) -> Vec<Index> {
        let joins = self.session_joins.remove(&session).unwrap_or_default();
        joins.into_iter().filter_map(|req| self.unlink(&(session, req))).flat_map(|join| join.attempts).collect()
    }

    fn unlink(&mut self, id: &JoinId) -> Option<Join> {
        let join = self.joins.remove(id)?;
        super::remove_from(&mut self.session_joins, &id.0, id.1);
        for lane in &join.lanes {
            if let Some(found) = self.lanes.get_mut(lane) {
                found.drop_member(id);
            }
            self.tidy(lane);
        }
        match &join.channel {
            Some(channel) => {
                super::remove_from(&mut self.channel_joins, channel, *id);
                if join.dispatch {
                    super::remove_from(&mut self.dispatch, channel, *id);
                }
            }
            None => {
                for kind in &join.types {
                    super::remove_from(&mut self.type_joins, kind, *id);
                }
            }
        }
        Some(join)
    }
}

/// Puts `id` into a join list at its join order.
fn insert_ordered(list: &mut Vec<JoinId>, joins: &FastMap<JoinId, Join>, id: JoinId, order: u64) {
    let at = list.iter().position(|other| joins.get(other).is_some_and(|other| other.order > order)).unwrap_or(list.len());
    list.insert(at, id);
}

#[cfg(test)]
impl Routing {
    pub(super) fn occupancies(&self) -> impl Iterator<Item = (&JoinId, usize, u64)> {
        self.joins.iter().map(|(id, join)| (id, join.attempts.len(), join.claimed_bytes))
    }

    pub(super) fn window_count(&self, id: &JoinId) -> Option<u32> {
        self.joins.get(id).map(|join| join.count)
    }

    pub(super) fn session_joins(&self, session: SessionId) -> &[u32] {
        self.session_joins.get(&session).map_or(&[], Vec::as_slice)
    }

    pub(super) fn joins_for_type(&self, kind: u16) -> Option<usize> {
        self.type_joins.get(&kind).map(Vec::len)
    }

    pub(super) fn idle(&self, key: &LaneKey) -> bool {
        self.lanes.get(key).is_some_and(Lane::is_idle)
    }
}
