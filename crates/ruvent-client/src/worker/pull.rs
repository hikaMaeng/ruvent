//! Admission for one service, shared across all of its connections.
use crate::servers::Server;
use ruvent_contract::{Candidate, EventId, Refusal, WorkKey, MAX_CANDIDATES};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Admission {
    pub connected: bool,
    /// The reason this service cannot claim from this server on the current connection.
    pub refused: Option<Refusal>,
    pub querying: bool,
    pub candidates: usize,
    pub claiming: usize,
    pub running: usize,
    /// Candidate payload bytes reserved by pending claims and running handlers.
    pub payload_bytes: u64,
}

#[derive(Default)]
struct Source {
    join: Option<u32>,
    refused: Option<Refusal>,
    querying: bool,
    dirty: bool,
    after: Option<WorkKey>,
    ready: VecDeque<Candidate>,
    // IDs this join saw while another service of the same worker owned them.
    deferred: HashSet<EventId>,
    // Reservations persist from Claim through the end of the handler.
    active: HashMap<EventId, Reservation>,
    bytes: u64,
}

impl Source {
    fn defer_other_services(&mut self, server: &Server, held_elsewhere: &impl Fn(&Server, &EventId) -> bool) {
        while self.ready.front().is_some_and(|candidate| held_elsewhere(server, &candidate.event.id)) {
            let candidate = self.ready.pop_front().expect("candidate at the front");
            self.deferred.insert(candidate.event.id);
        }
    }
}

struct Reservation {
    bytes: u64,
    running: bool,
    recheck: bool,
}

pub(super) enum Action {
    Query { join: u32, after: Option<WorkKey>, limit: u32 },
    Claim { id: EventId, key: WorkKey, payload_bytes: u64 },
}

pub(super) struct Pull {
    sources: BTreeMap<Server, Source>,
    slots: u32,
    byte_limit: u64,
    used: u32,
    last: Option<Server>,
}

impl Pull {
    pub(super) fn new(slots: u32, byte_limit: u64) -> Self {
        Self { sources: BTreeMap::new(), slots, byte_limit, used: 0, last: None }
    }

    pub(super) fn joined(&mut self, server: &Server, join: u32) {
        let source = self.sources.entry(server.clone()).or_default();
        source.join = Some(join);
        source.refused = None;
        source.dirty = true;
    }

    pub(super) fn pending(&mut self, server: &Server) {
        if let Some(source) = self.sources.get_mut(server) {
            source.dirty = true;
        }
    }

    pub(super) fn disconnect(&mut self, server: &Server) {
        if let Some(source) = self.sources.get_mut(server) {
            let before = source.active.len();
            source.active.retain(|_, slot| {
                slot.recheck = false;
                slot.running
            });
            source.refused = None;
            self.used -= (before - source.active.len()) as u32;
            source.bytes = source.active.values().map(|slot| slot.bytes).sum();
            source.join = None;
            source.ready.clear();
            source.deferred.clear();
            source.querying = false;
            source.dirty = false;
            source.after = None;
            if source.active.is_empty() {
                self.sources.remove(server);
            }
        }
    }

    pub(super) fn refuse(&mut self, server: &Server, reason: Refusal) {
        self.disconnect(server);
        self.sources.entry(server.clone()).or_default().refused = Some(reason);
    }

    pub(super) fn page(&mut self, server: &Server, events: Vec<Candidate>, more: bool) {
        let Some(source) = self.sources.get_mut(server) else { return };
        if source.join.is_none() {
            return;
        }
        source.querying = false;
        source.after = if more { events.last().and_then(|candidate| candidate.event.key) } else { None };
        for candidate in events {
            if let Some(slot) = source.active.get_mut(&candidate.event.id) {
                // A page may offer the same ID after lease expiry or reuse.
                // Rescan on finish so this ID never holds up later pages.
                slot.recheck = true;
            } else {
                source.ready.push_back(candidate);
            }
        }
    }

    pub(super) fn confirmed(&mut self, server: &Server, id: EventId) -> bool {
        let Some(slot) = self.sources.get_mut(server).and_then(|source| source.active.get_mut(&id)) else { return false };
        !std::mem::replace(&mut slot.running, true)
    }

    pub(super) fn finish(&mut self, server: &Server, id: EventId) {
        let Some(source) = self.sources.get_mut(server) else { return };
        if let Some(slot) = source.active.remove(&id) {
            self.used -= 1;
            source.bytes -= slot.bytes;
            source.dirty |= slot.recheck;
        }
        if source.join.is_none() && source.refused.is_none() && source.active.is_empty() {
            self.sources.remove(server);
        }
    }

    pub(super) fn holds(&self, server: &Server, id: &EventId) -> bool {
        self.sources.get(server).is_some_and(|source| source.active.contains_key(id))
    }

    pub(super) fn diagnostics(&self) -> impl Iterator<Item = (&Server, Admission)> {
        self.sources.iter().map(|(server, source)| {
            let running = source.active.values().filter(|slot| slot.running).count();
            (
                server,
                Admission {
                    connected: source.join.is_some(),
                    refused: source.refused,
                    querying: source.querying,
                    candidates: source.ready.len(),
                    claiming: source.active.len() - running,
                    running,
                    payload_bytes: source.bytes,
                },
            )
        })
    }

    /// One outstanding candidate page per join. Replies can arrive in any order.
    /// Spend each free slot on the next server with an admissible candidate.
    pub(super) fn schedule(&mut self, blocked: &HashSet<Server>, held_elsewhere: impl Fn(&Server, &EventId) -> bool) -> Vec<(Server, Action)> {
        let mut actions = Vec::new();
        for (server, source) in &mut self.sources {
            let Some(join) = source.join else { continue };
            let before = source.deferred.len();
            source.deferred.retain(|id| held_elsewhere(server, id));
            source.dirty |= source.deferred.len() < before;
            source.defer_other_services(server, &held_elsewhere);
            if !blocked.contains(server) && !source.querying && source.ready.is_empty() && (source.dirty || source.after.is_some()) {
                let after = source.after.take();
                if after.is_none() {
                    source.dirty = false;
                }
                source.querying = true;
                actions.push((server.clone(), Action::Query { join, after, limit: self.slots.min(MAX_CANDIDATES) }));
            }
        }
        let mut order: Vec<_> = self.sources.keys().cloned().collect();
        if let Some(last) = &self.last {
            let index = order.partition_point(|server| server <= last);
            order.rotate_left(index);
        }
        let mut rotation = VecDeque::from(order);
        while self.used < self.slots {
            let Some(server) = rotation.pop_front() else { break };
            if blocked.contains(&server) {
                continue;
            }
            let source = self.sources.get_mut(&server).expect("registered source");
            source.defer_other_services(&server, &held_elsewhere);
            let Some(candidate) = source.ready.front() else { continue };
            let bytes = candidate.payload_bytes;
            // A lone oversize job can make progress, as for server push windows.
            let Some(total_bytes) = source.bytes.checked_add(bytes) else { continue };
            if self.byte_limit != 0 && !source.active.is_empty() && total_bytes > self.byte_limit {
                continue;
            }
            let candidate = source.ready.pop_front().expect("selected candidate");
            let Some(key) = candidate.event.key else { continue };
            let id = candidate.event.id;
            source.active.insert(id, Reservation { bytes, running: false, recheck: false });
            source.bytes = total_bytes;
            self.used += 1;
            actions.push((server.clone(), Action::Claim { id, key, payload_bytes: bytes }));
            self.last = Some(server.clone());
            rotation.push_back(server);
        }
        actions
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ruvent_contract::{Channel, Envelope};

    fn offer(id: EventId, arrival: u64, bytes: u64) -> Candidate {
        let mut event = Envelope::claimable(Channel::new(), 1, Vec::new()).with_id(id);
        event.key = Some(WorkKey { generation: 1, arrival });
        Candidate { event, payload_bytes: bytes }
    }

    fn schedule(pull: &mut Pull) -> Vec<(Server, Action)> {
        pull.schedule(&HashSet::new(), |_, _| false)
    }

    #[test]
    fn a_late_offer_for_an_active_id_survives_its_handler_and_does_not_block_other_work() {
        for next_key in [1, 2] {
            let server: Server = "a".into();
            let id = EventId::new_v7();
            let other = EventId::new_v7();
            let mut pull = Pull::new(2, 0);
            pull.joined(&server, 1);
            assert_eq!(schedule(&mut pull).len(), 1);
            pull.page(&server, vec![offer(id, 1, 1)], false);
            assert!(matches!(schedule(&mut pull).as_slice(), [(_, Action::Claim { id: first, .. })] if *first == id));
            assert!(pull.confirmed(&server, id));
            pull.pending(&server);
            assert!(matches!(schedule(&mut pull).as_slice(), [(_, Action::Query { .. })]));
            // A whole page collides with the long-running X. A continuation
            // still proceeds, and a later Pending can expose Y before X ends.
            pull.page(&server, vec![offer(id, next_key, 2)], true);
            assert!(matches!(schedule(&mut pull).as_slice(), [(_, Action::Query { after: Some(key), .. })] if key.arrival == next_key));
            pull.page(&server, vec![], false);
            assert!(schedule(&mut pull).is_empty(), "a duplicate alone must not cause repeated scans");
            pull.pending(&server);
            assert!(matches!(schedule(&mut pull).as_slice(), [(_, Action::Query { after: None, .. })]));
            pull.page(&server, vec![offer(id, next_key, 2), offer(other, 3, 1)], false);
            assert!(matches!(schedule(&mut pull).as_slice(), [(_, Action::Claim { id, .. })] if *id == other));
            assert!(schedule(&mut pull).is_empty());
            pull.finish(&server, id);
            assert!(matches!(schedule(&mut pull).as_slice(), [(_, Action::Query { after: None, .. })]));
            pull.page(&server, vec![offer(id, next_key, 2)], false);
            assert!(matches!(schedule(&mut pull).as_slice(), [(_, Action::Claim { id: offered, key, .. })] if *offered == id && key.arrival == next_key));
        }
    }

    #[test]
    fn cross_service_conflicts_include_unconfirmed_claims_and_surviving_runs_only_on_the_same_server() {
        let (here, there): (Server, Server) = ("here".into(), "there".into());
        let (reused, other) = (EventId::new_v7(), EventId::new_v7());
        let mut original = Pull::new(1, 0);
        original.joined(&here, 1);
        schedule(&mut original);
        original.page(&here, vec![offer(reused, 1, 2)], false);
        schedule(&mut original); // reserved but not confirmed

        let mut next = Pull::new(3, 0);
        next.joined(&here, 2);
        next.joined(&there, 3);
        schedule(&mut next);
        next.page(&here, vec![offer(reused, 2, 1), offer(other, 3, 1)], false);
        next.page(&there, vec![offer(reused, 1, 1)], false);
        let actions = next.schedule(&HashSet::new(), |server, id| original.holds(server, id));
        let claimed: HashSet<_> = actions
            .into_iter()
            .filter_map(|(server, action)| match action {
                Action::Claim { id, .. } => Some((server, id)),
                _ => None,
            })
            .collect();
        assert_eq!(claimed, HashSet::from([(here.clone(), other), (there, reused)]));

        assert!(original.confirmed(&here, reused));
        original.disconnect(&here); // its handler continues across a reconnect
        next.disconnect(&here);
        next.joined(&here, 4);
        assert!(matches!(next.schedule(&HashSet::new(), |s, id| original.holds(s, id)).as_slice(), [(_, Action::Query { after: None, .. })]));
        next.page(&here, vec![offer(reused, 2, 1)], false);
        assert!(next.schedule(&HashSet::new(), |s, id| original.holds(s, id)).is_empty());
        original.finish(&here, reused);
        assert!(matches!(next.schedule(&HashSet::new(), |s, id| original.holds(s, id)).as_slice(), [(_, Action::Query { after: None, .. })]));
        next.page(&here, vec![offer(reused, 2, 1)], false);
        assert!(matches!(schedule(&mut next).as_slice(), [(s, Action::Claim { id, .. })] if s == &here && *id == reused));
    }

    #[test]
    fn pending_during_a_page_rescans_the_head_once_after_the_last_cursor() {
        let server: Server = "a".into();
        let id = EventId::new_v7();
        let mut pull = Pull::new(2, 0);
        pull.joined(&server, 1);
        assert!(matches!(schedule(&mut pull).as_slice(), [(_, Action::Query { after: None, .. })]));
        pull.pending(&server);
        pull.pending(&server);
        assert!(schedule(&mut pull).is_empty());
        pull.page(&server, vec![offer(id, 5, 1)], true);
        assert!(matches!(schedule(&mut pull).as_slice(), [(_, Action::Claim { .. })]));
        assert!(matches!(schedule(&mut pull).as_slice(), [(_, Action::Query { after: Some(key), .. })] if key.arrival == 5));
        pull.page(&server, vec![], false);
        assert!(matches!(schedule(&mut pull).as_slice(), [(_, Action::Query { after: None, .. })]));
        pull.page(&server, vec![], false);
        assert!(schedule(&mut pull).is_empty(), "idle joins wait for a signal");
    }

    #[test]
    fn the_byte_budget_is_reserved_before_claiming_and_a_single_oversize_job_can_run() {
        let server: Server = "a".into();
        let (first, second) = (EventId::new_v7(), EventId::new_v7());
        let mut pull = Pull::new(4, 10);
        pull.joined(&server, 1);
        schedule(&mut pull);
        pull.page(&server, vec![offer(first, 1, 6), offer(second, 2, 5)], true);
        assert!(matches!(schedule(&mut pull).as_slice(), [(_, Action::Claim { id, .. })] if *id == first));
        assert!(schedule(&mut pull).is_empty());
        pull.finish(&server, first);
        assert!(matches!(schedule(&mut pull).as_slice(), [(_, Action::Claim { id, .. })] if *id == second));
        assert!(matches!(schedule(&mut pull).as_slice(), [(_, Action::Query { .. })]));
        let big = EventId::new_v7();
        pull.page(&server, vec![offer(big, 3, 11)], false);
        assert!(schedule(&mut pull).is_empty());
        pull.finish(&server, second);
        assert!(matches!(schedule(&mut pull).as_slice(), [(_, Action::Claim { id, .. })] if *id == big));
        assert_eq!(pull.diagnostics().next().unwrap().1.payload_bytes, 11);
    }
}
