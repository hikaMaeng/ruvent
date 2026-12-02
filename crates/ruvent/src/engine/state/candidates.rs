//! Read-only discovery of waiting work for one of the connection's joins.

use super::slots::JoinId;
use super::State;
use crate::engine::config::Method;
use crate::engine::ops::{Outbound, Refusal, SessionId};
use crate::envelope::WorkKey;
use crate::names::Name;
use ruvent_contract::{Candidate, MAX_CANDIDATES};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::ops::Bound::{Excluded, Unbounded};

impl State {
    pub(super) fn candidates(&mut self, session: SessionId, credential: &Name, req: u32, join: u32, after: Option<WorkKey>, limit: u32) {
        if !self.allowed(credential, Method::Claim) {
            return self.send(session, Outbound::Refused { req, reason: Refusal::Forbidden }, None);
        }
        let id = (session, join);
        if limit == 0 || !self.routing.rearm(&id) {
            return self.send(session, Outbound::Refused { req, reason: Refusal::Malformed }, None);
        }
        let limit = (limit.min(MAX_CANDIDATES) as usize).min(self.config.backlog_page.max(1));
        let Some(connection) = self.sessions.get(&session) else { return };
        let (events, more) = self.candidate_page(&id, after, limit, connection.max_body);
        self.send(session, Outbound::Candidates { req, events, more }, None);
    }

    /// Merge sorted lanes from the exclusive cursor. Keep only one head per
    /// lane, so the number of matching events does not bound scratch space.
    fn candidate_page(&self, id: &JoinId, after: Option<WorkKey>, limit: usize, max_body: u64) -> (Vec<Candidate>, bool) {
        let start = after.map_or(Unbounded, Excluded);
        let mut queues: Vec<_> = self
            .routing
            .lanes_of(id)
            .into_iter()
            .filter_map(|lane| self.routing.queue(&lane))
            .map(|queue| queue.range((start, Unbounded)).take_while(|(_, index)| self.slots.get(**index).is_some_and(|slot| self.visible(slot))))
            .collect();
        let mut heads: BinaryHeap<_> = queues.iter_mut().enumerate().filter_map(|(lane, queue)| queue.next().map(|(&key, &index)| Reverse((key, lane, index)))).collect();
        let mut events = Vec::new();
        while let Some(Reverse((_, lane, index))) = heads.pop() {
            if let Some(slot) = self.slots.get(index).filter(|slot| slot.len() <= max_body) {
                if events.len() == limit {
                    return (events, true);
                }
                events.push(Candidate { event: slot.envelope().notice(), payload_bytes: slot.len() });
            }
            if let Some((&key, &index)) = queues[lane].next() {
                heads.push(Reverse((key, lane, index)));
            }
        }
        (events, false)
    }
}
