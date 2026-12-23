//! The producer sequence table (2.3).

use super::hash::FastMap;
use crate::engine::ops::SessionId;
use crate::envelope::ProducerId;
use std::collections::BTreeSet;

/// One producer: a retransmission buffer's name.
#[derive(Debug)]
pub(super) struct Producer {
    /// The last applied sequence number.
    pub applied: u64,
    /// The last sequence number told in `Committed`.
    pub acked: u64,
    pub session: Option<SessionId>,
    pub nonce: [u8; 16],
    /// When its entry goes (uptime), while it has no connection.
    pub expires_at: Option<u64>,
    pub linger_ms: u64,
    /// Its connection asked for no `Committed`.
    pub quiet: bool,
}

impl Producer {
    pub fn new(nonce: [u8; 16], linger_ms: u64) -> Self {
        Producer { applied: 0, acked: 0, session: None, nonce, expires_at: None, linger_ms, quiet: false }
    }
}

/// The table.
///
/// | key | producer id |
/// | --- | --- |
/// | scope | one engine |
/// | lifetime | first connection to last connection's close + linger (B4) |
/// | bound | `max_entries` (S15) × `entry_bytes`; at the bound the entry without a connection that expires first goes |
/// | cleared by | the ledger, whenever a connection with a producer id opens |
///
/// `idle` orders the entries without a connection by when they expire.
#[derive(Default)]
pub(super) struct Producers {
    pub entries: FastMap<ProducerId, Producer>,
    idle: BTreeSet<(u64, ProducerId)>,
    /// Touched in this batch.
    pub touched: Vec<ProducerId>,
}

impl Producers {
    pub fn touch(&mut self, id: ProducerId) {
        if self.touched.last() != Some(&id) {
            self.touched.push(id);
        }
    }

    /// The producer's connection closed at `now`.
    pub fn detach(&mut self, id: &ProducerId, session: SessionId, now: u64) {
        if let Some(producer) = self.entries.get_mut(id) {
            if producer.session == Some(session) {
                let expires = now.saturating_add(producer.linger_ms);
                producer.session = None;
                producer.expires_at = Some(expires);
                self.idle.insert((expires, *id));
            }
        }
    }

    /// The producer's connection opened.
    pub fn attach(&mut self, id: &ProducerId, session: SessionId) {
        if let Some(producer) = self.entries.get_mut(id) {
            if let Some(expires) = producer.expires_at.take() {
                self.idle.remove(&(expires, *id));
            }
            producer.session = Some(session);
        }
    }

    /// Makes room for one more entry by evicting idle ones, the first to
    /// expire first.
    pub fn make_room(&mut self, max: usize) {
        while self.entries.len() >= max.max(1) {
            let Some((_, id)) = self.idle.pop_first() else { break };
            self.entries.remove(&id);
        }
    }

    /// Drops the idle entries whose linger ran out by `now`.
    pub fn expire(&mut self, now: u64) {
        while self.idle.first().is_some_and(|(expires, _)| *expires <= now) {
            let Some((_, id)) = self.idle.pop_first() else { break };
            self.entries.remove(&id);
        }
    }
}
