//! Managed memory (2.6).
//!
//! Everything the server holds is in memory, so memory is where it can fail.
//! It has a budget: the limit minus the reserve. A claimable registration
//! that does not fit the budget is not taken, and its connection is told
//! once ([`FaultKind::Overloaded`]) until memory has fallen below the high
//! watermark again: a full server answers with one message per producer, not
//! one per event. What shrinks or moves held work is always taken: a
//! completion with its follow-ups may use the reserve.

use super::slots::Slot;
use super::State;
use crate::engine::ops::FaultKind;

impl State {
    /// What one event counts for: its metadata and its payload.
    pub(super) fn usage(&self, slot: &Slot) -> u64 {
        self.config.memory.slot_bytes + slot.payload.len() as u64
    }

    /// Managed memory in use: events and the producer table.
    pub(super) fn memory_used(&self) -> u64 {
        self.slot_bytes + self.producers.entries.len() as u64 * self.config.producers.entry_bytes
    }

    pub(super) fn memory_budget(&self) -> u64 {
        self.memory_budget
    }

    /// Whether one more registration with a payload of `len` bytes fits.
    pub(super) fn has_memory(&self, len: usize) -> bool {
        self.memory_used().saturating_add(self.config.memory.slot_bytes).saturating_add(len as u64) <= self.memory_budget
    }

    /// Run at the end of every batch: once memory is below the high
    /// watermark, a later overload is told again.
    pub(super) fn check_memory(&mut self) {
        if self.overloaded && self.memory_used() < self.memory_high {
            self.overloaded = false;
            for session in self.sessions.values_mut() {
                session.faults &= !FaultKind::Overloaded.bit();
            }
        }
    }
}
