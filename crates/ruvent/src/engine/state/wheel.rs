//! The timing wheel: lease ends and visibility times wake the engine (2.4).
//!
//! An entry is not removed when its lease or delay ends early: each names a
//! slot and its generation, and is checked against the slot when it comes
//! due, so an extension, a completion or a deletion costs nothing here.
//! What that leaves behind is swept once it outnumbers the held events
//! ([`Wheel::crowded`]); without the sweep a long lease would keep an entry
//! for every event completed within its length.

use super::slots::Index;
use std::cmp::Reverse;
use std::collections::BinaryHeap;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Due {
    /// A lease runs out (checked against the claim's own end when due).
    Lease,
    /// A delayed event becomes visible.
    Visible,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Entry {
    pub at: u64,
    pub index: Index,
    pub generation: u32,
    pub due: Due,
}

/// Entries kept without looking at how many are stale.
const SPARE: usize = 4096;

/// The wheel.
///
/// | key | (time, slot, slot generation, what is due) |
/// | --- | --- |
/// | scope | one engine |
/// | lifetime | assignment or delay, until it comes due or is swept as stale |
/// | bound | twice the held events, plus [`SPARE`] |
/// | cleared by | the ledger: as entries come due, and by `State::sweep_wheel` |
#[derive(Default)]
pub(super) struct Wheel {
    waking: BinaryHeap<Reverse<Entry>>,
}

impl Wheel {
    pub fn wake_at(&mut self, at: u64, index: Index, generation: u32, due: Due) {
        self.waking.push(Reverse(Entry { at, index, generation, due }));
    }

    /// The earliest time the engine must wake, if any.
    pub fn next(&self) -> Option<u64> {
        self.waking.peek().map(|Reverse(entry)| entry.at)
    }

    pub fn pop_due(&mut self, now: u64) -> Option<Entry> {
        if self.waking.peek().is_some_and(|Reverse(entry)| entry.at <= now) {
            self.waking.pop().map(|Reverse(entry)| entry)
        } else {
            None
        }
    }

    /// Whether most entries must be stale, `held` events being held: each
    /// has at most one entry that still counts.
    pub fn crowded(&self, held: usize) -> bool {
        self.waking.len() > 2 * held + SPARE
    }

    /// Keeps the entries `current` says still count.
    pub fn sweep(&mut self, mut current: impl FnMut(&Entry) -> bool) {
        self.waking.retain(|Reverse(entry)| current(entry));
        self.waking.shrink_to(2 * self.waking.len() + SPARE);
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.waking.len()
    }
}
