//! Memory after the last ledger batch, for whoever holds an engine handle.

use super::ops::Pressure;
use std::sync::atomic::{AtomicU64, Ordering};

/// The ledger task writes it after every batch; [`super::Engine::pressure`]
/// reads it without asking the ledger. Each cell is read on its own.
#[derive(Default)]
pub(super) struct Gauge {
    used: AtomicU64,
    budget: AtomicU64,
    limit: AtomicU64,
}

impl Gauge {
    pub fn set(&self, pressure: Pressure) {
        self.used.store(pressure.memory_used, Ordering::Relaxed);
        self.budget.store(pressure.memory_budget, Ordering::Relaxed);
        self.limit.store(pressure.memory_limit, Ordering::Relaxed);
    }

    pub fn get(&self) -> Pressure {
        Pressure { memory_used: self.used.load(Ordering::Relaxed), memory_budget: self.budget.load(Ordering::Relaxed), memory_limit: self.limit.load(Ordering::Relaxed) }
    }
}
