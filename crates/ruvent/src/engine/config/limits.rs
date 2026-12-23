//! Resource limits: the producer table and managed memory.

use std::time::Duration;

/// B4, S15.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProducerConfig {
    /// How long an entry outlives its producer's last connection, unless the
    /// producer asked for longer in `Hello`.
    pub linger: Duration,
    /// The longest a producer may ask for.
    pub linger_max: Duration,
    /// Most entries. At the bound the oldest entry without a connection goes.
    pub max_entries: usize,
    /// Managed bytes counted per entry.
    pub entry_bytes: u64,
}

impl Default for ProducerConfig {
    fn default() -> Self {
        Self { linger: Duration::from_secs(3600), linger_max: Duration::from_secs(7 * 24 * 3600), max_entries: 1_000_000, entry_bytes: 64 }
    }
}

/// S5, S22: managed memory and its watermark. Ratios are fractions.
#[derive(Clone, Debug, PartialEq)]
pub struct MemoryConfig {
    /// The managed memory limit in bytes. `None`: half the physical memory
    /// where it can be read (`/proc/meminfo`), else 8 GiB.
    pub limit: Option<u64>,
    /// Kept back from the budget for what is always taken: the follow-ups of
    /// completions. Past the budget (limit − reserve) no claimable
    /// registration is taken.
    pub reserve: f64,
    /// The high watermark, of the budget: a server that filled up counts as
    /// having room again once memory is below it.
    pub high_watermark: f64,
    /// Managed bytes counted per event, besides its payload (metadata).
    pub slot_bytes: u64,
    /// S22: the queue depth the budget should hold. Only
    /// reported in `Stats`, next to the depth it does hold.
    pub depth_target: u64,
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self { limit: None, reserve: 0.10, high_watermark: 0.80, slot_bytes: 180, depth_target: 100_000_000 }
    }
}

/// Half the physical memory, read from `/proc/meminfo` where it exists.
fn physical_half() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/meminfo").ok()?;
    let line = text.lines().find(|line| line.starts_with("MemTotal:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib.saturating_mul(1024) / 2)
}

impl MemoryConfig {
    /// The limit in force.
    pub fn resolved_limit(&self) -> u64 {
        self.limit.or_else(physical_half).unwrap_or(8 << 30)
    }
}
