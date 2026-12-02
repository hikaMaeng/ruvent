//! Interned names: service credentials and the end users a proxy registers for.
//!
//! Channels are ids and types are numbers; the names left are the
//! credential and the delegate. Inside the server an event holds them as a
//! shared [`Name`] handle, not as a number. A handle keeps its text alive for as long
//! as anything holds it — a queue entry, a send buffer, the journal writer —
//! so a name can never change meaning under a reader that is still behind.
//!
//! [`Names`] is the server's dictionary. Only the engine task changes it.
//! Entries nobody else holds any more are dropped by a sweep that runs when
//! the dictionary has doubled since the last one, so its size stays within
//! twice the number of live names plus a constant, and no sweep runs on a timer.

pub use ruvent_contract::Name;
use std::collections::HashSet;

/// The smallest dictionary size at which a sweep runs.
const FLOOR: usize = 1024;

/// The server's dictionary: one handle per distinct text.
///
/// | key | the text |
/// | --- | --- |
/// | scope | one engine |
/// | lifetime | an entry lives while any handle other than the dictionary's holds it |
/// | bound | at most `2 × live + 1024` entries; reached only between sweeps |
/// | cleared by | [`Names::intern`], when the bound is reached |
pub struct Names {
    set: HashSet<Name>,
    sweep_at: usize,
}

impl Default for Names {
    fn default() -> Self {
        Self { set: HashSet::new(), sweep_at: FLOOR }
    }
}

impl Names {
    /// The one handle for `text`, created if this is its first use.
    pub fn intern(&mut self, text: &str) -> Name {
        if let Some(name) = self.set.get(text) {
            return name.clone();
        }
        self.insert(Name::new(text))
    }

    /// The dictionary's handle for the same text as `name`. A handle decoded
    /// from a socket or a file is replaced, so equal names share one allocation.
    pub fn adopt(&mut self, name: &Name) -> Name {
        if let Some(found) = self.set.get(name.as_str()) {
            return found.clone();
        }
        self.insert(name.clone())
    }

    fn insert(&mut self, name: Name) -> Name {
        if self.set.len() >= self.sweep_at {
            self.sweep();
        }
        self.set.insert(name.clone());
        name
    }

    /// Drops every entry only the dictionary still holds.
    fn sweep(&mut self) {
        self.set.retain(|name| name.holders() > 1);
        self.sweep_at = (self.set.len() * 2).max(FLOOR);
    }

    pub fn len(&self) -> usize {
        self.set.len()
    }

    pub fn is_empty(&self) -> bool {
        self.set.is_empty()
    }
}

#[cfg(test)]
mod tests;
