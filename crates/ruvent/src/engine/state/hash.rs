//! Hash maps for the ledger's own keys: ids, session numbers, channels.
//!
//! Every operation looks several of them up, and the keys are short and
//! fixed in size, so the standard library's SipHash costs more than the
//! lookups themselves. This is a folded multiply per eight bytes. The seed is
//! random per process, which keeps bucket collisions from being chosen in
//! advance; it is not a defence against a peer that can measure the server,
//! and peers here have already presented a service credential.

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, Hasher, RandomState};
use std::sync::OnceLock;

pub(crate) type FastMap<K, V> = HashMap<K, V, FastState>;
pub(super) type FastSet<K> = HashSet<K, FastState>;

const FOLD: u64 = 0x9e37_79b9_7f4a_7c15;

fn fold(a: u64, b: u64) -> u64 {
    let product = u128::from(a) * u128::from(b);
    (product as u64) ^ (product >> 64) as u64
}

#[derive(Clone, Copy)]
pub(crate) struct FastState(u64);

impl Default for FastState {
    fn default() -> Self {
        static SEED: OnceLock<u64> = OnceLock::new();
        FastState(*SEED.get_or_init(|| RandomState::default().hash_one(FOLD)))
    }
}

impl BuildHasher for FastState {
    type Hasher = FastHasher;

    fn build_hasher(&self) -> FastHasher {
        FastHasher(self.0)
    }
}

pub(crate) struct FastHasher(u64);

impl Hasher for FastHasher {
    fn finish(&self) -> u64 {
        fold(self.0, FOLD)
    }

    fn write(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks(8) {
            let mut word = [0; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            self.write_u64(u64::from_le_bytes(word));
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = fold(self.0 ^ value, FOLD).wrapping_add(value);
    }

    fn write_u8(&mut self, value: u8) {
        self.write_u64(value.into());
    }

    fn write_u16(&mut self, value: u16) {
        self.write_u64(value.into());
    }

    fn write_u32(&mut self, value: u32) {
        self.write_u64(value.into());
    }

    fn write_usize(&mut self, value: usize) {
        self.write_u64(value as u64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The map picks a bucket from the low bits and a tag from the top seven:
    /// both must spread for keys that differ in a few bits only.
    #[test]
    fn keys_that_differ_little_spread_over_buckets_and_tags() {
        let state = FastState::default();
        let hashes: Vec<u64> = (0..4096u64)
            .map(|n| {
                let mut key = [0x70u8; 16];
                key[..8].copy_from_slice(&n.to_be_bytes());
                state.hash_one(key)
            })
            .collect();
        let buckets: HashSet<u64> = hashes.iter().map(|hash| hash & 4095).collect();
        let tags: HashSet<u64> = hashes.iter().map(|hash| hash >> 57).collect();
        // 4096 balls in 4096 bins fill about 63% of them.
        assert!(buckets.len() > 2300, "{} of 4096 buckets used", buckets.len());
        assert_eq!(tags.len(), 128);
    }
}
