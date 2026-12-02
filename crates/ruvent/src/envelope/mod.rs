//! Shared envelope types and the journal payload digest.

pub use ruvent_contract::envelope::*;

/// A payload digest: its length and CRC32. "Is this the same content" is
/// decided by it, never by reading the payload twice.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct Digest {
    pub len: u32,
    pub crc: u32,
}

impl Digest {
    pub fn of(payload: &[u8]) -> Self {
        Digest { len: u32::try_from(payload.len()).unwrap_or(u32::MAX), crc: crc32fast::hash(payload) }
    }
}
