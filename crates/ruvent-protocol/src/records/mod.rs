//! Records: the messages of 2.11 and their tags. The tag table is in the
//! crate's documentation.
//!
//! * [`Encoder`] turns messages into records for one direction of one
//!   connection: heads gathered into one buffer, bodies kept as the shared
//!   payloads they are.
//! * [`Decoder`] turns records back into messages, gathering a completion's
//!   `FollowUp`s and a subscription answer's `Notice`s.

mod decode;
mod encode;
pub(crate) mod fields;
mod stats;

pub use decode::Decoder;
pub use encode::{validate, Encoder};

use bytes::Bytes;
use ruvent_contract::{Call, Hello, Outbound, Welcome};

pub const HELLO: u8 = 0x01;
pub const WELCOME: u8 = 0x02;
pub const BYE: u8 = 0x03;
pub const FAULT: u8 = 0x04;
pub const REGISTER: u8 = 0x10;
pub const DELETE: u8 = 0x11;
pub const JOIN: u8 = 0x12;
pub const WINDOW: u8 = 0x13;
pub const COMPLETE: u8 = 0x14;
pub const FOLLOW_UP: u8 = 0x15;
pub const EXTEND: u8 = 0x16;
pub const RELEASE: u8 = 0x17;
pub const CLAIM: u8 = 0x18;
pub const SUBSCRIBE: u8 = 0x19;
pub const UNSUBSCRIBE: u8 = 0x1a;
pub const STATS: u8 = 0x1b;
pub const DRAIN: u8 = 0x1c;
pub const CANDIDATES: u8 = 0x1d;
pub const CLAIM_CANDIDATE: u8 = 0x1e;
pub const COMMITTED: u8 = 0x20;
pub const JOINED: u8 = 0x23;
pub const REFUSED: u8 = 0x24;
pub const PENDING: u8 = 0x25;
pub const ASSIGN: u8 = 0x26;
pub const CLAIMED: u8 = 0x27;
pub const SUBSCRIBED: u8 = 0x28;
pub const UNSUBSCRIBED: u8 = 0x29;
pub const NOTICE: u8 = 0x2a;
pub const DELIVERY: u8 = 0x2b;
pub const STATS_REPLY: u8 = 0x2c;
pub const DRAINING: u8 = 0x2d;
pub const CANDIDATES_REPLY: u8 = 0x2e;

/// Which end is reading: decides which records are allowed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    /// The server reads what clients send.
    Server,
    /// A client reads what the server sends.
    Client,
}

/// Records a client sends.
pub(crate) fn to_server(tag: u8) -> bool {
    matches!(tag, HELLO | REGISTER..=CLAIM_CANDIDATE)
}

/// Records the server sends.
pub(crate) fn to_client(tag: u8) -> bool {
    matches!(tag, WELCOME | BYE | FAULT | COMMITTED | JOINED..=CANDIDATES_REPLY)
}

fn require_work_pull(features: u64) -> Result<(), crate::ProtocolError> {
    if features & crate::features::WORK_PULL == 0 {
        return Err(ruvent_contract::envelope::codec::Malformed::Forbidden("work pull without negotiation").into());
    }
    Ok(())
}

fn check_candidates(events: &[ruvent_contract::Candidate], more: bool) -> Result<(), crate::ProtocolError> {
    use ruvent_contract::envelope::codec::Malformed;
    if events.len() > ruvent_contract::MAX_CANDIDATES as usize {
        return Err(crate::ProtocolError::TooLarge(events.len()));
    }
    if more && events.is_empty() {
        return Err(Malformed::Missing("candidate cursor").into());
    }
    let mut previous = None;
    for candidate in events {
        let event = &candidate.event;
        if event.kind != ruvent_contract::Kind::Claimable || event.id.is_nil() || event.worker.is_some() || event.not_before.is_some() || !event.payload.is_empty() {
            return Err(Malformed::Forbidden("candidate is not a waiting event head").into());
        }
        let key = event.key.ok_or(Malformed::Missing("work key"))?;
        if previous.is_some_and(|last| last >= key) {
            return Err(Malformed::Forbidden("candidate keys out of order").into());
        }
        previous = Some(key);
    }
    Ok(())
}

/// Records that carry a body.
pub(crate) fn has_body(tag: u8) -> bool {
    matches!(tag, REGISTER | FOLLOW_UP | ASSIGN | CLAIMED | DELIVERY)
}

/// One protocol message. The
/// encoder writes them and the decoder consumes them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Message {
    /// `hello.credential` is not sent (the server resolves `token`); a
    /// decoded hello has an empty credential.
    Hello {
        version: u32,
        features: u64,
        token: String,
        hello: Hello,
    },
    /// A decoded `Welcome` is always this. An encoder also takes
    /// `Outbound::Welcome` and writes its own version and features.
    Welcome {
        version: u32,
        features: u64,
        welcome: Welcome,
    },
    Call(Call),
    Outbound(Outbound),
}

/// What a record's body became on the receiving side.
pub enum Body {
    /// The record carries no body, or it was empty.
    None,
    Bytes(Bytes),
}
