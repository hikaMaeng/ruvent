//! Small helpers.

use ruvent::{connect, Bytes, Channel, Client, Engine, Envelope, Hello, Inbox, Incoming, WorkerId};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

pub fn scratch(name: &str) -> PathBuf {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let directory = std::env::temp_dir().join(format!("ruvent-runtime-{name}-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).unwrap();
    directory
}

/// A test channel: a UUIDv7-shaped id derived from a label, the same every time.
pub fn ch(label: &str) -> Channel {
    let fnv = |seed: u64| label.bytes().fold(seed, |hash, byte| (hash ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3));
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&fnv(0xcbf2_9ce4_8422_2325).to_le_bytes());
    bytes[8..].copy_from_slice(&fnv(0x9e37_79b9_7f4a_7c15).to_le_bytes());
    bytes[6] = (bytes[6] & 0x0f) | 0x70;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Channel(bytes)
}

/// A claimable event of type 1 on the channel labelled `channel`.
pub fn work(channel: &str) -> Envelope {
    Envelope::claimable(ch(channel), 1, Bytes::from_static(b"p"))
}

pub async fn producer(engine: &Engine) -> (Client, Inbox) {
    connect(engine, Hello::producer("svc"), 64).await.unwrap()
}

pub async fn worker(engine: &Engine) -> (Client, Inbox) {
    connect(engine, Hello::worker("svc"), 64).await.unwrap()
}

pub async fn observer(engine: &Engine) -> (Client, Inbox) {
    connect(engine, Hello::observer("svc"), 64).await.unwrap()
}

/// Each test worker's uuid: what its claims name (never nil).
pub const WORKER: WorkerId = [0x5A; 16];
pub const OTHER: WorkerId = [0x5B; 16];

/// How long "nothing arrives" is watched for. Only for asserting absence.
pub const QUIET: Duration = Duration::from_millis(80);

/// The next message, skipping subscription markers.
pub async fn next_event(inbox: &mut Inbox) -> Option<Incoming> {
    loop {
        match tokio::time::timeout(Duration::from_secs(5), inbox.recv()).await.ok()?? {
            Incoming::Subscribed(_) => continue,
            other => return Some(other),
        }
    }
}

/// The next assignment, skipping everything else.
pub async fn next_assignment(inbox: &mut Inbox) -> ruvent::Assignment {
    loop {
        match next_event(inbox).await {
            Some(Incoming::Assign(assignment)) => return assignment,
            Some(_) => continue,
            None => panic!("no assignment arrived"),
        }
    }
}

/// Whether anything other than a subscription marker arrives within [`QUIET`].
pub async fn stays_quiet(inbox: &mut Inbox) -> bool {
    loop {
        match tokio::time::timeout(QUIET, inbox.recv()).await {
            Err(_) => return true,
            Ok(Some(Incoming::Subscribed(_))) => continue,
            Ok(_) => return false,
        }
    }
}
