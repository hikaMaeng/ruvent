//! Runs graph continuations on ruvent claimable lanes.
//!
//! A handler returns its already committed, immutable list of follow-ups. On
//! redelivery it returns that same list from the application's durable receipt.
//! ruvent commits the parent's completion and the registration of its children
//! together on that ledger. App-side receipts remain necessary after an event
//! has left the ruvent ledger.
//!
//! Preflight the entire batch with [Transport::validate_followups] before
//! saving a receipt. An incompatible incoming envelope or an invalid
//! committed batch completes into a claimable dead letter. The three graph
//! services leave it queued. An operator can claim the configured dead-letter
//! type, persist the decoded rejection, and use the parent ID to inspect the
//! stored run. Re-register the parent from its original record once the
//! wire configuration or application state has been repaired.

use crate::{Event, Stage};
use ruvent_client::producer::{Producer, ProducerError, Sent};
use ruvent_client::worker::{Context, Retry, Service};
use ruvent_contract::{Channel, Envelope, EventId, Kind};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

const WIRE_VERSION: u8 = 1;
const DEFAULT_TYPES: [u16; 3] = [0x6701, 0x6702, 0x6703];
const DEFAULT_DEAD_LETTER_TYPE: u16 = 0x67ff;

#[derive(Clone)]
pub struct Transport {
    channel: Channel,
    types: [u16; 3],
    dead_letter_type: u16,
    max_follow_ups: usize,
    max_event_bytes: usize,
}

/// Independent execution limits for the three role lanes.
#[derive(Clone, Copy, Debug)]
pub struct WorkerSlotConfig {
    pub input: u32,
    pub body: u32,
    pub output: u32,
    pub lease: Duration,
    pub run_limit: Duration,
}

impl Default for WorkerSlotConfig {
    fn default() -> Self {
        Self { input: 16, body: 4, output: 16, lease: Duration::from_secs(30), run_limit: Duration::from_secs(300) }
    }
}

#[derive(Debug)]
pub enum TransportError {
    Invalid(&'static str),
    Json(serde_json::Error),
    Send(ProducerError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RejectedPhase {
    Envelope,
    FollowUps,
}

/// Reference retained in the ledger when an envelope or committed follow-up
/// cannot be accepted. The original business data stays in the application store.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Rejected {
    pub version: u8,
    pub parent_id: String,
    pub phase: RejectedPhase,
    pub reason: String,
}

impl fmt::Display for TransportError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(reason) => formatter.write_str(reason),
            Self::Json(error) => write!(formatter, "graph event JSON: {error}"),
            Self::Send(error) => write!(formatter, "graph event registration: {error}"),
        }
    }
}

impl std::error::Error for TransportError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Invalid(_) => None,
            Self::Json(error) => Some(error),
            Self::Send(error) => Some(error),
        }
    }
}

#[derive(Serialize)]
struct Outgoing<'a> {
    version: u8,
    event: &'a Event,
}

#[derive(Deserialize)]
struct Incoming {
    version: u8,
    event: Event,
}

impl Transport {
    pub fn new(channel: Channel) -> Result<Self, TransportError> {
        if !channel.is_valid() {
            return Err(TransportError::Invalid("graph channel must be a UUIDv7"));
        }
        Ok(Self { channel, types: DEFAULT_TYPES, dead_letter_type: DEFAULT_DEAD_LETTER_TYPE, max_follow_ups: 1024, max_event_bytes: 4096 })
    }

    /// Choose application-owned type codes in input, body, output order.
    pub fn with_types(mut self, types: [u16; 3]) -> Result<Self, TransportError> {
        if types.contains(&0) || types.contains(&self.dead_letter_type) || types[0] == types[1] || types[0] == types[2] || types[1] == types[2] {
            return Err(TransportError::Invalid("graph event types must be distinct from each other, zero, and the dead-letter type"));
        }
        self.types = types;
        Ok(self)
    }

    pub fn with_dead_letter_type(mut self, event_type: u16) -> Result<Self, TransportError> {
        if event_type == 0 || self.types.contains(&event_type) {
            return Err(TransportError::Invalid("dead-letter type must be nonzero and distinct from graph event types"));
        }
        self.dead_letter_type = event_type;
        Ok(self)
    }

    /// Install a separate operator service on this type to inspect rejections.
    /// Default graph services leave these records claimable in the journal.
    pub fn dead_letter_type(&self) -> u16 {
        self.dead_letter_type
    }

    pub fn decode_rejected(&self, envelope: &Envelope) -> Result<Rejected, TransportError> {
        if envelope.kind != Kind::Claimable || envelope.channel != self.channel || envelope.event_type != self.dead_letter_type || envelope.payload.len() > 512 {
            return Err(TransportError::Invalid("unexpected graph dead-letter envelope"));
        }
        let rejected: Rejected = serde_json::from_slice(&envelope.payload).map_err(TransportError::Json)?;
        let parent = rejected.parent_id.parse::<EventId>().map_err(|_| TransportError::Invalid("invalid dead-letter parent ID"))?;
        if rejected.version != WIRE_VERSION || envelope.id != rejection_id(self.channel, parent, &envelope.payload) {
            return Err(TransportError::Invalid("inconsistent graph dead-letter envelope"));
        }
        Ok(rejected)
    }

    /// Match the lower of the ledger's admission limits and the plan limits.
    pub fn with_limits(mut self, max_follow_ups: usize, max_event_bytes: usize) -> Result<Self, TransportError> {
        if max_follow_ups == 0 || max_event_bytes == 0 {
            return Err(TransportError::Invalid("graph wire limits must be positive"));
        }
        self.max_follow_ups = max_follow_ups;
        self.max_event_bytes = max_event_bytes;
        Ok(self)
    }

    pub fn envelope(&self, event: &Event) -> Result<Envelope, TransportError> {
        let id = event_id(event)?;
        let payload = serde_json::to_vec(&Outgoing { version: WIRE_VERSION, event }).map_err(TransportError::Json)?;
        if payload.len() > self.max_event_bytes {
            return Err(TransportError::Invalid("graph event exceeds the payload limit"));
        }
        Ok(Envelope::claimable(self.channel, self.event_type(&event.stage), payload).with_id(id))
    }

    pub fn decode(&self, envelope: &Envelope) -> Result<Event, TransportError> {
        if envelope.kind != Kind::Claimable || envelope.channel != self.channel || envelope.payload.len() > self.max_event_bytes {
            return Err(TransportError::Invalid("unexpected graph envelope"));
        }
        let Incoming { version, event } = serde_json::from_slice(&envelope.payload).map_err(TransportError::Json)?;
        if version != WIRE_VERSION {
            return Err(TransportError::Invalid("unsupported graph wire version"));
        }
        if envelope.event_type != self.event_type(&event.stage) || envelope.id != event_id(&event)? {
            return Err(TransportError::Invalid("graph envelope type or ID conflicts with its payload"));
        }
        Ok(event)
    }

    /// Preflight an entire batch while the application can still roll back its commit.
    pub fn validate_followups(&self, parent: &Event, children: &[Event]) -> Result<(), TransportError> {
        self.followup_envelopes(parent, children).map(|_| ())
    }

    /// Register an ingress event after its logical ID has been persisted.
    pub async fn send_committed(&self, producer: &Producer, event: &Event) -> Result<Sent, TransportError> {
        producer.send_committed(self.envelope(event)?).await.map_err(TransportError::Send)
    }

    /// Install one service per role. The handler must return an already persisted
    /// completion list or release the event with Retry.
    pub fn services<F, Fut>(&self, slots: WorkerSlotConfig, handler: F) -> [Service; 3]
    where
        F: Fn(Event) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<Event>, Retry>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        std::array::from_fn(|index| {
            let transport = self.clone();
            let handler = handler.clone();
            Service::new(self.channel).slots([slots.input, slots.body, slots.output][index]).lease(slots.lease).run_limit(slots.run_limit).on(self.types[index], move |context| {
                let transport = transport.clone();
                let handler = handler.clone();
                async move { transport.complete(context, handler.as_ref()).await }
            })
        })
    }

    async fn complete<F, Fut>(&self, context: Context, handler: &F) -> Result<(), Retry>
    where
        F: Fn(Event) -> Fut,
        Fut: Future<Output = Result<Vec<Event>, Retry>>,
    {
        let event = match self.decode(context.event()) {
            Ok(event) => event,
            Err(error) => return self.reject(&context, RejectedPhase::Envelope, error),
        };
        let committed = handler(event.clone()).await?;
        let followups = match self.followup_envelopes(&event, &committed) {
            Ok(followups) => followups,
            Err(error) => return self.reject(&context, RejectedPhase::FollowUps, error),
        };
        for child in followups {
            let _ = context.emit(child);
        }
        Ok(())
    }

    fn reject(&self, context: &Context, phase: RejectedPhase, error: TransportError) -> Result<(), Retry> {
        let parent = context.id();
        let reason = match error {
            TransportError::Invalid(reason) => reason,
            TransportError::Json(_) => "invalid graph JSON",
            TransportError::Send(_) => "graph registration rejected",
        };
        let rejection = Rejected { version: WIRE_VERSION, parent_id: parent.to_string(), phase, reason: reason.to_owned() };
        let payload = serde_json::to_vec(&rejection).map_err(|error| Retry::failed(Duration::from_secs(1)).because(error.to_string()))?;
        let id = rejection_id(self.channel, parent, &payload);
        let _ = context.emit(Envelope::claimable(self.channel, self.dead_letter_type, payload).with_id(id));
        Ok(())
    }

    fn event_type(&self, stage: &Stage) -> u16 {
        self.types[match stage {
            Stage::Input => 0,
            Stage::Body => 1,
            Stage::Output => 2,
        }]
    }

    fn followup_envelopes(&self, parent: &Event, children: &[Event]) -> Result<Vec<Envelope>, TransportError> {
        if children.len() > self.max_follow_ups {
            return Err(TransportError::Invalid("graph completion exceeds the follow-up limit"));
        }
        let mut ids = HashSet::with_capacity(children.len() + 1);
        ids.insert(event_id(parent)?);
        children
            .iter()
            .map(|child| {
                if parent.project != child.project || parent.run != child.run || parent.revision != child.revision {
                    return Err(TransportError::Invalid("graph follow-up changes the run or plan revision"));
                }
                let envelope = self.envelope(child)?;
                if !ids.insert(envelope.id) {
                    return Err(TransportError::Invalid("graph follow-up event IDs must be distinct from the parent and each other"));
                }
                Ok(envelope)
            })
            .collect()
    }
}

fn event_id(event: &Event) -> Result<EventId, TransportError> {
    let id = event.id.parse::<EventId>().map_err(|_| TransportError::Invalid("invalid graph event ID"))?;
    if !id.is_uuid() {
        return Err(TransportError::Invalid("graph event ID is not a UUID"));
    }
    Ok(id)
}

fn rejection_id(channel: Channel, parent: EventId, payload: &[u8]) -> EventId {
    let mut hash = Sha256::new();
    hash.update(b"ruvent graph wire v1 rejection");
    hash.update(channel.0);
    hash.update(parent.0);
    hash.update(payload);
    let mut id = [0; 16];
    id.copy_from_slice(&hash.finalize()[..16]);
    id[6] = (id[6] & 0x0f) | 0x80;
    id[8] = (id[8] & 0x3f) | 0x80;
    EventId(id)
}
