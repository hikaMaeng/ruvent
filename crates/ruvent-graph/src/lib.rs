//! Durable continuation graph contracts and a serializable state machine.

mod engine;
mod model;
mod registry;
pub mod transport;

pub use engine::{Decision, Preparation, Run, Work};
pub use model::{Activation, Binding, Delivery, Error, Event, Executor, Inbox, Input, Message, Node, Output, Plan, Result, Stage};
pub use registry::{Body, InputGate, OutputGate, Registry};

/// Persist this version alongside snapshots before writing them to durable storage.
pub const SNAPSHOT_VERSION: i16 = 1;
