//! Durable continuation graph contracts and a serializable state machine.

mod engine;
mod execution;
mod model;
mod policy;
mod registry;
pub mod transport;

pub use engine::{Decision, Preparation, Run, Work};
pub use execution::{Endpoint, Execution};
pub use model::{Activation, Binding, Delivery, EffectContext, Error, Event, EventKind, ExecutionStep, Executor, Inbox, Input, Message, Node, Output, Plan, Result, Stage};
pub use policy::{Action, GatePlan, InputPolicy, OptionalRejection, RejectionReason};
pub use registry::{Body, EffectHandler, InputGate, OutputGate, Registry};

/// Persist this version alongside snapshots before writing them to durable storage.
pub const SNAPSHOT_VERSION: i16 = 4;
pub(crate) const SPLIT_EXECUTION_SNAPSHOT_VERSION: i16 = 3;
pub(crate) const POLICY_SNAPSHOT_VERSION: i16 = 2;
pub const OLDEST_SNAPSHOT_VERSION: i16 = 1;
