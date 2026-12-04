use crate::{
    execution::EXECUTION,
    policy::{ALL_OF, INPUT_OPTIONS, OUTPUT_OPTIONS},
    Action,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Invalid(String),
    UnknownEvent,
    Conflict,
    Stale,
    Stopped,
    Executor(String),
    Retryable(String),
    Contract(String),
    Capacity,
    InputExpired,
    NotDue(u64),
}

impl Error {
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Stale | Self::Retryable(_) | Self::Capacity | Self::NotDue(_))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(message) => write!(formatter, "invalid graph operation: {message}"),
            Self::UnknownEvent => formatter.write_str("unknown graph event"),
            Self::Conflict => formatter.write_str("graph event id already has different content"),
            Self::Stale => formatter.write_str("input gate snapshot has changed"),
            Self::Stopped => formatter.write_str("graph run has stopped"),
            Self::Executor(message) => write!(formatter, "graph executor: {message}"),
            Self::Retryable(message) => write!(formatter, "temporary execution failure: {message}"),
            Self::Contract(message) => write!(formatter, "execution contract: {message}"),
            Self::Capacity => formatter.write_str("input capacity exceeded"),
            Self::InputExpired => formatter.write_str("input wait expired"),
            Self::NotDue(ms) => write!(formatter, "scheduled input not due for {ms} ms"),
        }
    }
}
impl std::error::Error for Error {}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Plan {
    pub project: String,
    pub revision: String,
    pub entries: BTreeSet<String>,
    pub nodes: BTreeMap<String, Node>,
    pub max_activations: u64,
}

impl Plan {
    pub fn snapshot_version(&self) -> i16 {
        let extended = self.nodes.values().any(|node| {
            let input = &node.input.config;
            input.get(INPUT_OPTIONS).and_then(|options| options.get("policy")).is_some_and(|value| !value.is_null())
                || input.get(EXECUTION).is_some()
                || input.get(INPUT_OPTIONS).and_then(|options| options.get("config")).and_then(|config| config.get(EXECUTION)).is_some()
                || node.body.config.get(EXECUTION).is_some()
                || node.output.config.get(OUTPUT_OPTIONS).is_some()
                || node.output.config.get(EXECUTION).is_some()
        });
        if extended {
            crate::POLICY_SNAPSHOT_VERSION
        } else {
            crate::OLDEST_SNAPSHOT_VERSION
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.project.is_empty() || self.revision.is_empty() || self.entries.is_empty() || self.max_activations == 0 {
            return Err(Error::Invalid("empty project, revision, entries or activation budget".into()));
        }
        if self.entries.iter().any(|entry| !self.nodes.contains_key(entry)) {
            return Err(Error::Invalid("unknown entry node".into()));
        }
        for (name, node) in &self.nodes {
            if [name, &node.input.implementation, &node.body.implementation, &node.output.implementation].into_iter().any(String::is_empty) {
                return Err(Error::Invalid("empty node or binding identifier".into()));
            }
            if node.targets.iter().any(|target| !self.nodes.contains_key(target)) {
                return Err(Error::Invalid("unknown target node".into()));
            }
            let input = node.input.input_options()?;
            if node.input.implementation == ALL_OF && input.policy.as_ref().is_none_or(|policy| policy.required.is_empty()) {
                return Err(Error::Invalid("all-of input requires at least one kind".into()));
            }
            Binding { implementation: node.input.implementation.clone(), config: input.config }.execution()?;
            node.body.execution()?;
            let output = node.output.output_options()?;
            if output.gates.handlers.len() > 1024 {
                return Err(Error::Invalid("too many output gate handlers".into()));
            }
            Binding { implementation: node.output.implementation.clone(), config: output.config }.execution()?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Node {
    pub input: Binding,
    pub body: Binding,
    pub output: Binding,
    pub targets: BTreeSet<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Binding {
    pub implementation: String,
    #[serde(default)]
    pub config: Value,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    Input,
    Body,
    Output,
}

impl Stage {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Input => "input",
            Self::Body => "body",
            Self::Output => "output",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub id: String,
    pub project: String,
    pub run: String,
    pub revision: String,
    pub node: String,
    pub group: String,
    pub stage: Stage,
    #[serde(default, skip_serializing_if = "EventKind::is_standard")]
    pub kind: EventKind,
    #[serde(default, skip_serializing_if = "ExecutionStep::is_transition")]
    pub step: ExecutionStep,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_before_ms: Option<u64>,
}

impl Event {
    pub fn remaining_delay(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.not_before_ms.unwrap_or(0).saturating_sub(now_ms()))
    }
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis().min(u64::MAX as u128) as u64
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionStep {
    #[default]
    Transition,
    Execute,
    Result,
}

impl ExecutionStep {
    fn is_transition(&self) -> bool {
        *self == Self::Transition
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    #[default]
    Standard,
    Deadline,
    Gate,
    Effect,
}

impl EventKind {
    fn is_standard(&self) -> bool {
        *self == Self::Standard
    }

    pub fn is_finalizer(self) -> bool {
        matches!(self, Self::Gate | Self::Effect)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    /// Stable producer id at ingress; the snapshot uses a run-scoped id for selection.
    pub id: String,
    pub kind: String,
    pub group: String,
    pub value: Value,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Activation {
    pub id: String,
    pub project: String,
    pub run: String,
    pub revision: String,
    pub node: String,
    pub group: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct Inbox {
    pub project: String,
    pub run: String,
    pub revision: String,
    pub node: String,
    pub group: String,
    pub sequence: u64,
    pub pending: Vec<Message>,
    /// Observed arrivals since the last successful decision for this inbox.
    pub recent: Vec<Message>,
    pub fired: BTreeSet<String>,
    pub state: Value,
    /// Current delivery, if any. A recheck uses the same pending data and no arrival.
    pub arrived: Option<Message>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum Input {
    Wait {
        state: Value,
    },
    Fire {
        key: String,
        take: Vec<String>,
        read: Vec<String>,
        state: Value,
    },
    /// Request another gate event if data remains, including after read-only selection.
    FireAndRecheck {
        key: String,
        take: Vec<String>,
        read: Vec<String>,
        state: Value,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", content = "value", rename_all = "snake_case")]
pub enum Output {
    Emit(Vec<Delivery>),
    Stop(Value),
    Actions(Vec<Action>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delivery {
    pub to: String,
    pub kind: String,
    pub group: String,
    pub value: Value,
}

#[derive(Clone, Debug, Serialize)]
pub struct EffectContext {
    pub id: String,
    pub activation: Activation,
}

/// The application selects independently versioned role implementations using each binding.
#[async_trait]
pub trait Executor: Send + Sync {
    async fn input(&self, binding: &Binding, snapshot: &Inbox) -> Result<Input>;
    async fn body(&self, binding: &Binding, context: &Activation, inputs: &[Message]) -> Result<Value>;
    async fn output(&self, binding: &Binding, context: &Activation, result: &Value) -> Result<Output>;

    async fn output_with_inputs(&self, binding: &Binding, context: &Activation, _inputs: &[Message], result: &Value) -> Result<Output> {
        self.output(binding, context, result).await
    }

    async fn effect(&self, binding: &Binding, _context: &EffectContext, _value: &Value) -> Result<()> {
        Err(Error::Contract(format!("unknown effect implementation {}", binding.implementation)))
    }
}
