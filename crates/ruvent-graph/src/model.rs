use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

const INPUT_OPTIONS: &str = "$ruventInput";

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Invalid(String),
    UnknownEvent,
    Conflict,
    Stale,
    Stopped,
    Executor(String),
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
            node.input.input_options()?;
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Binding {
    pub implementation: String,
    #[serde(default)]
    pub config: Value,
}

impl Binding {
    /// Limit an input gate to the named message kinds. Its executor still receives
    /// the original config. Include every kind that can invalidate a pending decision.
    pub fn with_observed_input_kinds(mut self, kinds: impl IntoIterator<Item = impl Into<String>>) -> Result<Self> {
        let kinds: Vec<String> = kinds.into_iter().map(Into::into).collect();
        let config = self.input_options()?.config.clone();
        self.config = serde_json::json!({
            (INPUT_OPTIONS): {"observeKinds": kinds, "config": config}
        });
        self.input_options()?;
        Ok(self)
    }

    pub(crate) fn input_options(&self) -> Result<InputOptions<'_>> {
        let Some(options) = self.config.get(INPUT_OPTIONS) else {
            return Ok(InputOptions { kinds: None, config: &self.config });
        };
        let options = options.as_object().ok_or_else(|| Error::Invalid("input options must be an object".into()))?;
        let kinds = options.get("observeKinds").and_then(Value::as_array).ok_or_else(|| Error::Invalid("observeKinds must be an array of input kinds".into()))?;
        let mut unique = BTreeSet::new();
        if kinds.is_empty() || kinds.iter().any(|kind| kind.as_str().is_none_or(|kind| kind.trim().is_empty() || !unique.insert(kind))) {
            return Err(Error::Invalid("observeKinds must contain distinct, nonempty input kinds".into()));
        }
        Ok(InputOptions { kinds: Some(kinds), config: options.get("config").unwrap_or(&Value::Null) })
    }
}

pub(crate) struct InputOptions<'a> {
    kinds: Option<&'a [Value]>,
    pub(crate) config: &'a Value,
}

impl InputOptions<'_> {
    pub(crate) fn observes(&self, kind: &str) -> bool {
        self.kinds.is_none_or(|kinds| kinds.iter().any(|candidate| candidate.as_str() == Some(kind)))
    }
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

#[derive(Clone, Debug)]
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

#[derive(Clone, Debug)]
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

#[derive(Clone, Debug)]
pub enum Output {
    Emit(Vec<Delivery>),
    Stop(Value),
}

#[derive(Clone, Debug)]
pub struct Delivery {
    pub to: String,
    pub kind: String,
    pub group: String,
    pub value: Value,
}

/// The application selects independently versioned role implementations using each binding.
#[async_trait]
pub trait Executor: Send + Sync {
    async fn input(&self, binding: &Binding, snapshot: &Inbox) -> Result<Input>;
    async fn body(&self, binding: &Binding, context: &Activation, inputs: &[Message]) -> Result<Value>;
    async fn output(&self, binding: &Binding, context: &Activation, result: &Value) -> Result<Output>;
}
