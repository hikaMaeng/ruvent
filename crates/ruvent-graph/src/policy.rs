use crate::{Binding, Delivery, Error, Inbox, Input, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const INPUT_OPTIONS: &str = "$ruventInput";
pub(crate) const OUTPUT_OPTIONS: &str = "$ruventOutput";
pub(crate) const ALL_OF: &str = "ruvent.all-of.v1";

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct InputPolicy {
    pub required: BTreeMap<String, usize>,
    pub max_pending: Option<usize>,
    pub wait_ms: Option<u64>,
}

impl InputPolicy {
    pub(crate) fn validate(&self) -> Result<()> {
        let reserved = self.required.values().try_fold(0_usize, |sum, count| sum.checked_add(*count));
        if self.required.iter().any(|(kind, count)| kind.trim().is_empty() || *count == 0)
            || reserved.is_none()
            || self.wait_ms == Some(0)
            || self.max_pending.is_some_and(|max| max == 0 || reserved.is_some_and(|sum| max < sum))
        {
            return Err(Error::Invalid("invalid input requirements, capacity or wait limit".into()));
        }
        Ok(())
    }

    pub(crate) fn is_satisfied(&self, pending: &[crate::Message]) -> bool {
        self.required.iter().all(|(kind, count)| pending.iter().filter(|message| &message.kind == kind).take(*count).count() == *count)
    }

    pub(crate) fn evaluate(&self, snapshot: &Inbox) -> Result<Input> {
        let mut take = Vec::new();
        for (kind, count) in &self.required {
            let wanted = take.len() + count;
            take.extend(snapshot.pending.iter().filter(|message| &message.kind == kind).take(*count).map(|message| message.id.clone()));
            if take.len() != wanted {
                return Ok(Input::Wait { state: snapshot.state.clone() });
            }
        }
        let key = take.join(",");
        Ok(Input::Fire { key, take, read: Vec::new(), state: snapshot.state.clone() })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum Action {
    Deliver { delivery: Delivery },
    TryDeliver { delivery: Delivery },
    Effect { name: String, value: Value },
}

impl From<Delivery> for Action {
    fn from(delivery: Delivery) -> Self {
        Self::Deliver { delivery }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OptionalRejection {
    pub event_id: String,
    pub reason: RejectionReason,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RejectionReason {
    Capacity,
    Expired,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GatePlan {
    pub handlers: BTreeMap<String, Binding>,
    pub effects: BTreeMap<String, Binding>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct InputOptions {
    pub(crate) observe_kinds: Option<Vec<String>>,
    pub(crate) policy: Option<InputPolicy>,
    #[serde(default)]
    pub(crate) config: Value,
}

impl InputOptions {
    pub(crate) fn observes(&self, kind: &str) -> bool {
        self.observe_kinds.as_ref().is_none_or(|kinds| kinds.iter().any(|candidate| candidate == kind))
    }
}

#[derive(Deserialize)]
pub(crate) struct OutputOptions {
    pub(crate) gates: GatePlan,
    pub(crate) config: Value,
}

impl Binding {
    pub fn all_of(policy: InputPolicy) -> Result<Self> {
        if policy.required.is_empty() {
            return Err(Error::Invalid("all-of input requires at least one kind".into()));
        }
        Self { implementation: ALL_OF.into(), config: Value::Null }.with_observed_input_kinds(policy.required.keys().cloned())?.with_input_policy(policy)
    }

    pub fn with_observed_input_kinds(mut self, kinds: impl IntoIterator<Item = impl Into<String>>) -> Result<Self> {
        let kinds: Vec<String> = kinds.into_iter().map(Into::into).collect();
        let options = self.input_options()?;
        let mut wrapped = json!({ "observeKinds": kinds, "config": options.config });
        if let Some(policy) = options.policy {
            wrapped["policy"] = json!(policy);
        }
        self.config = json!({ (INPUT_OPTIONS): wrapped });
        self.input_options()?;
        Ok(self)
    }

    pub fn with_input_policy(mut self, policy: InputPolicy) -> Result<Self> {
        let options = self.input_options()?;
        self.config = json!({ (INPUT_OPTIONS): { "observeKinds": options.observe_kinds, "policy": policy, "config": options.config }});
        self.input_options()?;
        Ok(self)
    }

    pub fn with_gate_plan(mut self, gates: GatePlan) -> Result<Self> {
        let config = self.output_options()?.config;
        self.config = json!({ (OUTPUT_OPTIONS): { "gates": gates, "config": config }});
        self.output_options()?;
        Ok(self)
    }

    pub(crate) fn input_options(&self) -> Result<InputOptions> {
        let Some(wrapped) = self.config.get(INPUT_OPTIONS) else {
            return Ok(InputOptions { observe_kinds: None, policy: None, config: self.config.clone() });
        };
        if let Some(kinds) = wrapped.get("observeKinds").and_then(Value::as_array) {
            let distinct: BTreeSet<_> = kinds.iter().filter_map(Value::as_str).collect();
            if kinds.is_empty() || distinct.len() != kinds.len() || distinct.iter().any(|kind| kind.trim().is_empty()) {
                return Err(Error::Invalid("observeKinds must contain distinct, nonempty input kinds".into()));
            }
        }
        let options: InputOptions = serde_json::from_value(wrapped.clone()).map_err(|error| Error::Invalid(error.to_string()))?;
        if options.observe_kinds.is_none() && options.policy.is_none() {
            return Err(Error::Invalid("input options require observeKinds or a policy".into()));
        }
        if let Some(policy) = &options.policy {
            policy.validate()?;
            if policy.required.keys().any(|kind| !options.observes(kind)) {
                return Err(Error::Invalid("a required input kind is excluded by observeKinds".into()));
            }
        }
        Ok(options)
    }

    pub(crate) fn output_options(&self) -> Result<OutputOptions> {
        let Some(wrapped) = self.config.get(OUTPUT_OPTIONS) else {
            return Ok(OutputOptions { gates: GatePlan::default(), config: self.config.clone() });
        };
        let options: OutputOptions = serde_json::from_value(wrapped.clone()).map_err(|error| Error::Invalid(error.to_string()))?;
        for (name, binding) in options.gates.handlers.iter().chain(&options.gates.effects) {
            if name.trim().is_empty() || binding.implementation.trim().is_empty() {
                return Err(Error::Invalid("empty gate/effect name or implementation".into()));
            }
            binding.execution()?;
        }
        Ok(options)
    }
}
