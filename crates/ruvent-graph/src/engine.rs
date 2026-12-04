use crate::{
    model::now_ms, policy::ALL_OF, Action, Activation, Binding, EffectContext, Error, Event, EventKind, ExecutionStep, Executor, Inbox, Input, InputPolicy, Message, OptionalRejection, Output, Plan,
    RejectionReason, Result, Stage,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write,
};

const MAX_FOLLOW_UPS: usize = 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Run {
    id: String,
    plan: Plan,
    events: BTreeMap<String, Record>,
    inboxes: BTreeMap<String, InboxState>,
    activation_count: u64,
    termination: Option<Termination>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pending_finalizers: usize,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    split_execution: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    result_references: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Termination {
    result: Value,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    drain: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Record {
    event: Event,
    data: Job,
    receipt: Option<Vec<Event>>,
    #[serde(default)]
    accepted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failure: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    rejected_optional: Vec<OptionalRejection>,
}

impl Record {
    fn new(event: Event, data: Job) -> Self {
        Self { event, data, receipt: None, accepted: false, failure: None, rejected_optional: Vec::new() }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Job {
    Input { incoming: Option<Message> },
    Body { context: Activation, inputs: Vec<Message> },
    Output { context: Activation, result: Value },
    Gate { context: Activation, name: String, result: Value },
    OutputRef { result_id: String, name: Option<String> },
    Effect { activation: Activation, binding: Binding, value: Value },
    Deadline,
    Execute { source: String },
    Result { source: String, answer: Answer },
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct InboxState {
    sequence: u64,
    pending: Vec<Message>,
    #[serde(default)]
    recent: Vec<Message>,
    fired: BTreeSet<String>,
    state: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deadline: Option<(String, u64)>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    expired: bool,
}

impl InboxState {
    fn advance(&mut self) -> Result<()> {
        self.sequence = self.sequence.checked_add(1).ok_or_else(|| Error::Invalid("input sequence overflow".into()))?;
        Ok(())
    }

    fn expire(&mut self) -> Result<()> {
        self.advance()?;
        self.pending.clear();
        self.recent.clear();
        self.deadline = None;
        self.expired = true;
        Ok(())
    }

    fn arrive(&mut self, message: Message) {
        self.recent.push(message.clone());
        self.pending.push(message);
    }
}

pub enum Preparation {
    Replay(Vec<Event>),
    Work(Box<Work>),
}

pub struct Work {
    event: Event,
    binding: Binding,
    input: WorkInput,
}

enum WorkInput {
    Handoff,
    Stored(Answer),
    IgnoreInput,
    StartWait(u64),
    ElapsedWait(u64),
    Deadline,
    Input(Inbox, Option<InputPolicy>),
    Body(Activation, Vec<Message>),
    Output(Activation, Vec<Message>, Value),
    Effect(EffectContext, Value),
}

pub struct Decision {
    event: Event,
    answer: Answer,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Answer {
    Handoff,
    RecordedBody,
    IgnoreInput,
    StartWait(u64),
    ElapsedWait(u64),
    Deadline,
    Effect,
    Input { sequence: u64, choice: Input },
    Body(Value),
    Output(Output),
}

impl Work {
    /// Execute user code outside the transaction that commits the graph transition.
    pub async fn evaluate(self, executor: &(impl Executor + ?Sized)) -> Result<Decision> {
        let event = self.event;
        let result = self.input.evaluate(&event, &self.binding, executor).await;
        tracing::debug!(event_id = %event.id, stage = ?event.stage, kind = ?event.kind, ok = result.is_ok(), "graph work evaluated");
        Ok(Decision { event, answer: result? })
    }
}

impl WorkInput {
    async fn evaluate(self, event: &Event, binding: &Binding, executor: &(impl Executor + ?Sized)) -> Result<Answer> {
        let (adapter, config) = binding.execution()?;
        let request = |role: &str, data: Value| serde_json::json!({ "version": 1, "role": role, "event": event, "config": config, "data": data });
        let answer = match self {
            Self::Handoff => Answer::Handoff,
            Self::Stored(answer) => answer,
            Self::IgnoreInput => Answer::IgnoreInput,
            Self::StartWait(sequence) => Answer::StartWait(sequence),
            Self::ElapsedWait(sequence) => Answer::ElapsedWait(sequence),
            Self::Deadline => Answer::Deadline,
            Self::Input(snapshot, policy) => {
                let choice = if binding.implementation == ALL_OF {
                    policy.ok_or_else(|| Error::Invalid("missing all-of policy".into()))?.evaluate(&snapshot)?
                } else if let Some(adapter) = adapter {
                    adapter.call(&event.id, &request("input", serde_json::json!({ "inbox": snapshot }))).await?
                } else {
                    executor.input(binding, &snapshot).await?
                };
                Answer::Input { sequence: snapshot.sequence, choice }
            }
            Self::Body(context, inputs) => {
                let result = if let Some(adapter) = adapter {
                    adapter.call(&event.id, &request("body", serde_json::json!({ "activation": context, "inputs": inputs }))).await?
                } else {
                    executor.body(binding, &context, &inputs).await?
                };
                Answer::Body(result)
            }
            Self::Output(context, inputs, result) => {
                let output = if let Some(adapter) = adapter {
                    adapter.call(&event.id, &request("output", serde_json::json!({ "activation": context, "inputs": inputs, "result": result }))).await?
                } else {
                    executor.output_with_inputs(binding, &context, &inputs, &result).await?
                };
                Answer::Output(output)
            }
            Self::Effect(context, value) => {
                if let Some(adapter) = adapter {
                    let _: Value = adapter.call(&event.id, &request("effect", serde_json::json!({ "context": context, "value": value }))).await?;
                } else {
                    executor.effect(binding, &context, &value).await?;
                }
                Answer::Effect
            }
        };
        Ok(answer)
    }
}

impl Run {
    pub fn new(plan: Plan, run_id: String) -> Result<Self> {
        plan.validate()?;
        if run_id.is_empty() {
            return Err(Error::Invalid("empty run id".into()));
        }
        Ok(Self { id: run_id, plan, events: BTreeMap::new(), inboxes: BTreeMap::new(), activation_count: 0, termination: None, pending_finalizers: 0, split_execution: true, result_references: true })
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn plan(&self) -> &Plan {
        &self.plan
    }

    pub fn snapshot_version(&self) -> i16 {
        if self.result_references {
            crate::SNAPSHOT_VERSION
        } else if self.split_execution {
            crate::SPLIT_EXECUTION_SNAPSHOT_VERSION
        } else {
            self.plan.snapshot_version()
        }
    }

    pub fn input_expired(&self, node: &str, group: &str) -> bool {
        self.inboxes.get(&inbox_key_parts(node, group)).is_some_and(|state| state.expired)
    }

    pub fn recorded_failure(&self, event_id: &str) -> Option<&str> {
        self.events.get(event_id)?.failure.as_deref()
    }

    pub fn rejected_optional(&self, event_id: &str) -> &[OptionalRejection] {
        self.events.get(event_id).map_or(&[], |row| &row.rejected_optional)
    }

    pub fn drains_finalizers(&self) -> bool {
        self.termination.as_ref().is_some_and(|stop| stop.drain) && self.pending_finalizers != 0
    }

    /// Record a permanent gate/effect failure without changing the run result.
    pub fn fail_finalizer(&mut self, event: &Event, reason: String) -> Result<bool> {
        let row = self.record(event)?;
        if !event.kind.is_finalizer() {
            return Err(Error::Invalid("event is not a gate or effect".into()));
        }
        if row.receipt.is_some() || !self.can_work(event) {
            return Ok(false);
        }
        let source = match &row.data {
            Job::Execute { source } | Job::Result { source, .. } => Some(source.clone()),
            _ => None,
        };
        let row = self.events.get_mut(&event.id).expect("validated event");
        row.receipt = Some(Vec::new());
        row.failure = Some(reason.clone());
        if let Some(source) = source {
            self.events.get_mut(&source).expect("validated execution source").failure = Some(reason);
        }
        self.pending_finalizers = self.pending_finalizers.saturating_sub(1);
        Ok(true)
    }

    pub fn result(&self) -> Option<&Value> {
        self.termination.as_ref().map(|stop| &stop.result)
    }

    /// Read body results that have been committed and can be used at a deadline.
    pub fn completed_bodies<'a>(&'a self, implementation: &'a str) -> impl Iterator<Item = &'a Value> {
        self.events.values().filter_map(move |row| {
            if self.plan.nodes[&row.event.node].body.implementation != implementation {
                return None;
            }
            match &row.data {
                Job::Result { answer: Answer::Body(result), .. } => Some(result),
                Job::Output { result, .. } if !self.split_execution => Some(result),
                Job::Gate { result, name, .. }
                    if !self.split_execution && self.plan.nodes[&row.event.node].output.output_options().is_ok_and(|options| options.gates.handlers.keys().next() == Some(name)) =>
                {
                    Some(result)
                }
                _ => None,
            }
        })
    }

    /// Inspect a node's committed body result in a serialized run.
    ///
    /// A split execution's result is visible as soon as it is stored, before
    /// the output transition. Inline outputs from earlier versions are also read.
    pub fn snapshot_body_result<'a>(snapshot: &'a Value, node: &str) -> Option<&'a Value> {
        let events = snapshot.get("events")?.as_object()?;
        let entries = || events.values().filter(|row| row["event"]["node"].as_str() == Some(node));
        entries().find_map(|row| row.pointer("/data/Result/answer/Body")).or_else(|| entries().find_map(|row| row.pointer("/data/Output/result").or_else(|| row.pointer("/data/Gate/result"))))
    }

    /// Read messages whose delivery to a node has been committed.
    pub fn deliveries_to<'a>(&'a self, node: &'a str, kind: &'a str) -> impl Iterator<Item = &'a Value> {
        self.events.values().filter_map(move |row| match &row.data {
            Job::Input { incoming: Some(message) } if row.event.node == node && message.kind == kind && message.id == row.event.id => Some(&message.value),
            _ => None,
        })
    }

    /// Finish a run under an application-owned deadline or other terminal policy.
    pub fn finish(&mut self, result: Value) {
        if self.termination.is_none() {
            self.termination = Some(Termination { result, drain: false });
        }
    }

    /// Work without receipts. The caller may deliver these references in any order.
    pub fn ready(&self) -> Vec<Event> {
        self.events.values().filter(|row| row.receipt.is_none() && self.can_work(&row.event)).map(|row| row.event.clone()).collect()
    }

    /// Register an external delivery. Replay with the same producer key and data returns the same event.
    pub fn register_input(&mut self, node: &str, mut message: Message) -> Result<Event> {
        if !self.plan.entries.contains(node) || message.id.is_empty() || message.kind.is_empty() || message.group.is_empty() {
            return Err(Error::Invalid("invalid entry or message".into()));
        }
        let event = self.event(Stage::Input, node, &message.group, &["entry", &message.id]);
        message.id = event.id.clone();
        let row = Record::new(event.clone(), Job::Input { incoming: Some(message) });
        self.validate_records(std::slice::from_ref(&row))?;
        if self.events.contains_key(&event.id) {
            return Ok(event);
        }
        if self.termination.is_some() {
            return Err(Error::Stopped);
        }
        self.validate_capacity(&row, &[])?;
        self.events.insert(event.id.clone(), row);
        Ok(event)
    }

    /// Persist an observed delivery before calling an asynchronous input gate.
    /// Unobserved deliveries are acknowledged without changing its inbox or sequence.
    /// Save the run if this returns true.
    pub fn accept_delivery(&mut self, event: &Event) -> Result<bool> {
        let row = self.record(event)?;
        if row.accepted || row.receipt.is_some() || self.termination.is_some() {
            return Ok(false);
        }
        let Job::Input { incoming: Some(message) } = &row.data else {
            return Ok(false);
        };
        if self.input_expired(&event.node, &event.group) || !self.plan.nodes[&event.node].input.input_options()?.observes(&message.kind) {
            let row = self.events.get_mut(&event.id).expect("validated event");
            row.accepted = true;
            row.receipt = Some(Vec::new());
            return Ok(true);
        }
        let mut inbox = self.inbox(event);
        inbox.advance()?;
        inbox.arrive(message.clone());
        self.inboxes.insert(inbox_key(event), inbox);
        self.events.get_mut(&event.id).expect("validated event").accepted = true;
        Ok(true)
    }

    pub fn prepare(&self, event: &Event) -> Result<Preparation> {
        self.prepare_at(event, now_ms())
    }

    pub fn prepare_at(&self, event: &Event, now: u64) -> Result<Preparation> {
        let row = self.record(event)?;
        if let Some(receipt) = &row.receipt {
            return Ok(Preparation::Replay(self.unfinished(receipt)));
        }
        if !self.can_work(event) {
            return Ok(Preparation::Replay(Vec::new()));
        }
        let node = &self.plan.nodes[&event.node];
        let transition = self.split_execution && event.step == ExecutionStep::Transition;
        if transition && matches!(row.data, Job::Body { .. } | Job::Output { .. } | Job::Gate { .. } | Job::OutputRef { .. } | Job::Effect { .. }) {
            return Ok(Preparation::Work(Box::new(Work { event: event.clone(), binding: empty_binding(), input: WorkInput::Handoff })));
        }
        if let Job::Result { answer, .. } = &row.data {
            let answer = if self.result_references && matches!(answer, Answer::Body(_)) { Answer::RecordedBody } else { answer.clone() };
            return Ok(Preparation::Work(Box::new(Work { event: event.clone(), binding: empty_binding(), input: WorkInput::Stored(answer) })));
        }
        let source = self.execution_source(row)?;
        let (binding, input) = match &source.data {
            Job::Input { incoming } => {
                let options = node.input.input_options()?;
                let mut current = self.inbox(event);
                let binding = Binding { implementation: node.input.implementation.clone(), config: options.config.clone() };
                let input = if current.expired || incoming.as_ref().is_some_and(|message| !options.observes(&message.kind)) {
                    WorkInput::IgnoreInput
                } else if current.deadline.as_ref().is_some_and(|(_, at)| now >= *at) {
                    WorkInput::ElapsedWait(current.sequence)
                } else {
                    if !source.accepted {
                        if let Some(message) = incoming {
                            current.arrive(message.clone());
                        }
                    }
                    let needs_deadline = options.policy.as_ref().is_some_and(|policy| policy.wait_ms.is_some() && (binding.implementation != ALL_OF || !policy.is_satisfied(&current.pending)));
                    if current.deadline.is_none() && !current.pending.is_empty() && needs_deadline {
                        WorkInput::StartWait(current.sequence)
                    } else if transition && binding.implementation != ALL_OF {
                        WorkInput::Handoff
                    } else {
                        WorkInput::Input(
                            Inbox {
                                project: event.project.clone(),
                                run: event.run.clone(),
                                revision: event.revision.clone(),
                                node: event.node.clone(),
                                group: event.group.clone(),
                                sequence: current.sequence,
                                pending: current.pending,
                                recent: current.recent,
                                fired: current.fired,
                                state: current.state,
                                arrived: incoming.clone(),
                            },
                            options.policy,
                        )
                    }
                };
                let binding = if matches!(input, WorkInput::Handoff) { empty_binding() } else { binding };
                (binding, input)
            }
            Job::Deadline => (node.input.clone(), WorkInput::Deadline),
            Job::Body { context, inputs } => (node.body.clone(), WorkInput::Body(context.clone(), inputs.clone())),
            Job::Output { context, result } => {
                let options = node.output.output_options()?;
                let binding = Binding { implementation: node.output.implementation.clone(), config: options.config };
                (binding, self.output_work(context, result)?)
            }
            Job::Gate { context, name, result } => {
                let mut options = node.output.output_options()?;
                let binding = options.gates.handlers.remove(name).ok_or_else(|| Error::Invalid("unknown output gate handler".into()))?;
                (binding, self.output_work(context, result)?)
            }
            Job::OutputRef { result_id, name } => {
                let (context, result) = self.body_result(result_id)?;
                let mut options = node.output.output_options()?;
                let binding = match name {
                    Some(name) => options.gates.handlers.remove(name).ok_or_else(|| Error::Invalid("unknown output gate handler".into()))?,
                    None => Binding { implementation: node.output.implementation.clone(), config: options.config },
                };
                (binding, self.output_work(context, result)?)
            }
            Job::Effect { activation, binding, value } => (binding.clone(), WorkInput::Effect(EffectContext { id: event.id.clone(), activation: activation.clone() }, value.clone())),
            Job::Execute { .. } | Job::Result { .. } => return Err(Error::Invalid("execution source is not a graph transition".into())),
        };
        Ok(Preparation::Work(Box::new(Work { event: event.clone(), binding, input })))
    }

    /// Apply a result to the freshest persisted snapshot. Persist the changed run and returned
    /// follow-ups atomically, then give the follow-ups to ruvent when completing this event.
    pub fn commit(&mut self, decision: Decision) -> Result<Vec<Event>> {
        self.commit_at(decision, now_ms())
    }

    pub fn commit_at(&mut self, decision: Decision, now: u64) -> Result<Vec<Event>> {
        let event = decision.event;
        let row = self.record(&event)?;
        if let Some(receipt) = &row.receipt {
            return Ok(self.unfinished(receipt));
        }
        if !self.can_work(&event) {
            return Ok(Vec::new());
        }
        let source = self.execution_source(row)?;
        if let Job::Execute { .. } = row.data {
            let result = self.result_record(&event, &source.event.id, decision.answer);
            self.validate_records(std::slice::from_ref(&result))?;
            return Ok(self.complete_record(&event, vec![result], Vec::new()));
        }
        if matches!(decision.answer, Answer::Handoff) {
            let execute = self.execution_record(&event, &event.id);
            self.validate_records(std::slice::from_ref(&execute))?;
            if matches!(row.data, Job::Input { .. }) {
                self.accept_delivery(&event)?;
            }
            return Ok(self.complete_record(&event, vec![execute], Vec::new()));
        }
        if let Job::Result { answer, .. } = &row.data {
            if let Some(sequence) = answer.input_sequence() {
                if sequence != self.inbox(&event).sequence {
                    let retry = self.execution_record(&event, &source.event.id);
                    self.validate_records(std::slice::from_ref(&retry))?;
                    return Ok(self.complete_record(&event, vec![retry], Vec::new()));
                }
            }
        }
        let mut inbox = None;
        let mut activation = false;
        let mut stop = None;
        let mut rejected = Vec::new();
        let children = match (decision.answer, &source.data) {
            (Answer::IgnoreInput, Job::Input { .. }) => Vec::new(),
            (Answer::StartWait(sequence), Job::Input { incoming }) => {
                let current = self.inbox(&event);
                if current.sequence != sequence {
                    return Err(Error::Stale);
                }
                let (state, children) = self.start_wait(&event, current, incoming.as_ref(), source.accepted, now)?;
                inbox = Some(state);
                children
            }
            (Answer::ElapsedWait(sequence), Job::Input { .. }) => {
                let mut current = self.inbox(&event);
                if current.sequence != sequence {
                    return Err(Error::Stale);
                }
                let (_, at) = current.deadline.as_ref().ok_or(Error::Stale)?;
                if now < *at {
                    return Err(Error::NotDue(*at - now));
                }
                current.expire()?;
                inbox = Some(current);
                Vec::new()
            }
            (Answer::Deadline, Job::Deadline) => {
                let at = event.not_before_ms.ok_or_else(|| Error::Invalid("input deadline lacks a timestamp".into()))?;
                let mut current = self.inbox(&event);
                if current.deadline.as_ref().is_some_and(|(id, _)| id == &event.id) {
                    if now < at {
                        return Err(Error::NotDue(at - now));
                    }
                    current.expire()?;
                    inbox = Some(current);
                }
                Vec::new()
            }
            (Answer::Input { sequence, choice }, Job::Input { incoming }) => {
                let mut current = self.inbox(&event);
                if current.sequence != sequence {
                    return Err(Error::Stale);
                }
                let action = if current.deadline.as_ref().is_some_and(|(_, at)| now >= *at) {
                    current.expire()?;
                    inbox = Some(current);
                    InputCommit::Waiting
                } else {
                    let arrival = incoming.as_ref().filter(|_| !source.accepted);
                    let (state, action) = self.commit_input(&event, current, arrival, choice)?;
                    inbox = Some(state);
                    action
                };
                match action {
                    InputCommit::Waiting => Vec::new(),
                    InputCommit::Activated(children) => {
                        activation = true;
                        children
                    }
                    InputCommit::Budget => {
                        stop = Some(Termination { result: serde_json::json!({"reason": "activation_budget"}), drain: false });
                        Vec::new()
                    }
                }
            }
            (Answer::Body(result), Job::Body { context, .. }) => self.output_records(&event, context, BodyOutput::Inline(result))?,
            (Answer::RecordedBody, Job::Body { context, .. }) if matches!(row.data, Job::Result { answer: Answer::Body(_), .. }) => {
                self.output_records(&event, context, BodyOutput::Reference(&event.id))?
            }
            (Answer::Output(output), job) => {
                let context = match job {
                    Job::Output { context, .. } | Job::Gate { context, .. } => context,
                    Job::OutputRef { result_id, .. } => self.body_result(result_id)?.0,
                    _ => return Err(Error::Invalid("output decision has no output work".into())),
                };
                match output {
                    Output::Emit(deliveries) => self.actions(&source.event, context, deliveries.into_iter().map(Action::from).collect())?.0,
                    Output::Actions(actions) => {
                        let (children, skipped) = self.actions(&source.event, context, actions)?;
                        rejected = skipped;
                        children
                    }
                    Output::Stop(result) if source.event.kind != EventKind::Gate => {
                        stop = Some(Termination { result, drain: self.pending_finalizers != 0 });
                        Vec::new()
                    }
                    Output::Stop(_) => return Err(Error::Invalid("a configured gate handler cannot stop the run directly".into())),
                }
            }
            (Answer::Effect, Job::Effect { .. }) => Vec::new(),
            _ => return Err(Error::Invalid("event and decision stages differ".into())),
        };
        self.validate_records(&children)?;
        if let Some(state) = inbox {
            self.inboxes.insert(inbox_key(&event), state);
        }
        if activation {
            self.activation_count += 1;
        }
        if let Some(termination) = stop {
            self.termination = Some(termination);
        }
        Ok(self.complete_record(&event, children, rejected))
    }

    fn complete_record(&mut self, event: &Event, children: Vec<Record>, rejected: Vec<OptionalRejection>) -> Vec<Event> {
        let follow_ups: Vec<_> = children.iter().map(|child| child.event.clone()).collect();
        for child in children {
            self.events.entry(child.event.id.clone()).or_insert_with(|| {
                self.pending_finalizers += usize::from(child.event.kind.is_finalizer());
                child
            });
        }
        let row = self.events.get_mut(&event.id).expect("validated parent event");
        row.receipt = Some(follow_ups.clone());
        if let Job::Result { source, .. } = &row.data {
            if !rejected.is_empty() {
                let source = source.clone();
                self.events.get_mut(&source).expect("validated execution source").rejected_optional = rejected;
            }
        } else {
            row.rejected_optional = rejected;
        }
        if event.kind.is_finalizer() {
            self.pending_finalizers = self.pending_finalizers.saturating_sub(1);
        }
        follow_ups
    }

    fn execution_source<'a>(&'a self, row: &'a Record) -> Result<&'a Record> {
        match &row.data {
            Job::Execute { source } | Job::Result { source, .. } => self.events.get(source).ok_or(Error::UnknownEvent),
            _ => Ok(row),
        }
    }

    fn execution_record(&self, parent: &Event, source: &str) -> Record {
        let mut event = self.event(parent.stage, &parent.node, &parent.group, &["execute", &parent.id]);
        event.kind = parent.kind;
        event.step = ExecutionStep::Execute;
        Record::new(event, Job::Execute { source: source.into() })
    }

    fn result_record(&self, execution: &Event, source: &str, answer: Answer) -> Record {
        let mut event = self.event(execution.stage, &execution.node, &execution.group, &["result", &execution.id]);
        event.kind = execution.kind;
        event.step = ExecutionStep::Result;
        Record::new(event, Job::Result { source: source.into(), answer })
    }

    fn commit_input(&self, event: &Event, mut inbox: InboxState, incoming: Option<&Message>, choice: Input) -> Result<(InboxState, InputCommit)> {
        inbox.advance()?;
        if let Some(incoming) = incoming {
            inbox.arrive(incoming.clone());
        }
        inbox.recent.clear();
        let (key, take, read, state, requested_recheck) = match choice {
            Input::Fire { key, take, read, state } => (key, take, read, state, false),
            Input::FireAndRecheck { key, take, read, state } => (key, take, read, state, true),
            Input::Wait { state } => {
                inbox.state = state;
                return Ok((inbox, InputCommit::Waiting));
            }
        };
        if key.is_empty() {
            return Err(Error::Invalid("empty firing key".into()));
        }
        if inbox.fired.contains(&key) {
            inbox.state = state;
            return Ok((inbox, InputCommit::Waiting));
        }

        let mut inputs = Vec::with_capacity(take.len() + read.len());
        let mut selected = BTreeSet::new();
        for item in take.iter().chain(&read) {
            if !selected.insert(item) {
                return Err(Error::Invalid("duplicate input selection".into()));
            }
            let message = inbox.pending.iter().find(|message| &message.id == item).ok_or_else(|| Error::Invalid("input selection is unavailable".into()))?;
            inputs.push(message.clone());
        }
        if inputs.is_empty() {
            return Err(Error::Invalid("empty input selection".into()));
        }
        if self.activation_count >= self.plan.max_activations {
            return Ok((inbox, InputCommit::Budget));
        }

        let taken: BTreeSet<_> = take.iter().collect();
        inbox.pending.retain(|message| !taken.contains(&message.id));
        inbox.fired.insert(key.clone());
        inbox.state = state;
        inbox.deadline = None;
        let body = self.event(Stage::Body, &event.node, &event.group, &[&event.group, &key]);
        let context = Activation { id: body.id.clone(), project: body.project.clone(), run: body.run.clone(), revision: body.revision.clone(), node: body.node.clone(), group: body.group.clone() };
        let mut children = vec![Record::new(body, Job::Body { context, inputs })];
        if !inbox.pending.is_empty() && (requested_recheck || !take.is_empty()) {
            let recheck = self.event(Stage::Input, &event.node, &event.group, &["recheck", &event.id]);
            children.push(Record::new(recheck, Job::Input { incoming: None }));
        }
        Ok((inbox, InputCommit::Activated(children)))
    }

    fn start_wait(&self, event: &Event, mut current: InboxState, incoming: Option<&Message>, accepted: bool, now: u64) -> Result<(InboxState, Vec<Record>)> {
        let wait = self.plan.nodes[&event.node].input.input_options()?.policy.and_then(|policy| policy.wait_ms).ok_or_else(|| Error::Invalid("missing input wait policy".into()))?;
        if !accepted {
            if let Some(message) = incoming {
                current.arrive(message.clone());
            }
        }
        current.advance()?;
        let at = now.saturating_add(wait);
        let mut deadline = self.event(Stage::Input, &event.node, &event.group, &["deadline", &event.id]);
        deadline.kind = EventKind::Deadline;
        deadline.not_before_ms = Some(at);
        current.deadline = Some((deadline.id.clone(), at));
        let check = self.event(Stage::Input, &event.node, &event.group, &["check", &event.id]);
        let mut check = Record::new(check, Job::Input { incoming: incoming.cloned() });
        check.accepted = true;
        Ok((current, vec![Record::new(deadline, Job::Deadline), check]))
    }

    fn output_records(&self, event: &Event, context: &Activation, result: BodyOutput<'_>) -> Result<Vec<Record>> {
        let handlers = self.plan.nodes[&event.node].output.output_options()?.gates.handlers;
        if handlers.is_empty() {
            let output = self.event(Stage::Output, &event.node, &event.group, &[&context.id]);
            let job = match result {
                BodyOutput::Inline(result) => Job::Output { context: context.clone(), result },
                BodyOutput::Reference(result_id) => Job::OutputRef { result_id: result_id.into(), name: None },
            };
            return Ok(vec![Record::new(output, job)]);
        }
        Ok(handlers
            .into_keys()
            .map(|name| {
                let mut output = self.event(Stage::Output, &event.node, &event.group, &["gate", &context.id, &name]);
                output.kind = EventKind::Gate;
                let job = match &result {
                    BodyOutput::Inline(result) => Job::Gate { context: context.clone(), name, result: result.clone() },
                    BodyOutput::Reference(result_id) => Job::OutputRef { result_id: (*result_id).into(), name: Some(name) },
                };
                Record::new(output, job)
            })
            .collect())
    }

    fn body_result(&self, id: &str) -> Result<(&Activation, &Value)> {
        let row = self.events.get(id).ok_or(Error::UnknownEvent)?;
        let Job::Result { answer: Answer::Body(result), .. } = &row.data else {
            return Err(Error::Invalid("output does not reference a body result".into()));
        };
        let Job::Body { context, .. } = &self.execution_source(row)?.data else {
            return Err(Error::Invalid("body result does not reference its activation".into()));
        };
        Ok((context, result))
    }

    fn output_work(&self, context: &Activation, result: &Value) -> Result<WorkInput> {
        let row = self.events.get(&context.id).ok_or(Error::UnknownEvent)?;
        let Job::Body { inputs, .. } = &row.data else {
            return Err(Error::Invalid("output activation has no body inputs".into()));
        };
        Ok(WorkInput::Output(context.clone(), inputs.clone(), result.clone()))
    }

    fn actions(&self, event: &Event, context: &Activation, actions: Vec<Action>) -> Result<(Vec<Record>, Vec<OptionalRejection>)> {
        if actions.len() > MAX_FOLLOW_UPS {
            return Err(Error::Invalid("too many output actions".into()));
        }
        let node = &self.plan.nodes[&event.node];
        let options = node.output.output_options()?;
        let mut required = Vec::new();
        let mut optional = Vec::new();
        for (index, action) in actions.into_iter().enumerate() {
            let index = index.to_string();
            let is_optional = matches!(&action, Action::TryDeliver { .. });
            match action {
                Action::Deliver { delivery } | Action::TryDeliver { delivery } => {
                    if !node.targets.contains(&delivery.to) || delivery.kind.is_empty() || delivery.group.is_empty() {
                        return Err(Error::Invalid("output destination or message".into()));
                    }
                    if self.termination.is_some() {
                        continue;
                    }
                    let child = self.event(Stage::Input, &delivery.to, &delivery.group, &["delivery", &event.id, &index]);
                    let message = Message { id: child.id.clone(), kind: delivery.kind, group: delivery.group, value: delivery.value };
                    let record = Record::new(child, Job::Input { incoming: Some(message) });
                    if is_optional {
                        optional.push(record);
                    } else {
                        self.validate_capacity(&record, &required)?;
                        required.push(record);
                    }
                }
                Action::Effect { name, value } => {
                    let binding = options.gates.effects.get(&name).ok_or_else(|| Error::Invalid(format!("unknown output effect: {name}")))?;
                    let mut child = self.event(Stage::Output, &event.node, &event.group, &["effect", &event.id, &index]);
                    child.kind = EventKind::Effect;
                    required.push(Record::new(child, Job::Effect { activation: context.clone(), binding: binding.clone(), value }));
                }
            }
        }
        let mut rejected = Vec::new();
        for record in optional {
            match self.validate_capacity(&record, &required) {
                Err(Error::Capacity) => rejected.push(OptionalRejection { event_id: record.event.id, reason: RejectionReason::Capacity }),
                Err(Error::InputExpired) => rejected.push(OptionalRejection { event_id: record.event.id, reason: RejectionReason::Expired }),
                Err(error) => return Err(error),
                Ok(()) => required.push(record),
            }
        }
        Ok((required, rejected))
    }

    fn validate_capacity(&self, candidate: &Record, proposed: &[Record]) -> Result<()> {
        let Job::Input { incoming: Some(message) } = &candidate.data else { return Ok(()) };
        let event = &candidate.event;
        let options = self.plan.nodes[&event.node].input.input_options()?;
        if !options.observes(&message.kind) || self.events.contains_key(&event.id) {
            return Ok(());
        }
        let current = self.inboxes.get(&inbox_key(event));
        if current.is_some_and(|inbox| inbox.expired) {
            return Err(Error::InputExpired);
        }
        let Some(policy) = options.policy.as_ref().filter(|policy| policy.max_pending.is_some()) else { return Ok(()) };
        let max = policy.max_pending.expect("selected policy capacity");
        let mut counts = BTreeMap::<&str, usize>::new();
        let mut total = 0_usize;
        let mut count = |message: &Message| {
            total += 1;
            if let Some((kind, _)) = policy.required.get_key_value(&message.kind) {
                *counts.entry(kind).or_default() += 1;
            }
        };
        if let Some(inbox) = current {
            for pending in &inbox.pending {
                count(pending);
            }
        }
        for row in self.events.values().chain(proposed).chain(std::iter::once(candidate)) {
            if row.event.node == event.node && row.event.group == event.group && !row.accepted && row.receipt.is_none() {
                if let Job::Input { incoming: Some(incoming) } = &row.data {
                    if options.observes(&incoming.kind) {
                        count(incoming);
                    }
                }
            }
        }
        let missing: usize = policy.required.iter().map(|(kind, needed)| needed.saturating_sub(*counts.get(kind.as_str()).unwrap_or(&0))).sum();
        if total.saturating_add(missing) > max {
            Err(Error::Capacity)
        } else {
            Ok(())
        }
    }

    fn can_work(&self, event: &Event) -> bool {
        self.termination.as_ref().is_none_or(|stop| stop.drain && event.kind.is_finalizer())
    }

    fn unfinished(&self, receipt: &[Event]) -> Vec<Event> {
        receipt.iter().filter(|child| self.can_work(child) && self.events.get(&child.id).is_some_and(|row| row.receipt.is_none())).cloned().collect()
    }

    fn record(&self, event: &Event) -> Result<&Record> {
        self.events.get(&event.id).filter(|row| row.event == *event).ok_or(Error::UnknownEvent)
    }

    fn inbox(&self, event: &Event) -> InboxState {
        self.inboxes.get(&inbox_key(event)).cloned().unwrap_or_default()
    }

    fn validate_records(&self, records: &[Record]) -> Result<()> {
        let mut new = BTreeMap::new();
        for row in records {
            if let Some(old) = self.events.get(&row.event.id).or_else(|| new.get(&row.event.id).copied()) {
                if old.event != row.event || old.data != row.data {
                    return Err(Error::Conflict);
                }
            }
            new.insert(&row.event.id, row);
        }
        Ok(())
    }

    fn event(&self, stage: Stage, node: &str, group: &str, key: &[&str]) -> Event {
        let mut hash = Sha256::new();
        for component in ["ruvent-graph/1", &self.plan.project, &self.id, &self.plan.revision, stage.label(), node].into_iter().chain(key.iter().copied()) {
            hash.update((component.len() as u64).to_be_bytes());
            hash.update(component.as_bytes());
        }
        let digest = hash.finalize();
        let mut bytes = [0_u8; 16];
        bytes.copy_from_slice(&digest[..16]);
        bytes[6] = (bytes[6] & 0x0f) | 0x80;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        let mut id = String::with_capacity(32);
        for byte in bytes {
            write!(id, "{byte:02x}").expect("formatting a string");
        }
        Event {
            id,
            project: self.plan.project.clone(),
            run: self.id.clone(),
            revision: self.plan.revision.clone(),
            node: node.into(),
            group: group.into(),
            stage,
            kind: EventKind::Standard,
            step: ExecutionStep::Transition,
            not_before_ms: None,
        }
    }
}

impl Answer {
    fn input_sequence(&self) -> Option<u64> {
        match *self {
            Self::Input { sequence, .. } | Self::StartWait(sequence) | Self::ElapsedWait(sequence) => Some(sequence),
            _ => None,
        }
    }
}

fn empty_binding() -> Binding {
    Binding { implementation: String::new(), config: Value::Null }
}

enum BodyOutput<'a> {
    Inline(Value),
    Reference(&'a str),
}

enum InputCommit {
    Waiting,
    Activated(Vec<Record>),
    Budget,
}

fn inbox_key(event: &Event) -> String {
    inbox_key_parts(&event.node, &event.group)
}

fn inbox_key_parts(node: &str, group: &str) -> String {
    // JSON map keys must be strings. Length prefix avoids node/group collisions.
    format!("{}:{}{}", node.len(), node, group)
}

fn is_zero(value: &usize) -> bool {
    *value == 0
}
