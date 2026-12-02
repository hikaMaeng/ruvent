use crate::{Activation, Binding, Error, Event, Executor, Inbox, Input, Message, Output, Plan, Result, Stage};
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
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Termination {
    result: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Record {
    event: Event,
    data: Job,
    receipt: Option<Vec<Event>>,
    #[serde(default)]
    accepted: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Job {
    Input { incoming: Option<Message> },
    Body { context: Activation, inputs: Vec<Message> },
    Output { context: Activation, result: Value },
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct InboxState {
    sequence: u64,
    pending: Vec<Message>,
    #[serde(default)]
    recent: Vec<Message>,
    fired: BTreeSet<String>,
    state: Value,
}

impl InboxState {
    fn advance(&mut self) -> Result<()> {
        self.sequence = self.sequence.checked_add(1).ok_or_else(|| Error::Invalid("input sequence overflow".into()))?;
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
    IgnoreInput,
    Input(Inbox),
    Body(Activation, Vec<Message>),
    Output(Activation, Value),
}

pub struct Decision {
    event: Event,
    answer: Answer,
}

enum Answer {
    IgnoreInput,
    Input { sequence: u64, choice: Input },
    Body(Value),
    Output(Output),
}

impl Work {
    /// Execute user code outside the transaction that commits the graph transition.
    pub async fn evaluate(self, executor: &(impl Executor + ?Sized)) -> Result<Decision> {
        let answer = match self.input {
            WorkInput::IgnoreInput => Answer::IgnoreInput,
            WorkInput::Input(snapshot) => Answer::Input { sequence: snapshot.sequence, choice: executor.input(&self.binding, &snapshot).await? },
            WorkInput::Body(context, inputs) => Answer::Body(executor.body(&self.binding, &context, &inputs).await?),
            WorkInput::Output(context, result) => Answer::Output(executor.output(&self.binding, &context, &result).await?),
        };
        Ok(Decision { event: self.event, answer })
    }
}

impl Run {
    pub fn new(plan: Plan, run_id: String) -> Result<Self> {
        plan.validate()?;
        if run_id.is_empty() {
            return Err(Error::Invalid("empty run id".into()));
        }
        Ok(Self { id: run_id, plan, events: BTreeMap::new(), inboxes: BTreeMap::new(), activation_count: 0, termination: None })
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn plan(&self) -> &Plan {
        &self.plan
    }

    pub fn result(&self) -> Option<&Value> {
        self.termination.as_ref().map(|stop| &stop.result)
    }

    /// Read body results that have been committed and can be used at a deadline.
    pub fn completed_bodies<'a>(&'a self, implementation: &'a str) -> impl Iterator<Item = &'a Value> {
        self.events.values().filter_map(move |row| match &row.data {
            Job::Output { result, .. } if self.plan.nodes[&row.event.node].body.implementation == implementation => Some(result),
            _ => None,
        })
    }

    /// Read messages whose delivery to a node has been committed.
    pub fn deliveries_to<'a>(&'a self, node: &'a str, kind: &'a str) -> impl Iterator<Item = &'a Value> {
        self.events.values().filter_map(move |row| match &row.data {
            Job::Input { incoming: Some(message) } if row.event.node == node && message.kind == kind => Some(&message.value),
            _ => None,
        })
    }

    /// Finish a run under an application-owned deadline or other terminal policy.
    pub fn finish(&mut self, result: Value) {
        if self.termination.is_none() {
            self.termination = Some(Termination { result });
        }
    }

    /// Work without receipts. The caller may deliver these references in any order.
    pub fn ready(&self) -> Vec<Event> {
        if self.termination.is_some() {
            return Vec::new();
        }
        self.events.values().filter(|row| row.receipt.is_none()).map(|row| row.event.clone()).collect()
    }

    /// Register an external delivery. Replay with the same producer key and data returns the same event.
    pub fn register_input(&mut self, node: &str, mut message: Message) -> Result<Event> {
        if !self.plan.entries.contains(node) || message.id.is_empty() || message.kind.is_empty() || message.group.is_empty() {
            return Err(Error::Invalid("invalid entry or message".into()));
        }
        let event = self.event(Stage::Input, node, &message.group, &["entry", &message.id]);
        message.id = event.id.clone();
        let row = Record { event: event.clone(), data: Job::Input { incoming: Some(message) }, receipt: None, accepted: false };
        self.validate_records(std::slice::from_ref(&row))?;
        if self.events.contains_key(&event.id) {
            return Ok(event);
        }
        if self.termination.is_some() {
            return Err(Error::Stopped);
        }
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
        if !self.plan.nodes[&event.node].input.input_options()?.observes(&message.kind) {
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
        let row = self.record(event)?;
        if self.termination.is_some() {
            return Ok(Preparation::Replay(Vec::new()));
        }
        if let Some(receipt) = &row.receipt {
            return Ok(Preparation::Replay(self.unfinished(receipt)));
        }
        let node = &self.plan.nodes[&event.node];
        let (binding, input) = match &row.data {
            Job::Input { incoming } => {
                let options = node.input.input_options()?;
                if incoming.as_ref().is_some_and(|message| !options.observes(&message.kind)) {
                    return Ok(Preparation::Work(Box::new(Work { event: event.clone(), binding: node.input.clone(), input: WorkInput::IgnoreInput })));
                }
                let mut current = self.inbox(event);
                if !row.accepted {
                    if let Some(message) = incoming {
                        current.arrive(message.clone());
                    }
                }
                (
                    Binding { implementation: node.input.implementation.clone(), config: options.config.clone() },
                    WorkInput::Input(Inbox {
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
                    }),
                )
            }
            Job::Body { context, inputs } => (node.body.clone(), WorkInput::Body(context.clone(), inputs.clone())),
            Job::Output { context, result } => (node.output.clone(), WorkInput::Output(context.clone(), result.clone())),
        };
        Ok(Preparation::Work(Box::new(Work { event: event.clone(), binding, input })))
    }

    /// Apply a result to the freshest persisted snapshot. Persist the changed run and returned
    /// follow-ups atomically, then give the follow-ups to ruvent when completing this event.
    pub fn commit(&mut self, decision: Decision) -> Result<Vec<Event>> {
        let event = decision.event;
        let row = self.record(&event)?;
        if self.termination.is_some() {
            return Ok(Vec::new());
        }
        if let Some(receipt) = &row.receipt {
            return Ok(self.unfinished(receipt));
        }
        let mut inbox = None;
        let mut activation = false;
        let mut stop = None;
        let children = match (decision.answer, &row.data) {
            (Answer::IgnoreInput, Job::Input { incoming: Some(message) }) if !self.plan.nodes[&event.node].input.input_options()?.observes(&message.kind) => Vec::new(),
            (Answer::Input { sequence, choice }, Job::Input { incoming }) => {
                let current = self.inbox(&event);
                if current.sequence != sequence {
                    return Err(Error::Stale);
                }
                let arrival = incoming.as_ref().filter(|_| !row.accepted);
                let (state, action) = self.commit_input(&event, current, arrival, choice)?;
                inbox = Some(state);
                match action {
                    InputCommit::Waiting => Vec::new(),
                    InputCommit::Activated(children) => {
                        activation = true;
                        children
                    }
                    InputCommit::Budget => {
                        stop = Some(serde_json::json!({"reason": "activation_budget"}));
                        Vec::new()
                    }
                }
            }
            (Answer::Body(result), Job::Body { context, .. }) => {
                let output = self.event(Stage::Output, &event.node, &event.group, &[&context.id]);
                vec![Record { event: output, data: Job::Output { context: context.clone(), result }, receipt: None, accepted: false }]
            }
            (Answer::Output(Output::Emit(deliveries)), Job::Output { .. }) => self.deliveries(&event, deliveries)?,
            (Answer::Output(Output::Stop(result)), Job::Output { .. }) => {
                stop = Some(result);
                Vec::new()
            }
            _ => return Err(Error::Invalid("event and decision stages differ".into())),
        };
        self.validate_records(&children)?;
        if let Some(state) = inbox {
            self.inboxes.insert(inbox_key(&event), state);
        }
        if activation {
            self.activation_count += 1;
        }
        if let Some(result) = stop {
            self.termination = Some(Termination { result });
        }
        let follow_ups: Vec<_> = children.iter().map(|child| child.event.clone()).collect();
        for child in children {
            self.events.entry(child.event.id.clone()).or_insert(child);
        }
        self.events.get_mut(&event.id).expect("validated parent event").receipt = Some(follow_ups.clone());
        Ok(follow_ups)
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
        let body = self.event(Stage::Body, &event.node, &event.group, &[&event.group, &key]);
        let context = Activation { id: body.id.clone(), project: body.project.clone(), run: body.run.clone(), revision: body.revision.clone(), node: body.node.clone(), group: body.group.clone() };
        let mut children = vec![Record { event: body, data: Job::Body { context, inputs }, receipt: None, accepted: false }];
        if !inbox.pending.is_empty() && (requested_recheck || !take.is_empty()) {
            let recheck = self.event(Stage::Input, &event.node, &event.group, &["recheck", &event.id]);
            children.push(Record { event: recheck, data: Job::Input { incoming: None }, receipt: None, accepted: false });
        }
        Ok((inbox, InputCommit::Activated(children)))
    }

    fn deliveries(&self, event: &Event, deliveries: Vec<crate::Delivery>) -> Result<Vec<Record>> {
        if deliveries.len() > MAX_FOLLOW_UPS {
            return Err(Error::Invalid("too many output deliveries".into()));
        }
        let allowed = &self.plan.nodes[&event.node].targets;
        deliveries
            .into_iter()
            .enumerate()
            .map(|(index, delivery)| {
                if !allowed.contains(&delivery.to) || delivery.kind.is_empty() || delivery.group.is_empty() {
                    return Err(Error::Invalid("output destination or message".into()));
                }
                let child = self.event(Stage::Input, &delivery.to, &delivery.group, &["delivery", &event.id, &index.to_string()]);
                let message = Message { id: child.id.clone(), kind: delivery.kind, group: delivery.group, value: delivery.value };
                Ok(Record { event: child, data: Job::Input { incoming: Some(message) }, receipt: None, accepted: false })
            })
            .collect()
    }

    fn unfinished(&self, receipt: &[Event]) -> Vec<Event> {
        receipt.iter().filter(|child| self.events.get(&child.id).is_some_and(|row| row.receipt.is_none())).cloned().collect()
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
        Event { id, project: self.plan.project.clone(), run: self.id.clone(), revision: self.plan.revision.clone(), node: node.into(), group: group.into(), stage }
    }
}

enum InputCommit {
    Waiting,
    Activated(Vec<Record>),
    Budget,
}

fn inbox_key(event: &Event) -> String {
    // JSON map keys must be strings. Length prefix avoids node/group collisions.
    format!("{}:{}{}", event.node.len(), event.node, event.group)
}
