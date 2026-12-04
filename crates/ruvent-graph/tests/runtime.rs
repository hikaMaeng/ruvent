use async_trait::async_trait;
use ruvent_graph::{Activation, Binding, Delivery, Error, Event, Executor, Inbox, Input, Message, Node, Output, Plan, Preparation, Result, Run, Stage};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};

fn node(uses: &[&str], targets: &[&str], types: &[&str]) -> Node {
    Node {
        input: Binding { implementation: uses[0].into(), config: json!(types) },
        body: Binding { implementation: uses[1].into(), config: Value::Null },
        output: Binding { implementation: uses[2].into(), config: json!(targets) },
        targets: targets.iter().map(|target| (*target).into()).collect(),
    }
}

fn diamond() -> Plan {
    Plan {
        project: "p".into(),
        revision: "v1".into(),
        entries: ["start".into()].into(),
        max_activations: 20,
        nodes: [
            ("start".into(), node(&["types", "identity", "fanout"], &["a", "b"], &["query"])),
            ("a".into(), node(&["types", "identity", "fanout"], &["join"], &["start"])),
            ("b".into(), node(&["types", "identity", "fanout"], &["join"], &["start"])),
            ("join".into(), node(&["types", "identity", "stop"], &[], &["a", "b"])),
        ]
        .into(),
    }
}

#[derive(Default)]
struct TestExecutor {
    body_calls: AtomicUsize,
}

#[async_trait]
impl Executor for TestExecutor {
    async fn input(&self, binding: &Binding, snapshot: &Inbox) -> Result<Input> {
        assert_eq!(binding.implementation, "types");
        let mut take = Vec::new();
        for kind in binding.config.as_array().expect("type list") {
            let Some(message) = snapshot.pending.iter().find(|message| json!(message.kind) == *kind && !take.contains(&message.id)) else {
                return Ok(Input::Wait { state: Value::Null });
            };
            take.push(message.id.clone());
        }
        Ok(Input::Fire { key: take.join(","), take, read: Vec::new(), state: Value::Null })
    }

    async fn body(&self, binding: &Binding, _: &Activation, inputs: &[Message]) -> Result<Value> {
        assert_eq!(binding.implementation, "identity");
        self.body_calls.fetch_add(1, Ordering::Relaxed);
        Ok(json!(inputs.iter().map(|message| (&message.kind, &message.value)).collect::<Vec<_>>()))
    }

    async fn output(&self, binding: &Binding, context: &Activation, result: &Value) -> Result<Output> {
        match binding.implementation.as_str() {
            "stop" => Ok(Output::Stop(result.clone())),
            "null" => Ok(Output::Stop(Value::Null)),
            "fanout" => Ok(Output::Emit(
                binding
                    .config
                    .as_array()
                    .expect("target list")
                    .iter()
                    .map(|target| Delivery { to: target.as_str().expect("target").into(), kind: context.node.clone(), group: context.group.clone(), value: result.clone() })
                    .collect(),
            )),
            _ => Err(Error::Executor("unknown test binding".into())),
        }
    }
}

fn legacy_run(plan: Plan, id: String) -> Result<Run> {
    let mut snapshot = serde_json::to_value(Run::new(plan, id)?).unwrap();
    let fields = snapshot.as_object_mut().unwrap();
    fields.remove("split_execution");
    fields.remove("result_references");
    Ok(serde_json::from_value(snapshot).unwrap())
}

async fn apply(run: &mut Run, event: &Event, executor: &impl Executor) -> Result<Vec<Event>> {
    match run.prepare(event)? {
        Preparation::Replay(events) => Ok(events),
        Preparation::Work(work) => run.commit(work.evaluate(executor).await?),
    }
}

fn json_round_trip(run: &Run) -> Run {
    serde_json::from_slice(&serde_json::to_vec(run).expect("serialize")).expect("restore")
}

fn query() -> Message {
    Message { id: "query-1".into(), kind: "query".into(), group: "root".into(), value: json!("citation") }
}

#[tokio::test]
async fn continuation_fanout_reverse_join_restart_and_replay() -> Result<()> {
    let executor = TestExecutor::default();
    let mut run = legacy_run(diamond(), "test".into())?;
    let ingress = run.register_input("start", query())?;
    assert_eq!(ingress, run.register_input("start", query())?);
    let mut conflict = query();
    conflict.group = "other".into();
    assert_eq!(run.register_input("start", conflict), Err(Error::Conflict));

    let body = apply(&mut run, &ingress, &executor).await?.remove(0);
    assert_eq!(body.stage, Stage::Body);
    let output = apply(&mut run, &body, &executor).await?.remove(0);
    run = json_round_trip(&run);
    assert_eq!(apply(&mut run, &body, &executor).await?, vec![output.clone()]);
    assert_eq!(executor.body_calls.load(Ordering::Relaxed), 1);

    let fanout = output;
    let branches = apply(&mut run, &fanout, &executor).await?;
    assert_eq!(branches.iter().map(|event| event.node.as_str()).collect::<Vec<_>>(), ["a", "b"]);
    let mut incoming_to_join = Vec::new();
    for (index, branch) in branches.iter().rev().enumerate() {
        let body = apply(&mut run, branch, &executor).await?.remove(0);
        let output = apply(&mut run, &body, &executor).await?.remove(0);
        incoming_to_join.extend(apply(&mut run, &output, &executor).await?);
        let unopened = if index == 0 { branches[..1].to_vec() } else { Vec::new() };
        let original_output = run.prepare(&fanout)?;
        assert!(matches!(original_output, Preparation::Replay(children) if children == unopened));
    }

    // Both gate workers evaluated the list before receiving the other branch.
    let mut decisions = Vec::new();
    for event in &incoming_to_join {
        let Preparation::Work(work) = run.prepare(event)? else { panic!("new input") };
        decisions.push(work.evaluate(&executor).await?);
    }
    assert!(run.commit(decisions.remove(0))?.is_empty());
    assert_eq!(run.commit(decisions.remove(0)), Err(Error::Stale));
    let join_body = apply(&mut run, &incoming_to_join[1], &executor).await?.remove(0);
    assert_eq!(join_body.stage, Stage::Body);
    let join_output = apply(&mut run, &join_body, &executor).await?.remove(0);
    assert!(apply(&mut run, &join_output, &executor).await?.is_empty());
    let result = run.result().expect("stopped").as_array().expect("array");
    assert_eq!(result[0][0], "a");
    assert_eq!(result[1][0], "b");
    assert_eq!(executor.body_calls.load(Ordering::Relaxed), 4);
    assert!(apply(&mut run, &ingress, &executor).await?.is_empty());
    assert!(run.ready().is_empty());
    Ok(())
}

#[tokio::test]
async fn output_validation_is_atomic_and_run_ids_namespace_events() -> Result<()> {
    let mut plan = diamond();
    plan.nodes.get_mut("start").expect("start").output.config = json!(["a", "join"]);
    let mut run = legacy_run(plan.clone(), "one".into())?;
    let mut other = legacy_run(plan, "two".into())?;
    let entry = run.register_input("start", query())?;
    let other_entry = other.register_input("start", query())?;
    assert_ne!(entry.id, other_entry.id);
    assert!(matches!(other.prepare(&entry), Err(Error::UnknownEvent)));

    let executor = TestExecutor::default();
    let body = apply(&mut run, &entry, &executor).await?.remove(0);
    let output = apply(&mut run, &body, &executor).await?.remove(0);
    assert!(matches!(apply(&mut run, &output, &executor).await, Err(Error::Invalid(_))));
    assert_eq!(run.ready(), vec![output]);
    Ok(())
}

#[tokio::test]
async fn self_delivery_consumes_activation_budget_and_null_stop_survives_storage() -> Result<()> {
    let mut plan = diamond();
    plan.nodes = [("start".into(), node(&["types", "identity", "fanout"], &["start"], &["start"]))].into();
    plan.max_activations = 2;
    let mut run = legacy_run(plan.clone(), "loop".into())?;
    let mut seed = query();
    seed.kind = "start".into();
    run.register_input("start", seed.clone())?;
    let executor = TestExecutor::default();
    for _ in 0..10 {
        let Some(event) = run.ready().into_iter().next() else { break };
        apply(&mut run, &event, &executor).await?;
    }
    assert_eq!(run.result(), Some(&json!({"reason":"activation_budget"})));
    assert_eq!(executor.body_calls.load(Ordering::Relaxed), 2);

    plan.nodes.get_mut("start").expect("start").output.implementation = "null".into();
    let mut null = legacy_run(plan, "null".into())?;
    null.register_input("start", seed)?;
    for _ in 0..3 {
        let event = null.ready().remove(0);
        apply(&mut null, &event, &executor).await?;
    }
    assert_eq!(json_round_trip(&null).result(), Some(&Value::Null));
    Ok(())
}

#[tokio::test]
async fn one_output_sends_two_distinct_messages_to_the_same_inbox() -> Result<()> {
    let mut plan = diamond();
    plan.nodes = [("start".into(), node(&["types", "identity", "fanout"], &["join"], &["query"])), ("join".into(), node(&["types", "identity", "stop"], &[], &["start", "start"]))].into();
    plan.nodes.get_mut("start").expect("start").output.config = json!(["join", "join"]);
    let mut run = legacy_run(plan, "two-messages".into())?;
    let entry = run.register_input("start", query())?;
    let executor = TestExecutor::default();
    let body = apply(&mut run, &entry, &executor).await?.remove(0);
    let output = apply(&mut run, &body, &executor).await?.remove(0);
    let deliveries = apply(&mut run, &output, &executor).await?;
    assert_eq!(deliveries.len(), 2);
    assert_ne!(deliveries[0].id, deliveries[1].id);
    for event in &deliveries {
        assert_eq!(event.node, "join");
    }
    assert!(apply(&mut run, &deliveries[1], &executor).await?.is_empty());
    assert!(apply(&mut run, &deliveries[1], &executor).await?.is_empty());
    assert_eq!(apply(&mut run, &deliveries[0], &executor).await?.len(), 1);
    Ok(())
}

struct ReviewGate;

#[async_trait]
impl Executor for ReviewGate {
    async fn input(&self, _: &Binding, snapshot: &Inbox) -> Result<Input> {
        let candidates = snapshot.pending.iter().filter(|message| message.kind == "query").collect::<Vec<_>>();
        assert_eq!(candidates.len(), 1);
        if snapshot.pending.iter().any(|message| message.kind == "withdrawal") {
            return Ok(Input::Wait { state: json!(snapshot.recent.len()) });
        }
        let id = &candidates[0].id;
        Ok(Input::Fire { key: id.clone(), take: vec![id.clone()], read: Vec::new(), state: json!(1) })
    }

    async fn body(&self, _: &Binding, _: &Activation, _: &[Message]) -> Result<Value> {
        panic!("withdrawn evidence cannot reach the body");
    }

    async fn output(&self, _: &Binding, _: &Activation, _: &Value) -> Result<Output> {
        panic!("withdrawn evidence cannot reach the output");
    }
}

fn scoped_review() -> Result<Plan> {
    let mut plan = diamond();
    let gate = &mut plan.nodes.get_mut("start").expect("review entry").input;
    gate.config = json!({"gatePolicy":"exact-review"});
    *gate = gate.clone().with_observed_input_kinds(["query", "withdrawal"])?;
    Ok(plan)
}

struct ScopedReviewGate;

#[async_trait]
impl Executor for ScopedReviewGate {
    async fn input(&self, binding: &Binding, snapshot: &Inbox) -> Result<Input> {
        assert_eq!(binding.config, json!({"gatePolicy":"exact-review"}));
        assert!(snapshot.pending.iter().chain(&snapshot.recent).chain(&snapshot.arrived).all(|message| message.kind != "log"));
        ReviewGate.input(binding, snapshot).await
    }

    async fn body(&self, binding: &Binding, activation: &Activation, inputs: &[Message]) -> Result<Value> {
        ReviewGate.body(binding, activation, inputs).await
    }

    async fn output(&self, binding: &Binding, activation: &Activation, result: &Value) -> Result<Output> {
        ReviewGate.output(binding, activation, result).await
    }
}

#[tokio::test]
async fn unrelated_deliveries_cannot_invalidate_a_scoped_input_decision() -> Result<()> {
    for accept_before_preparing in [false, true] {
        let mut run = legacy_run(scoped_review()?, "scoped-observation".into())?;
        let evidence = run.register_input("start", query())?;
        assert!(run.accept_delivery(&evidence)?);
        let Preparation::Work(work) = run.prepare(&evidence)? else {
            panic!("prepare evidence");
        };
        let decision = work.evaluate(&ScopedReviewGate).await?;

        let mut log = query();
        log.id = "unrelated-log-1".into();
        log.kind = "log".into();
        let log = run.register_input("start", log)?;
        if accept_before_preparing {
            assert!(run.accept_delivery(&log)?);
        }
        assert!(apply(&mut run, &log, &ScopedReviewGate).await?.is_empty());
        run = json_round_trip(&run);
        assert!(!run.accept_delivery(&log)?);
        assert!(!run.ready().contains(&log));

        let children = run.commit(decision)?;
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].stage, Stage::Body);
    }
    Ok(())
}

#[tokio::test]
async fn observed_withdrawals_invalidate_a_scoped_input_decision() -> Result<()> {
    let mut run = legacy_run(scoped_review()?, "scoped-withdrawal".into())?;
    let evidence = run.register_input("start", query())?;
    assert!(run.accept_delivery(&evidence)?);
    let Preparation::Work(work) = run.prepare(&evidence)? else {
        panic!("prepare evidence");
    };
    let decision = work.evaluate(&ScopedReviewGate).await?;

    let mut withdrawal = query();
    withdrawal.id = "scoped-withdrawal-1".into();
    withdrawal.kind = "withdrawal".into();
    let withdrawal = run.register_input("start", withdrawal)?;
    assert!(run.accept_delivery(&withdrawal)?);
    run = json_round_trip(&run);
    assert_eq!(run.commit(decision), Err(Error::Stale));
    assert!(apply(&mut run, &evidence, &ScopedReviewGate).await?.is_empty());
    assert!(apply(&mut run, &withdrawal, &ScopedReviewGate).await?.is_empty());
    assert!(run.ready().is_empty());
    Ok(())
}

#[tokio::test]
async fn accepting_a_withdrawal_invalidates_a_prepared_decision_across_storage_restore() -> Result<()> {
    let mut run = legacy_run(diamond(), "withdrawal".into())?;
    let evidence = run.register_input("start", query())?;
    assert!(run.accept_delivery(&evidence)?);
    let Preparation::Work(work) = run.prepare(&evidence)? else { panic!("evidence not yet decided") };
    let outdated = work.evaluate(&ReviewGate).await?;

    let mut withdrawal = query();
    withdrawal.id = "withdrawal-1".into();
    withdrawal.kind = "withdrawal".into();
    let withdrawal = run.register_input("start", withdrawal)?;
    assert!(run.accept_delivery(&withdrawal)?);
    run = json_round_trip(&run);
    assert!(!run.accept_delivery(&evidence)?);
    assert!(!run.accept_delivery(&withdrawal)?);
    assert_eq!(run.commit(outdated), Err(Error::Stale));
    assert!(apply(&mut run, &evidence, &ReviewGate).await?.is_empty());
    assert!(apply(&mut run, &withdrawal, &ReviewGate).await?.is_empty());
    assert!(run.ready().is_empty());
    Ok(())
}

struct ReadOnlyGate {
    continue_once: bool,
}

#[async_trait]
impl Executor for ReadOnlyGate {
    async fn input(&self, _: &Binding, snapshot: &Inbox) -> Result<Input> {
        let id = snapshot.pending.first().expect("one reusable item").id.clone();
        let first = "first".to_string();
        if !self.continue_once {
            // A varying key must not schedule another evaluation of the same data.
            return Ok(Input::Fire { key: snapshot.sequence.to_string(), take: vec![], read: vec![id], state: Value::Null });
        }
        if !snapshot.fired.contains(&first) {
            return Ok(Input::FireAndRecheck { key: first, take: vec![], read: vec![id], state: Value::Null });
        }
        Ok(Input::Fire { key: "second".into(), take: vec![], read: vec![id], state: Value::Null })
    }

    async fn body(&self, _: &Binding, _: &Activation, _: &[Message]) -> Result<Value> {
        Ok(Value::Null)
    }

    async fn output(&self, _: &Binding, _: &Activation, _: &Value) -> Result<Output> {
        Ok(Output::Emit(Vec::new()))
    }
}

#[tokio::test]
async fn read_only_rechecks_require_an_explicit_progress_decision() -> Result<()> {
    for continue_once in [false, true] {
        let mut run = legacy_run(diamond(), "read-only".into())?;
        let ingress = run.register_input("start", query())?;
        let executor = ReadOnlyGate { continue_once };
        let followups = apply(&mut run, &ingress, &executor).await?;
        if continue_once {
            let recheck = followups.iter().find(|event| event.stage == Stage::Input).expect("requested recheck");
            let second = apply(&mut run, recheck, &executor).await?;
            assert_eq!(second.len(), 1);
            assert_eq!(second[0].stage, Stage::Body);
            assert_eq!(run.ready().len(), 2);
        } else {
            assert_eq!(followups.len(), 1);
            assert_eq!(followups[0].stage, Stage::Body);
        }
    }
    Ok(())
}
