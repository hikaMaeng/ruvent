use async_trait::async_trait;
use ruvent::{Channel, Engine, EngineConfig, Hello, Kind, Methods};
use ruvent_client::link::Tcp;
use ruvent_client::producer::{Producer, ProducerConfig};
use ruvent_client::servers::Servers;
use ruvent_client::worker::{Retry, Service, Worker};
use ruvent_graph::transport::{RejectedPhase, Transport, WorkerSlotConfig};
use ruvent_graph::{Activation, Binding, Delivery, Error, Event, Executor, Inbox, Input, Message, Node, Output, Plan, Preparation, Run, Stage};
use ruvent_server::{serve, Credentials, ServerOptions};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::{sleep, timeout};

struct TestGraph;

#[async_trait]
impl Executor for TestGraph {
    async fn input(&self, _binding: &Binding, inbox: &Inbox) -> ruvent_graph::Result<Input> {
        let types = if inbox.node == "join" { &["left", "right"][..] } else { &["input"][..] };
        let chosen = types.iter().map(|kind| inbox.pending.iter().find(|item| item.kind == *kind)).collect::<Option<Vec<_>>>();
        let Some(chosen) = chosen else { return Ok(Input::Wait { state: Value::Null }) };
        Ok(Input::Fire {
            key: chosen.iter().map(|item| item.id.as_str()).collect::<Vec<_>>().join(","),
            take: chosen.into_iter().map(|item| item.id.clone()).collect(),
            read: vec![],
            state: Value::Null,
        })
    }

    async fn body(&self, _binding: &Binding, _context: &Activation, inputs: &[Message]) -> ruvent_graph::Result<Value> {
        Ok(json!(inputs.iter().map(|item| &item.value).collect::<Vec<_>>()))
    }

    async fn output(&self, _binding: &Binding, context: &Activation, result: &Value) -> ruvent_graph::Result<Output> {
        let delivery = |to: &str, kind: &str| Delivery { to: to.into(), kind: kind.into(), group: context.group.clone(), value: result.clone() };
        match context.node.as_str() {
            "root" => Ok(Output::Emit(vec![delivery("left", "input"), delivery("right", "input")])),
            "left" | "right" => Ok(Output::Emit(vec![delivery("join", &context.node)])),
            _ => Ok(Output::Stop(result.clone())),
        }
    }
}

fn plan() -> Plan {
    let binding = Binding { implementation: "fixture@1".into(), config: Value::Null };
    let node = |targets: &[&str]| Node { input: binding.clone(), body: binding.clone(), output: binding.clone(), targets: targets.iter().map(|name| (*name).into()).collect() };
    Plan {
        project: "fixture".into(),
        revision: "1".into(),
        entries: ["root".into()].into(),
        nodes: BTreeMap::from([("root".into(), node(&["left", "right"])), ("left".into(), node(&["join"])), ("right".into(), node(&["join"])), ("join".into(), node(&[]))]),
        max_activations: 4,
    }
}

fn start_run() -> (Run, Event) {
    let mut run = Run::new(plan(), "run".into()).unwrap();
    let root = run.register_input("root", Message { id: "ingress".into(), kind: "input".into(), group: "g".into(), value: json!("source#3") }).unwrap();
    (run, root)
}

#[test]
fn codec_checks_shape_and_preflights_the_whole_batch() {
    let transport = Transport::new(Channel::new()).unwrap().with_limits(2, 512).unwrap();
    let (_, root) = start_run();
    let first = transport.envelope(&root).unwrap();
    assert_eq!(first.kind, Kind::Claimable);
    assert_eq!(transport.decode(&first).unwrap(), root);
    assert_eq!(transport.envelope(&root).unwrap().id, first.id);
    let foreign_id = ruvent::EventId::new_v7();
    assert!(transport.decode(&first.clone().with_id(foreign_id)).is_err());
    let mut foreign_type = first.clone();
    foreign_type.event_type += 1;
    assert!(transport.decode(&foreign_type).is_err());
    let child = Event { id: foreign_id.to_string(), stage: Stage::Body, ..root.clone() };
    assert!(transport.validate_followups(&root, std::slice::from_ref(&child)).is_ok());
    assert!(transport.validate_followups(&root, &[child.clone(), child.clone()]).is_err());
    assert!(transport.validate_followups(&root, &[child.clone(), Event { run: "other".into(), ..child.clone() }]).is_err());
    assert!(transport.validate_followups(&root, &[Event { group: "g".repeat(512), ..child }]).is_err());
}

/// The SDK releases the already persisted parent, then replay supplies the
/// original fan-out without re-evaluating the output gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_complete_replays_the_committed_fan_out_and_joins_once() {
    let engine = Engine::volatile(EngineConfig::default()).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (shutdown, stopped) = oneshot::channel();
    let server = tokio::spawn(serve(listener, engine.clone(), Arc::new(Credentials::new([("fixture".into(), "fixture-token".into())])), ServerOptions::default(), async {
        let _ = stopped.await;
    }));
    let connector = Arc::new(Tcp::new("fixture-token"));
    let servers = Servers::new([address]);
    let producer = Producer::start(connector.clone(), &servers, ProducerConfig::default());
    let (run, root) = start_run();
    let run = Arc::new(Mutex::new(run));
    let transport = Transport::new(Channel::new()).unwrap();
    let output_runs = Arc::new(AtomicU32::new(0));
    let output_replays = Arc::new(AtomicU32::new(0));
    let metrics = (output_runs.clone(), output_replays.clone());
    let worker_run = run.clone();
    let worker_transport = transport.clone();
    let services = transport.services(WorkerSlotConfig::default(), move |parent| {
        let run = worker_run.clone();
        let transport = worker_transport.clone();
        let (runs, replays) = metrics.clone();
        async move {
            let root_output = parent.node == "root" && parent.stage == Stage::Output && parent.step == ruvent_graph::ExecutionStep::Result;
            let prep = run.lock().unwrap().prepare(&parent).map_err(retry)?;
            let work = match prep {
                Preparation::Replay(children) => {
                    if root_output {
                        replays.fetch_add(1, Ordering::Relaxed);
                    }
                    return Ok(children);
                }
                Preparation::Work(work) => work,
            };
            if root_output {
                runs.fetch_add(1, Ordering::Relaxed);
            }
            let decision = work.evaluate(&TestGraph).await.map_err(retry)?;
            {
                let mut stored = run.lock().unwrap();
                let mut transaction = stored.clone();
                let children = transaction.commit(decision).map_err(retry)?;
                transport.validate_followups(&parent, &children).map_err(|error| Retry::failed(Duration::from_millis(10)).because(error.to_string()))?;
                *stored = transaction;
                if !root_output {
                    return Ok(children);
                }
            }
            Err(Retry::later(Duration::from_millis(10)))
        }
    });
    let worker = services.into_iter().fold(Worker::builder(connector, &servers), |builder, service| builder.service(service)).start();
    timeout(Duration::from_secs(5), transport.send_committed(&producer, &root)).await.unwrap().unwrap();
    timeout(Duration::from_secs(10), async {
        let (monitor, _messages) = ruvent::connect(&engine, Hello::observer("fixture"), 16).await.unwrap();
        loop {
            let committed = run.lock().unwrap().result().cloned();
            let stats = monitor.stats().await.unwrap();
            if let Some(result) = committed {
                if stats.waiting + stats.claimed + stats.delayed == 0 {
                    assert_eq!(stats.counters.faults, 0);
                    assert_eq!(result, json!([[["source#3"]], [["source#3"]]]));
                    break;
                }
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(output_runs.load(Ordering::Relaxed), 1);
    assert_eq!(output_replays.load(Ordering::Relaxed), 1);
    assert!(worker.stats().released_later >= 1);
    worker.shutdown().await;
    drop(producer);
    shutdown.send(()).unwrap();
    server.await.unwrap().unwrap();
}

fn retry(error: Error) -> Retry {
    let delay = Duration::from_millis(10);
    if error == Error::Stale {
        return Retry::later(delay);
    }
    Retry::failed(delay).because(error.to_string())
}

#[tokio::test]
async fn invalid_batch_completes_into_a_claimable_dead_letter_without_partially_emitting() {
    use ruvent_client::link::Local;

    let engine = Engine::volatile(EngineConfig::default()).await;
    let connector = Arc::new(Local::new());
    connector.insert("fixture", engine.clone());
    let servers = Servers::new(["fixture"]);
    let producer = Producer::start(connector.clone(), &servers, ProducerConfig::default());
    let channel = Channel::new();
    let transport = Transport::new(channel).unwrap().with_limits(1, 512).unwrap();
    let (_, root) = start_run();
    let services = transport.services(WorkerSlotConfig::default(), |parent| async move {
        let left = Event { id: ruvent::EventId::new_v7().to_string(), stage: Stage::Body, ..parent.clone() };
        let right = Event { id: ruvent::EventId::new_v7().to_string(), stage: Stage::Body, ..parent };
        Ok(vec![left, right])
    });
    let worker = services.into_iter().fold(Worker::builder(connector.clone(), &servers), |builder, service| builder.service(service)).start();
    let original = transport.envelope(&root).unwrap();
    timeout(Duration::from_secs(3), transport.send_committed(&producer, &root)).await.unwrap().unwrap();
    let (monitor, _messages) = ruvent::connect(&engine, Hello::observer("fixture"), 16).await.unwrap();
    timeout(Duration::from_secs(3), async {
        loop {
            let stats = monitor.stats().await.unwrap();
            if stats.waiting == 1 && stats.claimed == 0 && stats.idle_lanes.iter().any(|lane| lane.event_type == transport.dead_letter_type()) {
                assert_eq!(stats.counters.faults, 0);
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(worker.stats().released_failed, 0);
    assert_eq!(worker.stats().runs, 1);

    let (sender, mut read) = tokio::sync::mpsc::channel(1);
    let dead_letter_type = transport.dead_letter_type();
    let inspector = Worker::builder(connector, &servers)
        .service(Service::new(channel).on(dead_letter_type, move |cx| {
            let sender = sender.clone();
            let transport = transport.clone();
            async move {
                sender.send(transport.decode_rejected(cx.event()).unwrap()).await.unwrap();
                Ok(())
            }
        }))
        .start();
    let entry = timeout(Duration::from_secs(3), read.recv()).await.unwrap().unwrap();
    assert_eq!(entry.parent_id, original.id.to_string());
    assert_eq!(entry.phase, RejectedPhase::FollowUps);
    assert_eq!(entry.reason, "graph completion exceeds the follow-up limit");
    inspector.shutdown().await;
    worker.shutdown().await;
}

struct OccupiedExecutors {
    body_started: tokio::sync::Notify,
    gate_started: tokio::sync::Notify,
    body_release: tokio::sync::Semaphore,
    gate_release: tokio::sync::Semaphore,
}

#[async_trait]
impl Executor for OccupiedExecutors {
    async fn input(&self, binding: &Binding, inbox: &Inbox) -> ruvent_graph::Result<Input> {
        assert_eq!(std::thread::current().name(), Some("ruvent-graph-executor"));
        TestGraph.input(binding, inbox).await
    }

    async fn body(&self, _: &Binding, context: &Activation, inputs: &[Message]) -> ruvent_graph::Result<Value> {
        assert_eq!(std::thread::current().name(), Some("ruvent-graph-executor"));
        if context.node == "join" {
            assert_eq!(inputs.len(), 2);
            assert!(inputs.iter().all(|message| message.value == "slow-gate"));
        }
        if context.run == "slow-body" {
            self.body_started.notify_one();
            self.body_release.acquire().await.unwrap().forget();
        }
        Ok(json!(context.run))
    }

    async fn output(&self, _: &Binding, _: &Activation, result: &Value) -> ruvent_graph::Result<Output> {
        assert_eq!(std::thread::current().name(), Some("ruvent-graph-executor"));
        Ok(Output::Stop(result.clone()))
    }

    async fn output_with_inputs(&self, binding: &Binding, context: &Activation, inputs: &[Message], result: &Value) -> ruvent_graph::Result<Output> {
        if context.run == "slow-gate" && context.node == "root" {
            assert_eq!(std::thread::current().name(), Some("ruvent-graph-executor"));
            assert_eq!(inputs[0].value, "slow-gate");
            assert_eq!(result, "slow-gate");
            if binding.implementation == "left" {
                self.gate_started.notify_one();
                self.gate_release.acquire().await.unwrap().forget();
            }
            return Ok(Output::Emit(vec![Delivery { to: "join".into(), kind: binding.implementation.clone(), group: context.group.clone(), value: result.clone() }]));
        }
        self.output(binding, context, result).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tcp_transition_slots_clear_while_body_and_gate_executors_are_occupied() {
    use ruvent_graph::ExecutionStep;

    let engine = Engine::volatile(EngineConfig::default()).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (shutdown, stopped) = oneshot::channel();
    let server = tokio::spawn(serve(listener, engine.clone(), Arc::new(Credentials::new([("fixture".into(), "fixture-token".into())])), ServerOptions::default(), async {
        let _ = stopped.await;
    }));
    let connector = Arc::new(Tcp::new("fixture-token"));
    let servers = Servers::new([address]);
    let producer = Producer::start(connector.clone(), &servers, ProducerConfig::default());
    let transport = Transport::new(Channel::new()).unwrap();
    let executor = Arc::new(OccupiedExecutors {
        body_started: tokio::sync::Notify::new(),
        gate_started: tokio::sync::Notify::new(),
        body_release: tokio::sync::Semaphore::new(0),
        gate_release: tokio::sync::Semaphore::new(0),
    });
    let mut starts = BTreeMap::new();
    let mut runs = BTreeMap::new();
    for id in ["slow-gate", "slow-body", "probe"] {
        let mut execution_plan = plan();
        if id == "slow-gate" {
            let root = execution_plan.nodes.get_mut("root").unwrap();
            let handlers = ["left", "right"].map(|name| (name.into(), Binding { implementation: name.into(), config: Value::Null }));
            root.output = root.output.clone().with_gate_plan(ruvent_graph::GatePlan { handlers: handlers.into(), effects: BTreeMap::new() }).unwrap();
            root.targets = ["join".into()].into();
        }
        let mut run = Run::new(execution_plan, id.into()).unwrap();
        let event = run.register_input("root", Message { id: "start".into(), kind: "input".into(), group: "g".into(), value: json!(id) }).unwrap();
        starts.insert(id, event);
        runs.insert(id.to_owned(), run);
    }
    let runs = Arc::new(Mutex::new(runs));
    let work_runs = runs.clone();
    let driver = executor.clone();
    let services = transport.services(WorkerSlotConfig { input: 1, body: 1, output: 1, ..Default::default() }, move |event| {
        let runs = work_runs.clone();
        let driver = driver.clone();
        async move {
            let preparation = {
                let mut runs = runs.lock().unwrap();
                let run = runs.get_mut(&event.run).unwrap();
                run.accept_delivery(&event).map_err(retry)?;
                run.prepare(&event).map_err(retry)?
            };
            match preparation {
                Preparation::Replay(children) => Ok(children),
                Preparation::Work(work) => {
                    let decision = work.evaluate(&*driver).await.map_err(retry)?;
                    runs.lock().unwrap().get_mut(&event.run).unwrap().commit(decision).map_err(retry)
                }
            }
        }
    });
    let worker = services.into_iter().fold(Worker::builder(connector, &servers), |builder, service| builder.service(service)).start();
    let (monitor, _messages) = ruvent::connect(&engine, Hello::observer("fixture"), 16).await.unwrap();
    transport.send_committed(&producer, &starts["slow-gate"]).await.unwrap();
    timeout(Duration::from_secs(5), executor.gate_started.notified()).await.unwrap();
    transport.send_committed(&producer, &starts["slow-body"]).await.unwrap();
    timeout(Duration::from_secs(5), executor.body_started.notified()).await.unwrap();
    transport.send_committed(&producer, &starts["probe"]).await.unwrap();

    timeout(Duration::from_secs(5), async {
        loop {
            let stats = monitor.stats().await.unwrap();
            let queued = runs.lock().unwrap()["probe"].ready();
            if queued.len() == 1
                && queued[0].stage == Stage::Body
                && queued[0].step == ExecutionStep::Execute
                && stats.claimed == 2
                && stats.waiting >= 1
                && stats.types.iter().any(|kind| kind.event_type == 0x6705 && kind.waiting == 1)
            {
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    executor.body_release.add_permits(1);
    timeout(Duration::from_secs(5), async {
        loop {
            let stats = monitor.stats().await.unwrap();
            let queued = runs.lock().unwrap()["probe"].ready();
            if queued.len() == 1
                && queued[0].stage == Stage::Output
                && queued[0].step == ExecutionStep::Execute
                && stats.claimed == 1
                && stats.types.iter().any(|kind| kind.event_type == 0x6706 && kind.waiting > 0)
            {
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    executor.gate_release.add_permits(1);
    timeout(Duration::from_secs(5), async {
        loop {
            let stats = monitor.stats().await.unwrap();
            if stats.waiting + stats.claimed + stats.delayed == 0 {
                let finished = runs.lock().unwrap();
                assert_eq!(finished["probe"].result(), Some(&json!("probe")));
                assert_eq!(finished["slow-body"].result(), Some(&json!("slow-body")));
                assert_eq!(finished["slow-gate"].result(), Some(&json!("slow-gate")));
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    worker.shutdown().await;
    drop(producer);
    shutdown.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn stale_input_results_restart_execution_without_accepting_the_input_twice() {
    use ruvent_graph::ExecutionStep;

    let mut run = Run::new(plan(), "race".into()).unwrap();
    let message = |id: &str| Message { id: id.into(), kind: "input".into(), group: "g".into(), value: json!(id) };
    let first = run.register_input("root", message("first")).unwrap();
    let execute = commit_one(&mut run, &first).await.remove(0);
    assert_eq!(execute.step, ExecutionStep::Execute);
    let result = commit_one(&mut run, &execute).await.remove(0);
    assert_eq!(result.step, ExecutionStep::Result);
    let mut run: Run = serde_json::from_value(serde_json::to_value(&run).unwrap()).unwrap();
    assert_eq!(run.snapshot_version(), 4);
    assert_eq!(commit_one(&mut run, &execute).await, std::slice::from_ref(&result));

    let second = run.register_input("root", message("second")).unwrap();
    assert!(run.accept_delivery(&second).unwrap());
    let reevaluate = commit_one(&mut run, &result).await.remove(0);
    assert_eq!(reevaluate.step, ExecutionStep::Execute);
    assert_ne!(reevaluate.id, execute.id);
    assert_eq!(commit_one(&mut run, &result).await, std::slice::from_ref(&reevaluate));

    let refreshed = commit_one(&mut run, &reevaluate).await.remove(0);
    let body = commit_one(&mut run, &refreshed).await.remove(0);
    assert_eq!(body.stage, Stage::Body);
    assert_eq!(body.step, ExecutionStep::Transition);
    let body_execute = commit_one(&mut run, &body).await.remove(0);
    let result = commit_one(&mut run, &body_execute).await.remove(0);
    assert_eq!(run.completed_bodies("fixture@1").collect::<Vec<_>>(), [&json!(["first"])]);
    let output = commit_one(&mut run, &result).await.remove(0);
    assert_eq!(output.stage, Stage::Output);
    assert_eq!(run.completed_bodies("fixture@1").count(), 1);
    let second_execution = commit_one(&mut run, &second).await.remove(0);
    let second_result = commit_one(&mut run, &second_execution).await.remove(0);
    assert_eq!(commit_one(&mut run, &second_result).await[0].stage, Stage::Body);
    assert_eq!(run.deliveries_to("root", "input").count(), 2);
}

async fn commit_one(run: &mut Run, event: &Event) -> Vec<Event> {
    match run.prepare(event).unwrap() {
        Preparation::Replay(events) => events,
        Preparation::Work(work) => run.commit(work.evaluate(&TestGraph).await.unwrap()).unwrap(),
    }
}
