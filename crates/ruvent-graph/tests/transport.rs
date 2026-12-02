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
            let root_output = parent.node == "root" && parent.stage == Stage::Output;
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
