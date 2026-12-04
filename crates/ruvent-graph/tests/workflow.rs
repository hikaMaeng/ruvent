use async_trait::async_trait;
use ruvent_graph::{
    Action, Activation, Binding, Delivery, EffectContext, Endpoint, Error, Event, EventKind, Execution, Executor, GatePlan, Inbox, Input, InputPolicy, Message, Node, Output, Plan, Preparation,
    RejectionReason, Result, Run, Stage,
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

fn binding(name: &str) -> Binding {
    Binding { implementation: name.into(), config: Value::Null }
}

fn input(required: &[(&str, usize)], max_pending: usize, wait_ms: Option<u64>) -> Binding {
    Binding::all_of(InputPolicy { required: required.iter().map(|(kind, count)| ((*kind).into(), *count)).collect(), max_pending: Some(max_pending), wait_ms }).unwrap()
}

fn node(input: Binding, body: Binding, output: Binding, targets: &[&str]) -> Node {
    Node { input, body, output, targets: targets.iter().map(|node| (*node).into()).collect() }
}

fn run(nodes: &[(&str, Node)], entries: &[&str]) -> Run {
    let plan = Plan {
        project: "test".into(),
        revision: "workflow-v2".into(),
        max_activations: 30,
        nodes: nodes.iter().map(|(name, node)| ((*name).into(), node.clone())).collect(),
        entries: entries.iter().map(|name| (*name).into()).collect(),
    };
    let mut snapshot = serde_json::to_value(Run::new(plan, "run".into()).unwrap()).unwrap();
    let fields = snapshot.as_object_mut().unwrap();
    fields.remove("split_execution");
    fields.remove("result_references");
    serde_json::from_value(snapshot).unwrap()
}

fn message(id: &str, kind: &str) -> Message {
    Message { id: id.into(), kind: kind.into(), group: "request".into(), value: json!(kind) }
}

fn delivery(to: &str, kind: &str) -> Delivery {
    Delivery { to: to.into(), kind: kind.into(), group: "request".into(), value: json!(kind) }
}

fn restored(run: &Run) -> Run {
    serde_json::from_value(serde_json::to_value(run).unwrap()).unwrap()
}

#[derive(Default)]
struct Fixture {
    effects: Mutex<Vec<(String, String)>>,
}

#[async_trait]
impl Executor for Fixture {
    async fn input(&self, _: &Binding, inbox: &Inbox) -> Result<Input> {
        let take: Vec<_> = inbox.pending.iter().map(|message| message.id.clone()).collect();
        Ok(Input::Fire { key: take.join(","), take, read: Vec::new(), state: Value::Null })
    }

    async fn body(&self, _: &Binding, _: &Activation, inputs: &[Message]) -> Result<Value> {
        Ok(json!(inputs.iter().map(|message| &message.value).collect::<Vec<_>>()))
    }

    async fn output(&self, _: &Binding, _: &Activation, result: &Value) -> Result<Output> {
        Ok(Output::Stop(result.clone()))
    }

    async fn output_with_inputs(&self, binding: &Binding, context: &Activation, inputs: &[Message], result: &Value) -> Result<Output> {
        match binding.implementation.as_str() {
            "send" => Ok(Output::Actions(vec![Action::TryDeliver { delivery: delivery("join", "a") }, Action::from(delivery("join", "b"))])),
            "gate-one" => {
                assert_eq!(inputs[0].value, "query");
                assert_eq!(result, &json!(["query"]));
                Ok(Output::Actions(vec![Action::Effect { name: "web".into(), value: result.clone() }, Action::from(delivery("finish", "complete"))]))
            }
            "gate-two" => {
                assert_eq!(inputs[0].value, "query");
                Ok(Output::Actions(vec![Action::Effect { name: "log".into(), value: result.clone() }]))
            }
            _ => self.output(binding, context, result).await,
        }
    }

    async fn effect(&self, binding: &Binding, context: &EffectContext, _: &Value) -> Result<()> {
        let mut effects = self.effects.lock().unwrap();
        let succeeded_on_retry = effects.iter().any(|(_, id)| id == &context.id);
        effects.push((binding.implementation.clone(), context.id.clone()));
        if binding.implementation == "web" && !succeeded_on_retry {
            return Err(Error::Retryable("first delivery failed".into()));
        }
        Ok(())
    }
}

async fn apply_at(run: &mut Run, event: &Event, executor: &Fixture, at: u64) -> Result<Vec<Event>> {
    match run.prepare_at(event, at)? {
        Preparation::Replay(items) => Ok(items),
        Preparation::Work(work) => run.commit_at(work.evaluate(executor).await?, at),
    }
}

async fn advance(run: &mut Run, event: &Event, executor: &Fixture) -> Vec<Event> {
    apply_at(run, event, executor, 1_000).await.unwrap()
}

#[tokio::test]
async fn complete_input_does_not_register_a_deadline() {
    let mut run = run(&[("ready", node(input(&[("a", 1)], 1, Some(100)), binding("body"), binding("stop"), &[]))], &["ready"]);
    let event = run.register_input("ready", message("only", "a")).unwrap();
    let children = advance(&mut run, &event, &Fixture::default()).await;
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].stage, Stage::Body);
}

#[tokio::test]
async fn independently_registered_inputs_reserve_slots_and_share_one_deadline() {
    let mut run = run(&[("join", node(input(&[("a", 1), ("b", 1), ("c", 1)], 3, Some(100)), binding("body"), binding("stop"), &[]))], &["join"]);
    assert_eq!(run.snapshot_version(), 2);
    let executor = Fixture::default();
    let first = run.register_input("join", message("a1", "a")).unwrap();
    assert_eq!(run.register_input("join", message("a1", "a")).unwrap(), first);
    assert_eq!(run.register_input("join", message("a2", "a")), Err(Error::Capacity));
    assert!(run.accept_delivery(&first).unwrap());
    let started = advance(&mut run, &first, &executor).await;
    let deadline = &started[0];
    assert_eq!(deadline.kind, EventKind::Deadline);
    assert_eq!(deadline.not_before_ms, Some(1_100));
    assert!(advance(&mut run, &started[1], &executor).await.is_empty());
    assert_eq!(run.deliveries_to("join", "a").count(), 1);
    let mut run = restored(&run);
    let c = run.register_input("join", message("c1", "c")).unwrap();
    assert!(advance(&mut run, &c, &executor).await.is_empty());
    assert_eq!(apply_at(&mut run, deadline, &executor, 1_099).await, Err(Error::NotDue(1)));
    let b = run.register_input("join", message("b1", "b")).unwrap();
    let body = apply_at(&mut run, &b, &executor, 1_099).await.unwrap().remove(0);
    assert_eq!(body.stage, Stage::Body);
    assert!(apply_at(&mut run, deadline, &executor, 1_100).await.unwrap().is_empty());
    assert!(!run.input_expired("join", "request"));
    assert!(advance(&mut run, &b, &executor).await.contains(&body));
    let output = advance(&mut run, &body, &executor).await.remove(0);
    advance(&mut run, &output, &executor).await;
    assert_eq!(run.result(), Some(&json!(["a", "b", "c"])));
}

#[tokio::test]
async fn required_delivery_precedes_optional_overflow_in_the_same_batch() {
    let mut run = run(
        &[("send", node(input(&[("query", 1)], 1, None), binding("body"), binding("send"), &["join"])), ("join", node(input(&[("a", 1), ("b", 1)], 2, None), binding("body"), binding("stop"), &[]))],
        &["join", "send"],
    );
    let executor = Fixture::default();
    let a = run.register_input("join", message("a1", "a")).unwrap();
    assert!(advance(&mut run, &a, &executor).await.is_empty());
    let trigger = run.register_input("send", message("trigger", "query")).unwrap();
    let body = advance(&mut run, &trigger, &executor).await.remove(0);
    let output = advance(&mut run, &body, &executor).await.remove(0);
    let batch = advance(&mut run, &output, &executor).await;
    assert_eq!(batch.len(), 1);
    assert_eq!(run.rejected_optional(&output.id)[0].reason, RejectionReason::Capacity);
    assert_eq!(run.deliveries_to("join", "a").count(), 1);
    assert_eq!(run.deliveries_to("join", "b").count(), 1);
    assert_eq!(advance(&mut run, &batch[0], &executor).await[0].stage, Stage::Body);
}

#[tokio::test]
async fn normal_stop_drains_committed_effects_and_previously_registered_gates() {
    let output = binding("pipeline")
        .with_gate_plan(GatePlan {
            handlers: BTreeMap::from([("one".into(), binding("gate-one")), ("two".into(), binding("gate-two"))]),
            effects: BTreeMap::from([("web".into(), binding("web")), ("log".into(), binding("log"))]),
        })
        .unwrap();
    let mut run = run(
        &[("start", node(input(&[("query", 1)], 1, None), binding("body"), output, &["finish"])), ("finish", node(input(&[("complete", 1)], 1, None), binding("body"), binding("stop"), &[]))],
        &["start"],
    );
    let executor = Fixture::default();
    let seed = run.register_input("start", message("root", "query")).unwrap();
    let body = advance(&mut run, &seed, &executor).await.remove(0);
    let gates = advance(&mut run, &body, &executor).await;
    assert_ne!(gates[0].id, gates[1].id);
    let first = advance(&mut run, &gates[0], &executor).await;
    let web = &first[0];
    assert_eq!(web.kind, EventKind::Effect);
    assert!(matches!(apply_at(&mut run, web, &executor, 1_000).await, Err(Error::Retryable(_))));
    let finish = advance(&mut run, &first[1], &executor).await.remove(0);
    let stop = advance(&mut run, &finish, &executor).await.remove(0);
    advance(&mut run, &stop, &executor).await;
    assert_eq!(run.result(), Some(&json!(["complete"])));
    let mut run = restored(&run);
    assert!(run.drains_finalizers());
    assert_eq!(advance(&mut run, &gates[0], &executor).await, vec![web.clone()]);
    let log = advance(&mut run, &gates[1], &executor).await.remove(0);
    assert!(run.ready().contains(&log));
    assert!(run.fail_finalizer(&log, "permanent log failure".into()).unwrap());
    assert_eq!(run.recorded_failure(&log.id), Some("permanent log failure"));
    advance(&mut run, web, &executor).await;
    assert_eq!(executor.effects.lock().unwrap().as_slice(), [("web".into(), web.id.clone()), ("web".into(), web.id.clone())]);
    assert!(!run.drains_finalizers());
    assert!(run.ready().is_empty());
    assert_eq!(run.result(), Some(&json!(["complete"])));
}

async fn http_request(listener: &TcpListener) -> (BufReader<tokio::net::TcpStream>, String, Value) {
    let (stream, _) = listener.accept().await.unwrap();
    let mut stream = BufReader::new(stream);
    let mut len = 0;
    let mut key = String::new();
    loop {
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        if line.is_empty() || line == "\r\n" {
            break;
        }
        let line = line.to_ascii_lowercase();
        if let Some(value) = line.strip_prefix("content-length: ") {
            len = value.trim().parse::<usize>().unwrap();
        }
        if let Some(value) = line.strip_prefix("idempotency-key: ") {
            key = value.trim().into();
        }
    }
    let mut bytes = vec![0; len];
    stream.read_exact(&mut bytes).await.unwrap();
    (stream, key, serde_json::from_slice(&bytes).unwrap())
}

async fn http_response(stream: &mut BufReader<tokio::net::TcpStream>, status: &str, body: &str) {
    let response = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
    stream.get_mut().write_all(response.as_bytes()).await.unwrap();
}

async fn execute_body(endpoint: Endpoint) -> Value {
    let external = binding("external").with_execution(Execution { endpoint, timeout_ms: 5_000, max_payload_bytes: 4_096 }).unwrap();
    let mut run = run(&[("start", node(input(&[("query", 1)], 1, None), external, binding("stop"), &[]))], &["start"]);
    let driver = Fixture::default();
    let seed = run.register_input("start", message("seed", "query")).unwrap();
    let body = advance(&mut run, &seed, &driver).await.remove(0);
    let output = advance(&mut run, &body, &driver).await.remove(0);
    advance(&mut run, &output, &driver).await;
    run.result().unwrap().clone()
}

#[tokio::test]
async fn tcp_http_and_process_use_the_same_json_input_contract() {
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp_address = tcp.local_addr().unwrap().to_string();
    let tcp_peer = tokio::spawn(async move {
        let (mut stream, _) = tcp.accept().await.unwrap();
        let len = stream.read_u32().await.unwrap() as usize;
        let mut bytes = vec![0; len];
        stream.read_exact(&mut bytes).await.unwrap();
        let request: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(request["role"], "body");
        let response = serde_json::to_vec(&request["data"]["inputs"][0]["value"]).unwrap();
        stream.write_u32(response.len() as u32).await.unwrap();
        stream.write_all(&response).await.unwrap();
    });
    assert_eq!(execute_body(Endpoint::Tcp { address: tcp_address }).await, json!("query"));
    tcp_peer.await.unwrap();

    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_url = format!("http://{}/execute", http.local_addr().unwrap());
    let http_peer = tokio::spawn(async move {
        let (mut stream, key, request) = http_request(&http).await;
        assert_eq!(request["event"]["id"], key);
        assert_eq!(request["data"]["inputs"][0]["value"], "query");
        http_response(&mut stream, "200 OK", "\"query\"").await;
    });
    assert_eq!(execute_body(Endpoint::Http { url: http_url }).await, json!("query"));
    http_peer.await.unwrap();

    let programs = [
        ("python", vec!["-c", "import json,sys; print(json.dumps(json.load(sys.stdin)['data']['inputs'][0]['value']))"]),
        ("node", vec!["-e", "const r=JSON.parse(require('fs').readFileSync(0,'utf8')); console.log(JSON.stringify(r.data.inputs[0].value));"]),
    ];
    for (program, args) in programs {
        if tokio::process::Command::new(program).arg("--version").output().await.is_ok_and(|output| output.status.success()) {
            assert_eq!(execute_body(Endpoint::Process { program: program.into(), args: args.into_iter().map(str::to_owned).collect() }).await, json!("query"));
        }
    }
}

#[tokio::test]
async fn ledger_delays_input_expiry_without_holding_a_worker_slot() {
    use ruvent::{Channel, Engine, EngineConfig, Hello, Methods};
    use ruvent_client::{
        link::Tcp,
        producer::{Producer, ProducerConfig},
        servers::Servers,
        worker::{Retry, Worker},
    };
    use ruvent_graph::transport::{Transport, WorkerSlotConfig};
    use ruvent_server::{serve, Credentials, ServerOptions};
    use tokio::sync::oneshot;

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
    let state = Arc::new(Mutex::new(run(&[("join", node(input(&[("a", 1), ("b", 1)], 2, Some(500)), binding("body"), binding("stop"), &[]))], &["join"])));
    let entry = state.lock().unwrap().register_input("join", message("a", "a")).unwrap();
    let transport = Transport::new(Channel::new()).unwrap();
    let state_for_worker = state.clone();
    let services = transport.services(WorkerSlotConfig::default(), move |event| {
        let state = state_for_worker.clone();
        async move {
            let retry = |error: Error| match error {
                Error::NotDue(ms) => Retry::later(Duration::from_millis(ms)),
                _ => Retry::failed(Duration::from_millis(10)).because(error.to_string()),
            };
            let prep = {
                let mut run = state.lock().unwrap();
                run.accept_delivery(&event).map_err(retry)?;
                run.prepare(&event).map_err(retry)?
            };
            match prep {
                Preparation::Replay(next) => Ok(next),
                Preparation::Work(work) => {
                    let decision = work.evaluate(&Fixture::default()).await.map_err(retry)?;
                    state.lock().unwrap().commit(decision).map_err(retry)
                }
            }
        }
    });
    let worker = services.into_iter().fold(Worker::builder(connector, &servers), |builder, service| builder.service(service)).start();
    let (monitor, _) = ruvent::connect(&engine, Hello::observer("fixture"), 16).await.unwrap();
    transport.send_committed(&producer, &entry).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let stats = monitor.stats().await.unwrap();
            if stats.delayed == 1 && stats.claimed == 0 && stats.waiting == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        loop {
            if state.lock().unwrap().input_expired("join", "request") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(state.lock().unwrap().register_input("join", message("b", "b")), Err(Error::InputExpired));
    worker.shutdown().await;
    drop(producer);
    shutdown.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn external_gate_receives_original_inputs_and_body_result() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let peer = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let size = stream.read_u32().await.unwrap();
        let mut bytes = vec![0; size as usize];
        stream.read_exact(&mut bytes).await.unwrap();
        let request: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(request["role"], "output");
        assert_eq!(request["data"]["inputs"][0]["value"], "query");
        assert_eq!(request["data"]["result"], json!(["query"]));
        let response = br#"{"decision":"stop","value":"external"}"#;
        stream.write_u32(response.len() as u32).await.unwrap();
        stream.write_all(response).await.unwrap();
    });
    let gate = binding("remote").with_execution(Execution { endpoint: Endpoint::Tcp { address }, timeout_ms: 5_000, max_payload_bytes: 4_096 }).unwrap();
    let mut run = run(&[("entry", node(input(&[("query", 1)], 1, None), binding("body"), gate, &[]))], &["entry"]);
    let driver = Fixture::default();
    let entry = run.register_input("entry", message("a", "query")).unwrap();
    let body = advance(&mut run, &entry, &driver).await.remove(0);
    let gate = advance(&mut run, &body, &driver).await.remove(0);
    advance(&mut run, &gate, &driver).await;
    peer.await.unwrap();
    assert_eq!(run.result(), Some(&json!("external")));
}

#[tokio::test]
async fn external_timeouts_do_not_commit_a_body_result() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let peer = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let size = stream.read_u32().await.unwrap();
        let mut bytes = vec![0; size as usize];
        stream.read_exact(&mut bytes).await.unwrap();
        assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
    });
    let body = binding("remote").with_execution(Execution { endpoint: Endpoint::Tcp { address }, timeout_ms: 50, max_payload_bytes: 4_096 }).unwrap();
    let mut run = run(&[("entry", node(input(&[("query", 1)], 1, None), body, binding("stop"), &[]))], &["entry"]);
    let driver = Fixture::default();
    let entry = run.register_input("entry", message("a", "query")).unwrap();
    let body = advance(&mut run, &entry, &driver).await.remove(0);
    assert!(matches!(apply_at(&mut run, &body, &driver, 1_000).await, Err(Error::Retryable(_))));
    assert_eq!(run.ready(), vec![body]);
    assert!(run.result().is_none());
    tokio::time::timeout(Duration::from_secs(2), peer).await.unwrap().unwrap();
}

#[tokio::test]
async fn failed_http_effect_reuses_its_id_and_keeps_the_successful_sibling() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/effect", listener.local_addr().unwrap());
    let peer = tokio::spawn(async move {
        let (mut stream, key, first) = http_request(&listener).await;
        assert_eq!(first["role"], "effect");
        assert_eq!(first["event"]["id"], key);
        http_response(&mut stream, "503 Service Unavailable", "null").await;
        let (mut stream, retry_key, second) = http_request(&listener).await;
        assert_eq!(retry_key, key);
        assert_eq!(second, first);
        http_response(&mut stream, "200 OK", "null").await;
    });
    let web = binding("remote").with_execution(Execution { endpoint: Endpoint::Http { url }, timeout_ms: 5_000, max_payload_bytes: 4_096 }).unwrap();
    let output = binding("pipeline")
        .with_gate_plan(GatePlan {
            handlers: BTreeMap::from([("one".into(), binding("gate-one")), ("two".into(), binding("gate-two"))]),
            effects: BTreeMap::from([("web".into(), web), ("log".into(), binding("log"))]),
        })
        .unwrap();
    let mut run = run(
        &[("start", node(input(&[("query", 1)], 1, None), binding("body"), output, &["finish"])), ("finish", node(input(&[("complete", 1)], 1, None), binding("body"), binding("stop"), &[]))],
        &["start"],
    );
    let executor = Fixture::default();
    let seed = run.register_input("start", message("root", "query")).unwrap();
    let body = advance(&mut run, &seed, &executor).await.remove(0);
    let gates = advance(&mut run, &body, &executor).await;
    let first = advance(&mut run, &gates[0], &executor).await;
    let log = advance(&mut run, &gates[1], &executor).await.remove(0);
    advance(&mut run, &log, &executor).await;
    assert!(matches!(apply_at(&mut run, &first[0], &executor, 1_000).await, Err(Error::Retryable(_))));
    let finish_body = advance(&mut run, &first[1], &executor).await.remove(0);
    let stop = advance(&mut run, &finish_body, &executor).await.remove(0);
    advance(&mut run, &stop, &executor).await;
    let mut run = restored(&run);
    assert_eq!(run.ready(), vec![first[0].clone()]);
    advance(&mut run, &first[0], &executor).await;
    peer.await.unwrap();
    assert!(run.ready().is_empty());
    assert_eq!(executor.effects.lock().unwrap().as_slice(), [("log".into(), log.id)]);
}

#[tokio::test]
async fn phased_finalizers_remain_recoverable_after_stop() {
    use ruvent_graph::ExecutionStep;

    let output = binding("pipeline")
        .with_gate_plan(GatePlan {
            handlers: BTreeMap::from([("one".into(), binding("gate-one")), ("two".into(), binding("gate-two"))]),
            effects: BTreeMap::from([("web".into(), binding("web")), ("log".into(), binding("log"))]),
        })
        .unwrap();
    let fixture = run(
        &[("start", node(input(&[("query", 1)], 1, None), binding("body"), output, &["finish"])), ("finish", node(input(&[("complete", 1)], 1, None), binding("body"), binding("stop"), &[]))],
        &["start"],
    );
    let mut run = Run::new(fixture.plan().clone(), "v3".into()).unwrap();
    let executor = Fixture::default();

    let query = run.register_input("start", message("root", "query")).unwrap();
    let body = advance(&mut run, &query, &executor).await.remove(0);
    let gates = run_execution_phases(&mut run, &body, &executor).await;
    let children = run_execution_phases(&mut run, &gates[0], &executor).await;
    let body = advance(&mut run, &children[1], &executor).await.remove(0);
    let finish = run_execution_phases(&mut run, &body, &executor).await.remove(0);
    assert!(run_execution_phases(&mut run, &finish, &executor).await.is_empty());
    let mut run = restored(&run);
    assert!(run.drains_finalizers());

    let log = run_execution_phases(&mut run, &gates[1], &executor).await.remove(0);
    let failed = advance(&mut run, &log, &executor).await.remove(0);
    assert_eq!(failed.step, ExecutionStep::Execute);
    assert!(run.fail_finalizer(&failed, "log rejected".into()).unwrap());
    assert_eq!(run.recorded_failure(&log.id), Some("log rejected"));

    let web = advance(&mut run, &children[0], &executor).await.remove(0);
    assert!(matches!(apply_at(&mut run, &web, &executor, 1_000).await, Err(Error::Retryable(_))));
    let result = advance(&mut run, &web, &executor).await.remove(0);
    assert_eq!(result.step, ExecutionStep::Result);
    assert!(advance(&mut run, &result, &executor).await.is_empty());
    assert!(!run.drains_finalizers());
    assert!(run.ready().is_empty());
    assert_eq!(run.result(), Some(&json!(["complete"])));
}

async fn run_execution_phases(run: &mut Run, event: &Event, executor: &Fixture) -> Vec<Event> {
    use ruvent_graph::ExecutionStep;

    let work = advance(run, event, executor).await.remove(0);
    assert_eq!(work.step, ExecutionStep::Execute);
    let result = advance(run, &work, executor).await.remove(0);
    assert_eq!(result.step, ExecutionStep::Result);
    advance(run, &result, executor).await
}

struct FanoutBody {
    called: std::sync::atomic::AtomicUsize,
    result: Value,
}

#[async_trait]
impl Executor for FanoutBody {
    async fn input(&self, _: &Binding, _: &Inbox) -> Result<Input> {
        unreachable!("this fixture uses the built-in input gate")
    }

    async fn body(&self, _: &Binding, context: &Activation, inputs: &[Message]) -> Result<Value> {
        if context.node == "source" {
            assert_eq!(inputs[0].value, "query");
            Ok(self.result.clone())
        } else {
            assert!(inputs.iter().all(|item| item.value == json!(true)));
            Ok(json!(inputs.len()))
        }
    }

    async fn output(&self, _: &Binding, _: &Activation, result: &Value) -> Result<Output> {
        Ok(Output::Stop(result.clone()))
    }

    async fn output_with_inputs(&self, binding: &Binding, context: &Activation, inputs: &[Message], result: &Value) -> Result<Output> {
        if context.node == "join" {
            return self.output(binding, context, result).await;
        }
        assert_eq!(inputs[0].value, "query");
        assert_eq!(result, &self.result);
        self.called.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(Output::Actions(vec![Action::from(Delivery { to: "join".into(), kind: binding.implementation.clone(), group: context.group.clone(), value: json!(true) })]))
    }
}

#[tokio::test]
async fn shared_body_result_survives_gate_fanout_restore_and_downstream_join() {
    for configured_gates in [0, 1, 8, 32] {
        let gate_count = configured_gates.max(1);
        let kinds: Vec<_> = (0..gate_count).map(|index| format!("gate-{index}")).collect();
        let mut gate = binding("gate-0");
        if configured_gates != 0 {
            gate = gate.with_gate_plan(GatePlan { handlers: kinds.iter().map(|name| (name.clone(), binding(name))).collect(), effects: BTreeMap::new() }).unwrap();
        }
        let join = Binding::all_of(InputPolicy { required: kinds.into_iter().map(|name| (name, 1)).collect(), ..Default::default() }).unwrap();
        let fixture = run(&[("source", node(input(&[("query", 1)], 1, None), binding("body"), gate, &["join"])), ("join", node(join, binding("body"), binding("stop"), &[]))], &["source"]);
        let mut run = Run::new(fixture.plan().clone(), format!("fanout-{configured_gates}")).unwrap();
        let driver = FanoutBody { called: Default::default(), result: json!(format!("SHARED_BODY_PAYLOAD:{}", "x".repeat(4096))) };
        run.register_input("source", message("root", "query")).unwrap();
        for _ in 0..512 {
            let Some(event) = run.ready().pop() else { break };
            let Preparation::Work(work) = run.prepare(&event).unwrap() else { panic!("ready event was already completed") };
            run.commit(work.evaluate(&driver).await.unwrap()).unwrap();
            let snapshot = serde_json::to_value(&run).unwrap();
            if let Some(body_result) = Run::snapshot_body_result(&snapshot, "source") {
                assert_eq!(body_result, &driver.result);
                assert_eq!(snapshot.to_string().matches("SHARED_BODY_PAYLOAD:").count(), 1);
            }
            run = serde_json::from_value(snapshot).unwrap();
            assert_eq!(run.snapshot_version(), 4);
        }
        assert_eq!(run.result(), Some(&json!(gate_count)));
        assert_eq!(driver.called.load(std::sync::atomic::Ordering::Relaxed), gate_count);
    }
}
