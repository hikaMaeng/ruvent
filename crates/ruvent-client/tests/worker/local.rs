use crate::support::*;
use parking_lot::Mutex;
use ruvent::{Channel, Engine, EngineConfig, Envelope, EventId, Incoming, Methods};
use ruvent_client::servers::Servers;
use ruvent_client::worker::{Context, Retry, Service, Worker, WorkerConfig};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;

/// What handlers saw: runs by id, the most running at once.
#[derive(Default)]
struct Seen {
    runs: Mutex<HashMap<EventId, u32>>,
    by_server: Mutex<HashMap<String, u64>>,
    running: AtomicUsize,
    most: AtomicUsize,
}

impl Seen {
    fn enter(&self, cx: &Context) {
        *self.runs.lock().entry(cx.id()).or_default() += 1;
        *self.by_server.lock().entry(cx.server().to_owned()).or_default() += 1;
        let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(now, Ordering::SeqCst);
    }

    fn leave(&self) {
        self.running.fetch_sub(1, Ordering::SeqCst);
    }

    fn total(&self) -> usize {
        self.runs.lock().len()
    }

    fn twice(&self) -> usize {
        self.runs.lock().values().filter(|runs| **runs > 1).count()
    }
}

/// A skewed, backlogged service over two and four servers. Keep P handlers
/// suspended, then free one slot at a time: every ready server gets a turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn skewed_load_uses_all_slots_and_every_ready_server_gets_a_turn() {
    for servers in [2usize, 4] {
        let (local, list, engines) = locals(servers, EngineConfig::default()).await;
        let slots = 8;
        let mut expected = std::collections::HashSet::new();
        for (index, engine) in engines.iter().enumerate() {
            let count = if index == 0 { 450 } else { 50 / (servers - 1) };
            expected.extend(preload(engine, ch("jobs"), 1, count).await);
        }
        let seen = Arc::new(Seen::default());
        let handler_seen = seen.clone();
        let (starts, mut started) = tokio::sync::mpsc::unbounded_channel();
        let worker = Worker::builder(local, &list)
            .service(Service::new(ch("jobs")).slots(slots).on(1, move |cx| {
                let seen = handler_seen.clone();
                let starts = starts.clone();
                async move {
                    seen.enter(&cx);
                    let (release, gate) = tokio::sync::oneshot::channel();
                    starts.send((cx.server().to_owned(), release)).unwrap();
                    let _ = gate.await;
                    seen.leave();
                    Ok(())
                }
            }))
            .start();
        let mut held = std::collections::VecDeque::new();
        for _ in 0..slots {
            held.push_back(within("fill every local slot", started.recv()).await.unwrap());
        }
        eventually("all backlogged servers have offered candidates", || {
            let states = worker.admission();
            states.len() == servers && states.iter().all(|(_, _, source)| source.candidates > 0 || source.running > 0)
        })
        .await;
        let mut served: std::collections::HashSet<_> = held.iter().map(|(server, _)| server.clone()).collect();
        // At most one rotation after the offers arrive, including when
        // the first server filled the whole service before its peers replied.
        for _ in 0..servers {
            held.pop_front().unwrap().1.send(()).unwrap();
            let (server, release) = within("refill the released slot", started.recv()).await.unwrap();
            served.insert(server.clone());
            held.push_back((server, release));
        }
        assert_eq!(served.len(), servers, "each ready server must receive a claim within one rotation");
        let total = expected.len();
        let mut entered = slots as usize + servers;
        while let Some((_, release)) = held.pop_front() {
            let occupied: usize = worker.admission().iter().map(|(_, _, state)| state.claiming + state.running).sum();
            assert!(occupied <= slots as usize, "claims and handlers share the same P slots");
            release.send(()).unwrap();
            if entered < total {
                held.push_back(within("next claim", started.recv()).await.unwrap());
                entered += 1;
            }
        }
        within("every handler completed", eventually("all completions", || worker.stats().completed == total as u64)).await;
        assert_eq!(seen.most.load(Ordering::SeqCst), slots as usize);
        assert_eq!(seen.twice(), 0);
        assert_eq!(seen.runs.lock().keys().copied().collect::<std::collections::HashSet<_>>(), expected);
        assert_eq!(worker.stats().windows, 0);
        assert_eq!(worker.stats().overflow, 0);
        worker.shutdown().await;
    }
}

/// 2.4, M1 "P < S": three workers with one slot each over four servers and
/// work arriving now and then: every event is taken, none waits for a
/// lease or a timer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_with_fewer_slots_than_servers_reach_every_server() {
    let (local, list, engines) = locals(4, EngineConfig::default()).await;
    let seen = Arc::new(Seen::default());
    let mut workers = Vec::new();
    for _ in 0..3 {
        let handler_seen = seen.clone();
        workers.push(
            Worker::builder(local.clone(), &list)
                .service(Service::new(ch("jobs")).slots(1).on(1, move |cx| {
                    let seen = handler_seen.clone();
                    async move {
                        seen.enter(&cx);
                        seen.leave();
                        Ok(())
                    }
                }))
                .start(),
        );
    }
    let mut longest = Duration::ZERO;
    for round in 0..24 {
        let engine = &engines[round % 4];
        let before = seen.total();
        let started = tokio::time::Instant::now();
        preload(engine, ch("jobs"), 1, 1).await;
        eventually("the event is taken", || seen.total() > before).await;
        longest = longest.max(started.elapsed());
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(seen.twice(), 0);
    assert!(longest < Duration::from_secs(2), "an event waited {longest:?}");
    for worker in workers {
        worker.shutdown().await;
    }
}

/// The server restarts while a run is in flight: the claim went with it. The
/// run goes on, its late completion is stale and harmless, and the worker
/// takes what the new server gives it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_during_a_run_leaves_a_stale_report_and_the_worker_takes_new_work() {
    let local = Arc::new(ruvent_client::link::Local::new());
    let engine = Engine::start(EngineConfig::default()).await;
    local.insert("s0", engine.clone());
    let seen = Arc::new(Seen::default());
    let gate = Arc::new(Notify::new());
    let (handler_seen, handler_gate) = (seen.clone(), gate.clone());
    let worker = Worker::builder(local.clone(), &Servers::new(["s0"]))
        .service(Service::new(ch("jobs")).slots(1).on(1, move |cx| {
            let (seen, gate) = (handler_seen.clone(), handler_gate.clone());
            async move {
                seen.enter(&cx);
                gate.notified().await;
                seen.leave();
                Ok(())
            }
        }))
        .start();
    preload(&engine, ch("jobs"), 1, 1).await;
    eventually("the run started", || seen.total() == 1).await;
    let restarted = Engine::start(EngineConfig::default()).await;
    local.insert("s0", restarted.clone());
    engine.shutdown().await.unwrap();
    eventually("the worker noticed the restart", || worker.stats().restarts >= 1).await;
    preload(&restarted, ch("jobs"), 1, 1).await;
    gate.notify_one();
    eventually("the new server's event runs", || seen.total() == 2).await;
    gate.notify_one();
    eventually_async("it is completed", || {
        let engine = restarted.clone();
        async move {
            let stats = stats(&engine).await;
            stats.waiting == 0 && stats.claimed == 0
        }
    })
    .await;
    let after = stats(&restarted).await;
    assert_eq!((after.counters.stale, after.counters.faults), (2, 0), "the extension and the completion of the lost claim changed nothing");
    assert_eq!(seen.twice(), 0);
    worker.shutdown().await;
}

/// The in-process connector, with a link to `s0` that takes no emitted event.
struct StuckEmits {
    local: Arc<ruvent_client::link::Local>,
}

struct StuckLink(Arc<dyn ruvent_contract::Link>);

#[async_trait::async_trait]
impl ruvent_client::link::Connector for StuckEmits {
    async fn open(&self, server: &str, hello: ruvent_contract::Hello) -> std::io::Result<ruvent_client::link::Conn> {
        let mut connection = self.local.open(server, hello).await?;
        if server == "s0" {
            connection.link = Arc::new(StuckLink(connection.link));
        }
        Ok(connection)
    }
}

#[async_trait::async_trait]
impl ruvent_contract::Link for StuckLink {
    async fn send(&self, call: ruvent_contract::Call) -> Result<(), ruvent_contract::Closed> {
        if matches!(call, ruvent_contract::Call::Register { .. }) {
            std::future::pending::<()>().await;
        }
        self.0.send(call).await
    }
}

/// A connection that takes no more calls holds up the handler that waits in
/// `emit_now` and nothing else: the other server's runs go on, and the
/// shutdown still ends within its grace.
#[tokio::test]
async fn a_server_that_stops_reading_holds_up_its_own_runs_only() {
    let (local, list, engines) = locals(2, EngineConfig::default()).await;
    preload(&engines[0], ch("jobs"), 1, 1).await;
    let stuck = Arc::new(Notify::new());
    let entered = stuck.clone();
    let done = Arc::new(AtomicUsize::new(0));
    let finished = done.clone();
    let worker = Worker::builder(Arc::new(StuckEmits { local }), &list)
        .config(WorkerConfig { shutdown_grace: Duration::from_millis(200), ..WorkerConfig::default() })
        .service(Service::new(ch("jobs")).slots(4).on(1, move |cx| {
            let (entered, finished) = (entered.clone(), finished.clone());
            async move {
                if cx.server() == "s0" {
                    entered.notify_one();
                }
                let _ = cx.emit_now(Envelope::dispatch(ch("tokens"), 2, Vec::new())).await;
                finished.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }))
        .start();
    within("s0's handler emits", stuck.notified()).await;
    preload(&engines[1], ch("jobs"), 1, 50).await;
    eventually("the other server's runs all finish", || done.load(Ordering::SeqCst) == 50).await;
    let started = std::time::Instant::now();
    within("shutdown", worker.shutdown()).await;
    assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());
}

/// M8-12, B23, requirement 6: the server counts failures and never acts on
/// the count — it hands the event back again and again. "Later, not this
/// event's fault" does not count; "this event failed" does. The retry limit
/// is the worker's: this handler reads `cx.failures()` and, at three,
/// completes the event (with a failure follow-up, as a worker would) instead
/// of retrying again.
#[tokio::test]
async fn the_retry_limit_is_the_workers_the_server_only_counts_failures() {
    let (local, list, engines) = locals(1, EngineConfig::default()).await;
    let outage = Arc::new(AtomicU64::new(0));
    let attempts: Arc<Mutex<Vec<u16>>> = Arc::default();
    let (handler_outage, handler_attempts) = (outage.clone(), attempts.clone());
    let (observer, mut seen) = ruvent::connect(&engines[0], ruvent::Hello::observer("o"), 64).await.unwrap();
    observer.subscribe(ch("dead"), None).await.unwrap();
    let worker = Worker::builder(local, &list)
        .service(
            Service::new(ch("jobs"))
                .slots(2)
                .on(26, move |_cx| {
                    let outage = handler_outage.clone();
                    async move {
                        if outage.fetch_add(1, Ordering::SeqCst) < 8 {
                            return Err(Retry::later(Duration::ZERO).because("downstream 503"));
                        }
                        Ok(())
                    }
                })
                .on(27, move |cx| {
                    let attempts = handler_attempts.clone();
                    async move {
                        attempts.lock().push(cx.failures());
                        if cx.failures() >= 3 {
                            cx.emit_dispatch(ch("dead"), 28, cx.payload().clone());
                            return Ok(());
                        }
                        Err(Retry::failed(Duration::ZERO))
                    }
                }),
        )
        .start();
    preload(&engines[0], ch("jobs"), 26, 1).await;
    preload(&engines[0], ch("jobs"), 27, 1).await;
    eventually_async("both settled", || {
        let engine = engines[0].clone();
        async move {
            let stats = stats(&engine).await;
            stats.claimed == 0 && stats.waiting == 0 && stats.delayed == 0
        }
    })
    .await;
    assert_eq!(outage.load(Ordering::SeqCst), 9, "eight times later, then done: later never counts");
    assert_eq!(*attempts.lock(), [0, 1, 2, 3], "handed back at every failure; the worker stopped at three");
    let dead = loop {
        match tokio::time::timeout(Duration::from_secs(10), seen.recv()).await.expect("the dead letter arrives") {
            Some(Incoming::Delivery(event)) => break event,
            Some(_) => continue,
            None => panic!("the observer closed"),
        }
    };
    assert_eq!(dead.event_type, 28, "the worker's own dead letter");
    worker.shutdown().await;
}

/// > 여러클라이언트-프록시-여러채널+같은타입으로 요청이벤트 전송-이벤트서버:타입으로 등록된 워커서버에게 이벤트전달-워커서버:요청타입의 이벤트를 전부 접수하고 채널별로 분리하여 인퍼런스 프로세스 진행-인퍼런스프로세스는 셋팅시 주어진 채널을 바탕으로 스트리밍이 올때마다 이벤트서버에게 해당 채널로 스트리밍조각을 페이로드로 이벤트 전송-이벤트서버는 해당 채널로 들어온 발송이벤트를 프록시에게 전달
///
/// (Plan 9.14, 9.15.) Requests on fresh channels, one per request, all of
/// one type; one worker joined by that type alone takes every one, and
/// streams fragments back on each request's own channel to whoever
/// subscribed it. Nothing of one request reaches another's subscriber.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_typed_worker_takes_one_type_from_fresh_channels_and_answers_on_each() {
    const REQUEST: u16 = 40;
    const FRAGMENT: u16 = 41;
    let (local, list, engines) = locals(1, EngineConfig::default()).await;
    let worker = Worker::builder(local.clone(), &list)
        .service(Service::typed().slots(4).on(REQUEST, |cx| async move {
            let prompt = String::from_utf8(cx.payload().to_vec()).unwrap();
            for n in 0..3 {
                cx.emit_now(Envelope::dispatch(cx.channel(), FRAGMENT, format!("{prompt}:{n}").into_bytes())).await.unwrap();
            }
            Ok(())
        }))
        .start();
    let producer = ruvent_client::producer::Producer::start(local, &list, ruvent_client::producer::ProducerConfig::default());
    let mut asks = Vec::new();
    for index in 0..5 {
        let channel = Channel::new();
        let (observer, inbox) = ruvent::connect(&engines[0], ruvent::Hello::observer("proxy"), 64).await.unwrap();
        observer.subscribe(channel, None).await.unwrap();
        within("send", producer.send(Envelope::claimable(channel, REQUEST, format!("q{index}").into_bytes()))).await.unwrap();
        asks.push((index, channel, observer, inbox));
    }
    for (index, channel, _observer, mut inbox) in asks {
        let mut got = Vec::new();
        while got.len() < 3 {
            match within("a fragment", inbox.recv()).await.expect("the connection closed") {
                Incoming::Delivery(event) => {
                    assert_eq!((event.channel, event.event_type), (channel, FRAGMENT), "only this request's channel");
                    got.push(String::from_utf8_lossy(&event.payload).into_owned());
                }
                Incoming::Notice(event) => assert_eq!(event.channel, channel, "its own request's notice"),
                _ => {}
            }
        }
        assert_eq!(got, [format!("q{index}:0"), format!("q{index}:1"), format!("q{index}:2")]);
    }
    eventually_async("every request completed and no lane is left waiting", || {
        let engine = engines[0].clone();
        async move {
            let stats = stats(&engine).await;
            stats.waiting == 0 && stats.claimed == 0 && stats.idle_lanes.is_empty()
        }
    })
    .await;
    worker.shutdown().await;
}

/// 2.9 "종료": windows to 0, then running handlers get the grace; past it
/// they are cut off and given back as not their fault. A handler that ends
/// within the grace completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_closes_the_windows_and_gives_back_what_outlives_the_grace() {
    let (local, list, engines) = locals(1, EngineConfig::default()).await;
    let started = Arc::new(AtomicUsize::new(0));
    let handler_started = started.clone();
    let worker = Worker::builder(local.clone(), &list)
        .config(WorkerConfig { shutdown_grace: Duration::from_millis(300), ..WorkerConfig::default() })
        .service(
            Service::new(ch("jobs"))
                .slots(2)
                .on(28, move |_cx| {
                    let started = handler_started.clone();
                    async move {
                        started.fetch_add(1, Ordering::SeqCst);
                        std::future::pending::<()>().await;
                        Ok(())
                    }
                })
                .on(29, |_cx| async move {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    Ok(())
                }),
        )
        .start();
    preload(&engines[0], ch("jobs"), 28, 1).await;
    eventually("the stuck run", || started.load(Ordering::SeqCst) == 1).await;
    preload(&engines[0], ch("jobs"), 29, 1).await;
    preload(&engines[0], ch("jobs"), 28, 2).await;
    eventually_async("both slots busy", || {
        let engine = engines[0].clone();
        async move { stats(&engine).await.claimed == 2 }
    })
    .await;
    let began = tokio::time::Instant::now();
    within("shutdown", worker.shutdown()).await;
    assert!(began.elapsed() >= Duration::from_millis(300), "the grace was given");
    let after = stats(&engines[0]).await;
    assert_eq!((after.waiting, after.claimed), (3, 0), "the quick one completed; the stuck one and the unstarted two wait");
    // Nothing counted against them: a new worker sees failure count 0.
    let failures: Arc<Mutex<Vec<u16>>> = Arc::default();
    let handler_failures = failures.clone();
    let next = Worker::builder(local, &list)
        .service(Service::new(ch("jobs")).slots(4).on(28, move |cx| {
            let failures = handler_failures.clone();
            async move {
                failures.lock().push(cx.failures());
                Ok(())
            }
        }))
        .start();
    eventually("all three", || failures.lock().len() == 3).await;
    assert_eq!(*failures.lock(), [0, 0, 0]);
    next.shutdown().await;
}

/// 2.2 "실행 중 방출": what a handler emits while running reaches the
/// server before its completion, on the same connection.
#[tokio::test]
async fn a_dispatch_emitted_while_running_comes_before_the_completions_follow_up() {
    let (local, list, engines) = locals(1, EngineConfig::default()).await;
    let (observer, mut inbox) = ruvent::connect(&engines[0], ruvent::Hello::observer("o"), 64).await.unwrap();
    ruvent::Methods::subscribe(&observer, ch("feed"), None).await.unwrap();
    let worker = Worker::builder(local, &list)
        .service(Service::new(ch("jobs")).on(1, |cx| async move {
            cx.emit_now(Envelope::dispatch(ch("feed"), 24, &b"1"[..])).await.unwrap();
            cx.emit_dispatch(ch("feed"), 25, &b"2"[..]);
            Ok(())
        }))
        .start();
    preload(&engines[0], ch("jobs"), 1, 1).await;
    let mut types = Vec::new();
    while types.len() < 2 {
        if let Some(ruvent::Incoming::Delivery(event)) = within("delivery", inbox.recv()).await {
            types.push(event.event_type);
        }
    }
    assert_eq!(types, [24, 25], "the one emitted while running first");
    worker.shutdown().await;
}

#[derive(Default)]
struct InterruptedWrites {
    first_query: std::sync::atomic::AtomicBool,
    first_claim: std::sync::atomic::AtomicBool,
    blocked: Notify,
    resume: Notify,
}

struct InterruptedConnector {
    local: Arc<ruvent_client::link::Local>,
    writes: Arc<InterruptedWrites>,
}

struct InterruptedLink {
    inner: Arc<dyn ruvent_contract::Link>,
    writes: Arc<InterruptedWrites>,
}

#[async_trait::async_trait]
impl ruvent_client::link::Connector for InterruptedConnector {
    async fn open(&self, server: &str, hello: ruvent_contract::Hello) -> std::io::Result<ruvent_client::link::Conn> {
        let mut connection = self.local.open(server, hello).await?;
        if server == "s0" {
            connection.link = Arc::new(InterruptedLink { inner: connection.link, writes: self.writes.clone() });
        }
        Ok(connection)
    }
}

#[async_trait::async_trait]
impl ruvent_contract::Link for InterruptedLink {
    async fn send(&self, call: ruvent_contract::Call) -> Result<(), ruvent_contract::Closed> {
        match &call {
            ruvent_contract::Call::Candidates { .. } if !self.writes.first_query.swap(true, Ordering::SeqCst) => {
                self.writes.blocked.notify_one();
                self.writes.resume.notified().await;
            }
            ruvent_contract::Call::ClaimCandidate { .. } if !self.writes.first_claim.swap(true, Ordering::SeqCst) => {
                // No Down is emitted by this transport. The SDK must recycle
                // the connection and reclaim the unconfirmed local slot.
                return Err(ruvent_contract::Closed);
            }
            _ => {}
        }
        self.inner.send(call).await
    }
}

#[tokio::test]
async fn a_blocked_candidate_write_and_a_failed_claim_do_not_stall_the_worker() {
    let (local, list, engines) = locals(2, EngineConfig::default()).await;
    for engine in &engines {
        preload(engine, ch("jobs"), 1, 1).await;
    }
    let writes = Arc::new(InterruptedWrites::default());
    let (done, mut completed) = tokio::sync::mpsc::unbounded_channel();
    let worker = Worker::builder(Arc::new(InterruptedConnector { local, writes: writes.clone() }), &list)
        .service(Service::new(ch("jobs")).slots(1).on(1, move |ctx| {
            let done = done.clone();
            async move {
                done.send(ctx.server().to_owned()).unwrap();
                Ok(())
            }
        }))
        .start();
    within("s0 query blocked in Link::send", writes.blocked.notified()).await;
    assert_eq!(within("healthy source runs independently", completed.recv()).await.as_deref(), Some("s1"));
    writes.resume.notify_one();
    assert_eq!(within("s0 runs after its failed claim write", completed.recv()).await.as_deref(), Some("s0"));
    assert!(writes.first_claim.load(Ordering::SeqCst));
    worker.shutdown().await;
    for engine in &engines {
        let state = stats(engine).await;
        assert_eq!((state.waiting, state.claimed), (0, 0));
    }
}

#[derive(Clone, Copy)]
enum PageFault {
    EmptyContinuation,
    Refusal(ruvent_contract::Refusal),
}

struct FirstPageFault {
    local: Arc<ruvent_client::link::Local>,
    fault: PageFault,
    injected: Arc<std::sync::atomic::AtomicBool>,
    connections: AtomicUsize,
}

impl FirstPageFault {
    fn new(local: Arc<ruvent_client::link::Local>, fault: PageFault) -> Arc<Self> {
        Arc::new(Self { local, fault, injected: Arc::default(), connections: AtomicUsize::new(0) })
    }
}

#[async_trait::async_trait]
impl ruvent_client::link::Connector for FirstPageFault {
    async fn open(&self, server: &str, hello: ruvent_contract::Hello) -> std::io::Result<ruvent_client::link::Conn> {
        let mut connection = self.local.open(server, hello).await?;
        self.connections.fetch_add(1, Ordering::SeqCst);
        let (send, stream) = tokio::sync::mpsc::channel(16);
        let mut outbound = std::mem::replace(&mut connection.outbound, stream);
        let injected = self.injected.clone();
        let fault = self.fault;
        tokio::spawn(async move {
            use ruvent_contract::Outbound;
            while let Some(message) = outbound.recv().await {
                let message = match message {
                    Outbound::Candidates { req, ref events, .. } if events.iter().any(|c| c.event.channel == ch("affected")) && !injected.swap(true, Ordering::SeqCst) => match fault {
                        PageFault::EmptyContinuation => Outbound::Candidates { req, events: Vec::new(), more: true },
                        PageFault::Refusal(reason) => Outbound::Refused { req, reason },
                    },
                    message => message,
                };
                if send.send(message).await.is_err() {
                    break;
                }
            }
        });
        Ok(connection)
    }
}

#[tokio::test]
async fn an_invalid_page_or_unexpected_query_refusal_reconnects_and_processes_the_waiting_job() {
    for fault in [PageFault::EmptyContinuation, PageFault::Refusal(ruvent_contract::Refusal::Malformed)] {
        let (local, list, engines) = locals(1, EngineConfig::default()).await;
        let id = preload(&engines[0], ch("affected"), 1, 1).await[0];
        let connector = FirstPageFault::new(local, fault);
        let (started, mut events) = tokio::sync::mpsc::unbounded_channel();
        let worker = Worker::builder(connector.clone(), &list)
            .service(Service::new(ch("affected")).on(1, move |cx| {
                let started = started.clone();
                async move {
                    started.send(cx.id()).unwrap();
                    Ok(())
                }
            }))
            .start();
        assert_eq!(within("fresh join and valid page", events.recv()).await, Some(id));
        assert_eq!(worker.stats().protocol_errors, 1);
        assert_eq!(connector.connections.load(Ordering::SeqCst), 2);
        worker.shutdown().await;
        assert!(events.try_recv().is_err());
    }
}

#[tokio::test]
async fn a_forbidden_query_is_visible_and_other_services_keep_working_on_the_same_connection() {
    let (local, list, engines) = locals(1, EngineConfig::default()).await;
    preload(&engines[0], ch("affected"), 1, 1).await;
    let connector = FirstPageFault::new(local, PageFault::Refusal(ruvent_contract::Refusal::Forbidden));
    let (started, mut events) = tokio::sync::mpsc::unbounded_channel();
    let worker = Worker::builder(connector.clone(), &list)
        .service(Service::new(ch("affected")).on(1, |_| async { panic!("a refused service ran") }))
        .service(Service::new(ch("healthy")))
        .service(Service::new(ch("healthy")).on(1, move |cx| {
            let started = started.clone();
            async move {
                started.send(cx.id()).unwrap();
                Ok(())
            }
        }))
        .start();
    let refused = || worker.admission().iter().any(|(label, _, s)| label.as_str() == ch("affected").to_string() && s.refused == Some(ruvent_contract::Refusal::Forbidden));
    eventually("service refusal visible", refused).await;
    preload(&engines[0], ch("affected"), 1, 1).await;
    let id = preload(&engines[0], ch("healthy"), 1, 1).await[0];
    assert_eq!(within("other service still works", events.recv()).await, Some(id));
    assert!(refused(), "later Pending must not reactivate the refused join");
    assert_eq!(worker.stats().protocol_errors, 0);
    assert_eq!(worker.stats().refused, 1);
    assert_eq!(connector.connections.load(Ordering::SeqCst), 1);
    worker.shutdown().await;
    assert_eq!(stats(&engines[0]).await.waiting, 2);
}

/// Hold A's handler while the engine legitimately gives A's event to a
/// different worker. Its completion reuses the ID as a type B job.
#[tokio::test]
async fn an_id_reused_by_another_service_waits_for_the_old_handler_while_other_ids_run() {
    let (local, list, engines) = locals(1, EngineConfig::default()).await;
    let engine = &engines[0];
    let id = preload(engine, ch("reused"), 1, 1).await[0];
    let independent = EventId::new_v7();
    let (old, mut old_started) = tokio::sync::mpsc::unbounded_channel();
    let (starts, mut started) = tokio::sync::mpsc::unbounded_channel();
    let worker = Worker::builder(local, &list)
        .service(Service::new(ch("reused")).slots(1).on(1, move |cx| {
            let old = old.clone();
            async move {
                let (resume, paused) = tokio::sync::oneshot::channel();
                old.send((cx.worker().unwrap(), resume)).unwrap();
                paused.await.unwrap();
                Ok(())
            }
        }))
        .service(Service::new(ch("reused")).slots(2).on(2, move |cx| {
            let starts = starts.clone();
            async move {
                starts.send(cx.id()).unwrap();
                Ok(())
            }
        }))
        .start();
    let (original_worker, resume) = within("service A started", old_started.recv()).await.unwrap();
    let (replacement, _inbox) = ruvent::connect(engine, ruvent::Hello::worker("replacement"), 16).await.unwrap();
    // Release explicitly to control the transition without sleeping for a lease.
    replacement.release(id, original_worker, Duration::ZERO, false).await.unwrap();
    let other_worker = EventId::new_v7().0;
    replacement.claim(id, other_worker, Duration::from_secs(30)).await.unwrap();
    let jobs = [id, independent].map(|id| Envelope::claimable(ch("reused"), 2, vec![7]).with_id(id));
    replacement.complete(id, other_worker, Vec::from(jobs)).await.unwrap();
    assert_eq!(within("independent B job while A is held", started.recv()).await, Some(independent));
    assert_eq!(worker.stats().runs, 2, "only A and the independent B job may have started");
    resume.send(()).expect("B must not replace and abort A's run");
    assert_eq!(within("reused ID runs in B after A ends", started.recv()).await, Some(id));
    worker.shutdown().await;
    assert!(started.try_recv().is_err());
    let state = stats(engine).await;
    assert_eq!((state.waiting, state.claimed), (0, 0));
}
