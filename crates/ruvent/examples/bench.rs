//! Throughput of the lifecycle through the in-process client, the ledger's
//! time split, and the cost of one envelope.
//!
//! ```text
//! cargo run --release -p ruvent --example bench
//! ```
//!
//! What is measured, exactly:
//!
//! * `cycles/s` — completed lifecycles per second: each of `workers` tasks
//!   holds a production and a work connection; it registers a claimable event
//!   with its own id and waits for the cumulative `Committed`, claims it by id,
//!   completes it and waits for `Committed` again. The numerator counts
//!   completions whose `Committed` arrived. The `mode=` lines run with
//!   `EngineConfig::profile` off, as every earlier report did.
//! * `+profile` — the same run with `EngineConfig::profile` on, followed by a
//!   `ledger` line: wall time on the ledger task between the start and the end
//!   of the run (`LedgerProfile`), split by part. `busy` = every part but
//!   `idle` over their sum. Comparing a `mode=` line with its `+profile` line
//!   gives what the clock reads cost.
//! * `fanout` — the chat shape: `producers` connections register claimable
//!   events on one channel without waiting; `workers` connections join it with
//!   a window of `window` and complete each assignment with `follow_ups`
//!   dispatch events, one to each of `subscribers` observer connections. The
//!   numerator is deliveries counted by the subscribers; the clock runs from
//!   the first registration to the last delivery.
//! * `encode ns` — nanoseconds to encode one envelope body in the given
//!   layout (names already numbered), averaged over a loop. No framing.
//! * `bytes` — the encoded size of that body with a 16-byte payload.

#![allow(clippy::print_stdout)]

use ruvent::envelope::codec::{self, Layout};
use ruvent::{connect, Bytes, Channel, Durability, Engine, EngineConfig, Envelope, EventId, Hello, Incoming, LedgerTimes, Methods, SegmentLog, WorkKey};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const WORKERS: usize = 64;

async fn lifecycles(engine: &Engine, workers: usize, total: usize) -> (usize, Duration) {
    let started = Instant::now();
    let mut tasks = Vec::new();
    for _ in 0..workers {
        let (producer, _) = connect(engine, Hello::producer("bench"), 1024).await.expect("connect");
        let (worker, _) = connect(engine, Hello::worker("bench"), 1024).await.expect("connect");
        let share = total / workers;
        // Each task's own stream: a channel is a UUIDv7 made by whoever starts it.
        let channel = Channel::new();
        // The worker's uuid: every claim names it, and so does the completion.
        let me = EventId::new_v7().0;
        tasks.push(tokio::spawn(async move {
            let mut done = 0;
            for _ in 0..share {
                let (_, id) = producer.register_committed(Envelope::claimable(channel, 1, Bytes::from_static(&[0; 16]))).await.expect("register");
                worker.claim(id, me, Duration::from_secs(60)).await.expect("claim");
                let seq = worker.complete(id, me, Vec::new()).await.expect("complete");
                if worker.committed(seq).await.is_ok() {
                    done += 1;
                }
            }
            done
        }));
    }
    let mut done = 0;
    for task in tasks {
        done += task.await.expect("task");
    }
    (done, started.elapsed())
}

struct Fanout {
    producers: usize,
    workers: usize,
    window: u32,
    subscribers: usize,
    messages: usize,
}

/// Returns the deliveries counted and the time from the first registration
/// to the last delivery.
async fn fanout(engine: &Engine, shape: &Fanout) -> (u64, Duration) {
    let expected = (shape.messages * shape.subscribers) as u64;
    let counted = Arc::new(AtomicU64::new(0));
    let (all_tx, mut all_rx) = tokio::sync::mpsc::channel::<()>(1);
    let mut channels = Vec::new();
    let mut background = Vec::new();
    for _ in 0..shape.subscribers {
        let (observer, mut inbox) = connect(engine, Hello::observer("bench"), 65_536).await.expect("connect");
        let channel = Channel::new();
        observer.subscribe(channel, None).await.expect("subscribe");
        channels.push(channel);
        let counted = counted.clone();
        let all = all_tx.clone();
        background.push(tokio::spawn(async move {
            let _observer = observer;
            while let Some(incoming) = inbox.recv().await {
                if let Incoming::Delivery(_) = incoming {
                    if counted.fetch_add(1, Ordering::Relaxed) + 1 == expected {
                        let _ = all.send(()).await;
                    }
                }
            }
        }));
    }
    let commands = Channel::new();
    let channels = Arc::new(channels);
    for _ in 0..shape.workers {
        let (worker, mut inbox) = connect(engine, Hello::worker("bench"), 65_536).await.expect("connect");
        let me = EventId::new_v7().0;
        let join = worker.join(me, Some(commands), vec![1], Duration::from_secs(60), false).await.expect("join");
        worker.window(join, shape.window, 0).await.expect("window");
        let channels = channels.clone();
        background.push(tokio::spawn(async move {
            while let Some(incoming) = inbox.recv().await {
                if let Incoming::Assign(assignment) = incoming {
                    let follow_ups = channels.iter().map(|channel| Envelope::dispatch(*channel, 30, Bytes::from_static(&[0; 16]))).collect();
                    if worker.complete(assignment.event.id, me, follow_ups).await.is_err() {
                        break;
                    }
                }
            }
        }));
    }
    let started = Instant::now();
    let mut producing = Vec::new();
    for _ in 0..shape.producers {
        let (producer, _) = connect(engine, Hello::producer("bench"), 65_536).await.expect("connect");
        let share = shape.messages / shape.producers;
        producing.push(tokio::spawn(async move {
            for _ in 0..share {
                producer.register(Envelope::claimable(commands, 1, Bytes::from_static(&[0; 16]))).await.expect("register");
            }
            producer
        }));
    }
    let mut producers = Vec::new();
    for task in producing {
        producers.push(task.await.expect("producer"));
    }
    let _ = tokio::time::timeout(Duration::from_secs(120), all_rx.recv()).await;
    let took = started.elapsed();
    for task in background {
        task.abort();
    }
    drop(producers);
    (counted.load(Ordering::Relaxed), took)
}

fn ledger(label: &str, times: &LedgerTimes) {
    let busy = times.busy_ns();
    let total = busy + times.idle_ns;
    let ms = |ns: u64| ns as f64 / 1e6;
    let share = |ns: u64| if busy == 0 { 0.0 } else { 100.0 * ns as f64 / busy as f64 };
    println!(
        "ledger mode={label} busy={:.1}% busy_ms={:.1} idle_ms={:.1} | of busy: state={:.1}% take={:.1}% route={:.1}% landed={:.1}% due={:.1}% other={:.1}% upkeep={:.1}% | wakes={} batches={} ops={} ops/batch={:.1} batch_max={} sends={} flights={}",
        if total == 0 { 0.0 } else { 100.0 * busy as f64 / total as f64 },
        ms(busy),
        ms(times.idle_ns),
        share(times.state_ns),
        share(times.take_ns),
        share(times.route_ns),
        share(times.landed_ns),
        share(times.due_ns),
        share(times.other_ns),
        share(times.upkeep_ns),
        times.wakes,
        times.batches,
        times.ops,
        if times.batches == 0 { 0.0 } else { times.ops as f64 / times.batches as f64 },
        times.batch_max,
        times.sends,
        times.flights,
    );
}

fn profiled(config: EngineConfig) -> EngineConfig {
    EngineConfig { profile: true, ..config }
}

/// The profile of the run between `before` and now.
fn since(engine: &Engine, before: &LedgerTimes) -> LedgerTimes {
    engine.ledger_profile().expect("profiled").read().since(before)
}

fn start_reading(engine: &Engine) -> LedgerTimes {
    engine.ledger_profile().expect("profiled").read()
}

fn encode_cost(event: &Envelope, layout: Layout) -> (usize, f64) {
    let rounds = 200_000;
    let mut out = Vec::with_capacity(256);
    let started = Instant::now();
    for _ in 0..rounds {
        out.clear();
        codec::encode(event, layout, &mut out).expect("encodes");
    }
    (out.len(), started.elapsed().as_nanos() as f64 / f64::from(rounds))
}

#[tokio::main]
async fn main() {
    let directory = std::env::temp_dir().join(format!("ruvent-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("scratch");
    let threads = std::thread::available_parallelism().map_or(0, usize::from);

    println!("workers={WORKERS} payload=16B runtime_threads={threads}");
    let volatile = Engine::volatile(EngineConfig::default()).await;
    let (done, took) = lifecycles(&volatile, WORKERS, 200_000).await;
    println!("mode=volatile cycles={done} seconds={:.3} cycles/s={:.0}", took.as_secs_f64(), done as f64 / took.as_secs_f64());
    volatile.shutdown().await.expect("shutdown");

    for workers in [WORKERS, 4 * WORKERS] {
        let engine = Engine::volatile(profiled(EngineConfig::default())).await;
        let before = start_reading(&engine);
        let (done, took) = lifecycles(&engine, workers, 200_000).await;
        let label = format!("volatile+profile workers={workers}");
        println!("mode={label} cycles={done} seconds={:.3} cycles/s={:.0}", took.as_secs_f64(), done as f64 / took.as_secs_f64());
        ledger(&label, &since(&engine, &before));
        engine.shutdown().await.expect("shutdown");
    }

    for (name, durability, total) in [("file-scheduled", Durability::Scheduled, 200_000), ("file-strict", Durability::Strict, 20_000)] {
        for profile in [false, true] {
            let path = directory.join(format!("{name}-{profile}"));
            let (journal, recovered) = SegmentLog::open(path).expect("journal");
            let config = EngineConfig { durability, profile, ..EngineConfig::default() };
            let engine = Engine::start(config, journal, recovered).await.expect("start");
            let before = engine.ledger_profile().map(|profile| profile.read());
            let (done, took) = lifecycles(&engine, WORKERS, total).await;
            let label = if profile { format!("{name}+profile") } else { name.to_owned() };
            println!("mode={label} cycles={done} seconds={:.3} cycles/s={:.0}", took.as_secs_f64(), done as f64 / took.as_secs_f64());
            if let Some(before) = before {
                ledger(&label, &since(&engine, &before));
            }
            engine.shutdown().await.expect("shutdown");
        }
    }

    for (producers, workers) in [(4, 16), (16, 64)] {
        for profile in [false, true] {
            let shape = Fanout { producers, workers, window: 64, subscribers: 20, messages: 20_000 };
            let engine = Engine::volatile(EngineConfig { profile, ..EngineConfig::default() }).await;
            let before = engine.ledger_profile().map(|profile| profile.read());
            let (delivered, took) = fanout(&engine, &shape).await;
            let label = format!("fanout{} producers={producers} workers={workers}", if profile { "+profile" } else { "" });
            println!(
                "mode={label} window={} subscribers={} follow_ups={} messages={} deliveries={delivered} seconds={:.3} deliveries/s={:.0}",
                shape.window,
                shape.subscribers,
                shape.subscribers,
                shape.messages,
                took.as_secs_f64(),
                delivered as f64 / took.as_secs_f64()
            );
            if let Some(before) = before {
                ledger(&label, &since(&engine, &before));
            }
            engine.shutdown().await.expect("shutdown");
        }
    }

    let key = WorkKey { generation: 1, arrival: 1 };
    let payload = Bytes::from_static(&[0; 16]);
    let dispatch = Envelope::dispatch(Channel::new(), 30, payload.clone()).with_id(EventId::new_v7());
    let waiting = Envelope { key: Some(key), ..Envelope::claimable(Channel::new(), 1, payload.clone()).with_id(EventId::new_v7()) };
    let claimed = Envelope { failures: 1, worker: Some([7; 16]), ..waiting.clone() };
    for (label, event, layout) in
        [("dispatch/delivery", &dispatch, Layout::Delivery), ("waiting/journal", &waiting, Layout::Journal), ("assigned", &claimed, Layout::Assigned), ("notice", &waiting, Layout::Notice)]
    {
        let (bytes, nanos) = encode_cost(event, layout);
        println!("envelope={label} bytes={bytes} encode_ns={nanos:.1}");
    }
    let started = Instant::now();
    for _ in 0..1_000_000 {
        std::hint::black_box(EventId::new_v7());
    }
    println!("uuidv7 ns={:.1}", started.elapsed().as_nanos() as f64 / 1_000_000.0);
    let _ = std::fs::remove_dir_all(&directory);
}
