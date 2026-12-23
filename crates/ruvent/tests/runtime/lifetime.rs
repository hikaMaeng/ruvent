//! What a run of the engine holds, what it gives up, and what a restart finds.

use crate::support::*;
use ruvent::{connect, ByeReason, Bytes, Call, Engine, EngineConfig, Envelope, Hello, Methods, Outbound, Refusal, SnapshotConfig};
use std::time::Duration;

/// A restarted server holds nothing from before — no event, no claim, no
/// producer sequence — and says so with another server id.
#[tokio::test]
async fn a_restarted_engine_remembers_nothing_and_has_another_server_id() {
    let hello = Hello::producer("svc");
    let engine = Engine::start(EngineConfig::default()).await;
    let (before, _) = connect(&engine, hello.clone(), 64).await.unwrap();
    let (_, waiting) = before.register_committed(work("work")).await.unwrap();
    let (_, held) = before.register_committed(work("work")).await.unwrap();
    let (holder, _) = worker(&engine).await;
    holder.claim(held, WORKER, Duration::from_secs(60)).await.unwrap();
    engine.shutdown().await.unwrap();

    let engine = Engine::start(EngineConfig::default()).await;
    let (after, _) = connect(&engine, hello, 64).await.unwrap();
    let (old, new) = (before.welcome().unwrap(), after.welcome().unwrap());
    assert_ne!(old.server_id, new.server_id);
    assert_eq!(new.resume, 0, "the producer is a new one");
    let (watcher, _) = observer(&engine).await;
    let stats = watcher.stats().await.unwrap();
    assert_eq!((stats.waiting, stats.claimed), (0, 0));
    let (worker, _) = worker(&engine).await;
    for id in [waiting, held] {
        assert_eq!(worker.claim(id, WORKER, Duration::from_secs(1)).await.err(), Some(Refusal::Missing));
    }
    // A completion for a claim of the run before names nothing here: stale, not a fault.
    let seq = worker.complete(held, WORKER, Vec::new()).await.unwrap();
    worker.committed(seq).await.unwrap();
    let counters = watcher.stats().await.unwrap().counters;
    assert_eq!((counters.stale, counters.faults), (1, 0));
}

/// A connection whose send buffer is full is cut off; the others go on.
#[tokio::test]
async fn a_connection_that_does_not_read_is_cut_off_and_the_others_carry_on() {
    let engine = Engine::start(EngineConfig { outbound: 4, ..EngineConfig::default() }).await;
    let (stalled, mut stalled_out) = engine.open(Hello::observer("svc")).await.unwrap();
    stalled.call(Call::Subscribe { req: 1, channel: ch("feed"), after: None }).await.unwrap();
    let (producer, _) = producer(&engine).await;
    for _ in 0..10 {
        producer.register(Envelope::dispatch(ch("feed"), 10, Bytes::new())).await.unwrap();
    }
    let (seq, _) = producer.register(work("work")).await.unwrap();
    assert!(producer.committed(seq).await.is_ok(), "the engine never waited on the stalled connection");
    let mut received = 0;
    while stalled_out.recv().await.is_some() {
        received += 1;
    }
    assert_eq!(received, 4, "what fit in the buffer (welcome, answer, two deliveries), then the end of the connection");
}

/// An assignment that did not fit the worker's send buffer was never seen:
/// it goes to another worker at once, not when the grace or the lease ends,
/// and counts no failure.
#[tokio::test]
async fn an_assignment_that_was_never_sent_goes_to_another_worker_at_once() {
    let config = EngineConfig { outbound: 4, reconnect_grace: Duration::from_secs(60), ..EngineConfig::default() };
    let engine = Engine::start(config).await;
    // Reads nothing: the welcome, the join's answer and two assignments fill its buffer.
    let (stalled, _unread) = engine.open(Hello::worker("svc")).await.unwrap();
    let join = Call::Join { req: 1, worker: WORKER, channel: Some(ch("work")), types: Vec::new(), lease_ms: 60_000, dispatch: false };
    stalled.call(join).await.unwrap();
    stalled.call(Call::Window { join: 1, count: 3, bytes: 0 }).await.unwrap();
    let (producer, _) = producer(&engine).await;
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(producer.register_committed(work("work")).await.unwrap().1);
    }
    let (other, mut assignments) = connect(&engine, Hello::worker("svc"), 64).await.unwrap();
    let join = other.join(OTHER, Some(ch("work")), Vec::new(), Duration::from_secs(60), false).await.unwrap();
    other.window(join, 3, 0).await.unwrap();
    let taken = next_assignment(&mut assignments).await;
    assert_eq!((taken.event.id, taken.event.failures), (ids[2], 0), "the third never left the server");
    assert!(stays_quiet(&mut assignments).await, "the two in the buffer may have been seen: they wait for the grace");
}

/// The same for the answer to an explicit claim, which no join holds.
#[tokio::test]
async fn an_explicit_claim_whose_answer_was_never_sent_is_free_at_once() {
    let engine = Engine::start(EngineConfig { outbound: 1, ..EngineConfig::default() }).await;
    let (session, mut out) = engine.open(Hello::producer("svc")).await.unwrap();
    let event = work("work").with_id(ruvent::EventId::new_v7());
    assert!(matches!(out.recv().await, Some(Outbound::Welcome(_))));
    session.call(Call::Register { seq: Some(1), event: event.clone() }).await.unwrap();
    assert_eq!(out.recv().await, Some(Outbound::Committed { seq: 1 }));
    // Its buffer holds the welcome and nothing more.
    let (stalled, _unread) = engine.open(Hello::worker("svc")).await.unwrap();
    stalled.call(Call::Claim { req: 1, id: event.id, worker: WORKER, lease_ms: 60_000 }).await.unwrap();
    let (free, mut answers) = engine.open(Hello::worker("svc")).await.unwrap();
    assert!(matches!(answers.recv().await, Some(Outbound::Welcome(_))));
    free.call(Call::Claim { req: 2, id: event.id, worker: OTHER, lease_ms: 60_000 }).await.unwrap();
    let answer = answers.recv().await;
    assert!(matches!(&answer, Some(Outbound::Claimed { req: 2, assignment }) if assignment.event.failures == 0), "{answer:?}");
}

/// Drain: every production connection gets its final `Committed` and then
/// `Bye{draining}`; new ones are sent away; work goes on (2.8, M8-5).
#[tokio::test]
async fn drain_gives_every_producer_a_final_committed_before_bye() {
    let engine = Engine::start(EngineConfig::default()).await;
    let (session, mut out) = engine.open(Hello::producer("svc")).await.unwrap();
    assert!(matches!(out.recv().await, Some(Outbound::Welcome(_))));
    for seq in 1..=3 {
        session.call(Call::Register { seq: Some(seq), event: work("work") }).await.unwrap();
    }
    let (operator, _) = observer(&engine).await;
    operator.drain().await.unwrap();
    let mut tail = Vec::new();
    while let Some(message) = out.recv().await {
        tail.push(message);
    }
    assert_eq!(tail.last(), Some(&Outbound::Bye(ByeReason::Draining)));
    assert!(tail.contains(&Outbound::Committed { seq: 3 }), "the final acknowledgement precedes the goodbye: {tail:?}");
    assert_eq!(connect(&engine, Hello::producer("svc"), 8).await.err(), Some(ruvent::ConnectError::Bye(ByeReason::Draining)));
    assert!(operator.stats().await.unwrap().draining);
}

/// The operational snapshot collects the chosen types, on any channel, in
/// units and writes the last unit on shutdown. Nothing reads it back.
#[tokio::test]
async fn chosen_types_are_collected_into_snapshot_files() {
    let directory = scratch("snapshot");
    let snapshot = SnapshotConfig { max_events: 3, max_age: Duration::from_secs(3600), ..SnapshotConfig::new(directory.clone(), vec![1, 35]) };
    let engine = Engine::start(EngineConfig { snapshot: Some(snapshot), ..EngineConfig::default() }).await;
    let (client, _) = producer(&engine).await;
    for index in 0..7u8 {
        client.register(Envelope::dispatch(ch(&format!("audit.login.{index}")), 35, Bytes::from(vec![index]))).await.unwrap();
        client.register(Envelope::dispatch(ch("audit.login.0"), 6, Bytes::new())).await.unwrap();
    }
    client.register_committed(work("audit.jobs")).await.unwrap();
    drop(client);
    engine.shutdown().await.unwrap();
    let mut events = Vec::new();
    let mut files: Vec<_> = std::fs::read_dir(&directory).unwrap().map(|entry| entry.unwrap().path()).filter(|path| path.extension().is_some_and(|extension| extension == "rvs")).collect();
    files.sort();
    for file in &files {
        events.extend(ruvent::snapshot::read(file).unwrap());
    }
    assert_eq!(files.len(), 3);
    assert_eq!(events.len(), 8);
    assert!(events.iter().all(|event| event.event_type == 35 || event.event_type == 1), "type 6 shares a channel with type 35 and is not collected");
    assert_eq!(events.iter().filter(|event| event.event_type == 35).map(|event| event.channel).collect::<std::collections::HashSet<_>>().len(), 7, "every channel of a chosen type");
    let stats = engine.snapshot_stats().unwrap();
    assert_eq!(stats.written.load(std::sync::atomic::Ordering::Relaxed), 8);
}

/// The server counts failures and does nothing else with them: an event
/// released as failed many times — past where an isolation threshold used to
/// be — keeps coming back to the same join with its count. What to do after
/// so many is the worker's (requirement 6, plan 9.15).
#[tokio::test]
async fn failures_are_counted_and_the_server_never_acts_on_them() {
    let engine = Engine::start(EngineConfig::default()).await;
    let (producer, _) = producer(&engine).await;
    let (worker, mut assignments) = worker(&engine).await;
    let worker_join = worker.join(WORKER, None, vec![1], Duration::from_secs(30), false).await.unwrap();
    worker.window(worker_join, 1, 0).await.unwrap();
    let (seq, id) = producer.register(work("request")).await.unwrap();
    producer.committed(seq).await.unwrap();
    for expected in 0..8u16 {
        let assignment = next_assignment(&mut assignments).await;
        assert_eq!((assignment.event.id, assignment.event.channel, assignment.event.failures), (id, ch("request"), expected), "back again, counted");
        worker.release(id, WORKER, Duration::ZERO, true).await.unwrap();
    }
    let back = next_assignment(&mut assignments).await;
    assert_eq!(back.event.failures, 8);
    worker.window(worker_join, 0, 0).await.unwrap();
    worker.release(id, WORKER, Duration::ZERO, false).await.unwrap();
    let (observer, _) = observer(&engine).await;
    let backlog = observer.subscribe(ch("request"), None).await.unwrap();
    assert!(backlog.notices.len() == 1 && backlog.notices[0].failures == 8, "waiting again, not set aside: {backlog:?}");
}

/// The claim names the worker by the uuid its claim request carried. A
/// report naming another uuid matches no claim and is counted stale; another
/// connection of the same worker is that worker.
#[tokio::test]
async fn the_claim_names_the_worker_uuid_and_only_that_uuid_completes() {
    let engine = Engine::start(EngineConfig::default()).await;
    let (producer, _) = producer(&engine).await;
    let (seq, id) = producer.register(work("work")).await.unwrap();
    producer.committed(seq).await.unwrap();
    let (worker, _) = worker(&engine).await;
    let assignment = worker.claim(id, WORKER, Duration::from_secs(60)).await.unwrap();
    assert_eq!((assignment.event.worker, assignment.lease_ms), (Some(WORKER), 60_000));
    let (other, _) = crate::support::worker(&engine).await;
    let (observer, _) = observer(&engine).await;
    other.complete(id, OTHER, Vec::new()).await.unwrap();
    let stats = observer.stats().await.unwrap();
    assert_eq!((stats.claimed, stats.counters.stale), (1, 1), "another worker's uuid completes nothing");
    assert_eq!(other.claim(id, OTHER, Duration::from_secs(1)).await.err(), Some(Refusal::AlreadyClaimed), "still held");
    drop(worker);
    // A new connection of the same worker names the same uuid: it is that worker's claim.
    let (worker, _) = crate::support::worker(&engine).await;
    worker.extend(id, WORKER).await.unwrap();
    let done = worker.complete(id, WORKER, Vec::new()).await.unwrap();
    worker.committed(done).await.unwrap();
    let stats = observer.stats().await.unwrap();
    assert_eq!((stats.waiting, stats.claimed), (0, 0), "completed by its worker");
}
