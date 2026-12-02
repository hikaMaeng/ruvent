use super::{job, job_of};
use crate::support::*;
use ruvent::{Engine, EngineConfig, MemoryConfig, Methods};
use ruvent_client::producer::{Producer, ProducerConfig};
use ruvent_client::servers::Servers;
use std::sync::Arc;
use std::time::Duration;

/// 2.3, 2.9: a restart with the journal keeps the producer's record (resume
/// goes on); one without it lost the record and the numbers start over from
/// `resume + 1` — no gap, no refusal.
#[tokio::test]
async fn a_restart_with_the_journal_resumes_and_one_without_it_renumbers() {
    let path = scratch("producer-restart");
    let local = Arc::new(ruvent_client::link::Local::new());
    let engine = durable(&path, EngineConfig::default()).await;
    local.insert("s0", engine.clone());
    let producer = Producer::start(local.clone(), &Servers::new(["s0"]), ProducerConfig::default());
    for index in 0..50 {
        within("send", producer.send(job("work", index))).await.unwrap();
    }
    within("flush", producer.flush()).await.unwrap();
    engine.shutdown().await.unwrap();
    let engine = durable(&path, EngineConfig::default()).await;
    local.insert("s0", engine.clone());
    for index in 50..100 {
        within("send after the restart", producer.send(job("work", index))).await.unwrap();
    }
    within("flush", producer.flush()).await.unwrap();
    let after = stats(&engine).await;
    assert_eq!((after.waiting, after.counters.retransmits), (100, 0));
    assert!(producer.restarts() >= 1, "the new generation was noticed");

    // No journal: the record is gone with the process.
    engine.shutdown().await.unwrap();
    let volatile = Engine::volatile(EngineConfig::default()).await;
    local.insert("s0", volatile.clone());
    for index in 0..30 {
        within("send to a server that lost the record", producer.send(job("work", index))).await.unwrap();
    }
    within("flush", producer.flush()).await.unwrap();
    assert_eq!(stats(&volatile).await.waiting, 30);
    assert_eq!(producer.refused(), None);
}

/// Plan 9.15: nothing pauses a producer. With no worker consuming and the
/// waiting events far past what the old early pause allowed (an eighth of
/// the budget for a root that never drained), every send of one type goes
/// through and is committed; the memory watermark only pages payloads out.
#[tokio::test]
async fn nothing_pauses_a_producer_while_nobody_consumes() {
    let config = EngineConfig { memory: MemoryConfig { limit: Some(100_000), slot_bytes: 180, ..MemoryConfig::default() }, ..EngineConfig::default() };
    let (local, servers, engines) = locals(1, config).await;
    let producer = Producer::start(local, &servers, ProducerConfig::default());
    for index in 0..300 {
        tokio::time::timeout(Duration::from_secs(2), producer.send(job_of("work", 7, index))).await.expect("a send never waits on the server").unwrap();
    }
    within("everything committed", producer.flush()).await.unwrap();
    let (observer, _) = ruvent::connect(&engines[0], ruvent::Hello::observer("o"), 16).await.unwrap();
    assert_eq!(observer.stats().await.unwrap().waiting, 300);
}

/// 2.9 `draining`: the server's final `Committed` settles what it applied;
/// the rest goes to another server; the draining one is not a candidate.
#[tokio::test]
async fn a_draining_server_hands_its_unapplied_rest_to_another_server_once() {
    let (local, servers, engines) = locals(2, EngineConfig::default()).await;
    let producer = Producer::start(local, &servers, ProducerConfig::default());
    for index in 0..100 {
        within("send", producer.send(job("work", index))).await.unwrap();
    }
    engines[0].drain().await.unwrap();
    for index in 100..200 {
        within("send while draining", producer.send(job("work", index))).await.unwrap();
    }
    within("flush", producer.flush()).await.unwrap();
    let (first, second) = (stats(&engines[0]).await.waiting, stats(&engines[1]).await.waiting);
    assert_eq!(first + second, 200, "every event exactly once over both servers ({first} + {second})");
}
