use super::{job, job_of};
use crate::support::*;
use ruvent::{Engine, EngineConfig, MemoryConfig};
use ruvent_client::producer::{Producer, ProducerConfig};
use ruvent_client::servers::Servers;
use std::sync::Arc;
use std::time::Duration;

/// 2.3, 2.9: a restart lost the producer's record: the numbers start over
/// from `resume + 1`, with no gap and no refusal, and the producer is told
/// which server lost what it held.
#[tokio::test]
async fn a_restart_renumbers_and_names_the_server_that_lost_its_work() {
    let local = Arc::new(ruvent_client::link::Local::new());
    let engine = Engine::start(EngineConfig::default()).await;
    local.insert("s0", engine.clone());
    let producer = Producer::start(local.clone(), &Servers::new(["s0"]), ProducerConfig::default());
    let mut losses = producer.losses();
    for index in 0..50 {
        within("send", producer.send(job("work", index))).await.unwrap();
    }
    within("flush", producer.flush()).await.unwrap();
    assert!(!losses.has_changed().unwrap());
    let restarted = Engine::start(EngineConfig::default()).await;
    local.insert("s0", restarted.clone());
    engine.shutdown().await.unwrap();
    within("the restart is told", losses.changed()).await.unwrap();
    assert_eq!(losses.borrow_and_update().restarted.iter().map(|(server, times)| (server.as_ref(), *times)).collect::<Vec<_>>(), [("s0", 1)]);
    for index in 0..30 {
        within("send to a server that lost the record", producer.send(job("work", index))).await.unwrap();
    }
    within("flush", producer.flush()).await.unwrap();
    assert_eq!(stats(&restarted).await.waiting, 30, "only what was sent since: the fifty before went with the server");
    assert_eq!((producer.refused(), producer.restarts()), (None, 1));
}

/// A server with no room for work holds up no send, and the producer is told
/// which server it was: the application's record decides what to send again.
#[tokio::test]
async fn a_full_server_holds_up_no_send_and_the_producer_is_told_which_one() {
    let config = EngineConfig { memory: MemoryConfig { limit: Some(100_000), slot_bytes: 1_000, ..MemoryConfig::default() }, ..EngineConfig::default() };
    let (local, servers, engines) = locals(1, config).await;
    let producer = Producer::start(local, &servers, ProducerConfig::default());
    for index in 0..300 {
        tokio::time::timeout(Duration::from_secs(2), producer.send(job_of("work", 7, index))).await.expect("a send never waits on the server").unwrap();
    }
    within("everything committed", producer.flush()).await.unwrap();
    let stats = stats(&engines[0]).await;
    assert!(stats.counters.overloaded > 0);
    assert_eq!(stats.waiting + stats.counters.overloaded, 300);
    eventually("the producer was told", || producer.losses().borrow().overloaded.get("s0") == Some(&1)).await;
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
