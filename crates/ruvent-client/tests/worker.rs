//! The worker (2.4, 2.9): windows over many servers, a killed worker, a
//! restarting server, the "later" ends of a handler, the shutdown procedure.

#[cfg(feature = "local")]
#[path = "worker/local.rs"]
mod local;
mod support;

use ruvent::{Engine, EngineConfig};
use ruvent_client::servers::Servers;
use ruvent_client::worker::{Service, Worker};
use std::sync::Arc;
use std::time::Duration;
use support::*;
use tokio::sync::Notify;

/// M8-2: a worker killed in the middle of a run (its connection closes): the
/// server pulls the deadline to the reconnect grace and another worker gets
/// the event long before the 30-second lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_killed_worker_is_reassigned_within_the_reconnect_grace() {
    let grace = Duration::from_millis(300);
    let engine = Engine::volatile(EngineConfig { reconnect_grace: grace, ..EngineConfig::default() }).await;
    let server = TcpServer::start(&engine).await;
    let list = Servers::new([&server.address]);
    let started = Arc::new(Notify::new());
    let first_started = started.clone();
    let doomed = Worker::builder(tcp(), &list)
        .service(Service::new(ch("jobs")).slots(1).on(1, move |_cx| {
            let started = first_started.clone();
            async move {
                started.notify_one();
                std::future::pending::<()>().await;
                Ok(())
            }
        }))
        .start();
    preload(&engine, ch("jobs"), 1, 1).await;
    within("the first run", started.notified()).await;
    let taken = Arc::new(Notify::new());
    let second_taken = taken.clone();
    let survivor = Worker::builder(tcp(), &list)
        .service(Service::new(ch("jobs")).slots(1).on(1, move |_cx| {
            let taken = second_taken.clone();
            async move {
                taken.notify_one();
                Ok(())
            }
        }))
        .start();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let killed = tokio::time::Instant::now();
    drop(doomed);
    within("the reassignment", taken.notified()).await;
    let after = killed.elapsed();
    assert!(after < grace + Duration::from_secs(2), "reassigned after {after:?}");
    survivor.shutdown().await;
    server.stop().await;
}

/// A worker cannot discover jobs from a peer that did not negotiate pull.
#[tokio::test]
async fn an_unnegotiated_pull_feature_refuses_the_worker_before_it_claims() {
    let engine = Engine::volatile(EngineConfig::default()).await;
    let server = TcpServer::start(&engine).await;
    preload(&engine, ch("jobs"), 1, 1).await;
    let options = ruvent_client::remote::Options { features: ruvent_protocol::features::ALL & !ruvent_protocol::features::WORK_PULL, ..Default::default() };
    let tcp = Arc::new(ruvent_client::link::Tcp::new(TOKEN).with_options(options));
    let worker = Worker::builder(tcp, &Servers::new([&server.address])).service(Service::new(ch("jobs")).on(1, |_| async { panic!("unsupported worker ran a handler") })).start();
    eventually("explicit pull incompatibility", || worker.refused() == Some(ruvent_contract::ByeReason::Version)).await;
    assert_eq!(worker.stats().claim_requests, 0);
    assert_eq!(stats(&engine).await.waiting, 1);
    worker.shutdown().await;
    server.stop().await;
}

/// Deliver both workers' first TCP candidate pages together. Neither can
/// claim the event before the other has seen the same eligible work key.
struct PairedPages {
    tcp: Arc<ruvent_client::link::Tcp>,
    pair: Arc<tokio::sync::Barrier>,
}

#[async_trait::async_trait]
impl ruvent_client::link::Connector for PairedPages {
    async fn open(&self, server: &str, hello: ruvent_contract::Hello) -> std::io::Result<ruvent_client::link::Conn> {
        let mut connection = self.tcp.open(server, hello).await?;
        let (forward, stream) = tokio::sync::mpsc::channel(32);
        let mut messages = std::mem::replace(&mut connection.outbound, stream);
        let pair = self.pair.clone();
        tokio::spawn(async move {
            let mut first = true;
            while let Some(message) = messages.recv().await {
                if first && matches!(&message, ruvent_contract::Outbound::Candidates { events, .. } if !events.is_empty()) {
                    first = false;
                    pair.wait().await;
                }
                if forward.send(message).await.is_err() {
                    break;
                }
            }
        });
        Ok(connection)
    }
}

#[tokio::test]
async fn competing_tcp_workers_run_the_winning_claim_once_and_the_loser_can_take_the_next_job() {
    let engine = Engine::volatile(EngineConfig::default()).await;
    let server = TcpServer::start(&engine).await;
    let list = Servers::new([&server.address]);
    let first = preload(&engine, ch("jobs"), 1, 1).await[0];
    let pair = Arc::new(PairedPages { tcp: tcp(), pair: Arc::new(tokio::sync::Barrier::new(2)) });
    let gate = Arc::new(Notify::new());
    let (starts, mut started) = tokio::sync::mpsc::unbounded_channel();
    let workers: Vec<_> = (0..2)
        .map(|index| {
            let starts = starts.clone();
            let gate = gate.clone();
            Worker::builder(pair.clone(), &list)
                .service(Service::new(ch("jobs")).slots(1).on(1, move |cx| {
                    let starts = starts.clone();
                    let gate = gate.clone();
                    async move {
                        starts.send((index, cx.id())).unwrap();
                        if cx.id() == first {
                            gate.notified().await;
                        }
                        Ok(())
                    }
                }))
                .start()
        })
        .collect();
    let (winner, id) = within("winner takes first job", started.recv()).await.unwrap();
    assert_eq!(id, first);
    eventually("loser released its reserved slot", || workers[1 - winner].stats().claim_misses == 1).await;
    let second = preload(&engine, ch("jobs"), 1, 1).await[0];
    assert_eq!(within("loser takes next job", started.recv()).await, Some((1 - winner, second)));
    gate.notify_one();
    for worker in workers {
        worker.shutdown().await;
    }
    assert!(started.try_recv().is_err());
    let state = stats(&engine).await;
    assert_eq!((state.waiting, state.claimed), (0, 0));
    server.stop().await;
}
