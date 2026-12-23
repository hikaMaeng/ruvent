//! The producer (2.3, 2.9): acknowledgements, resumption, restarts, a
//! server that never pauses it, one id in two processes.

#[cfg(feature = "local")]
#[path = "producer/local.rs"]
mod local;
mod support;

use ruvent::{ByeReason, Engine, EngineConfig, Envelope, EventId};
use ruvent_client::link::{Connector, Tcp};
use ruvent_client::producer::{Producer, ProducerConfig, ProducerError};
use ruvent_client::servers::Servers;
use std::sync::Arc;
use std::time::Duration;
use support::*;

fn job(channel: &str, index: usize) -> Envelope {
    job_of(channel, 1, index)
}

fn job_of(channel: &str, event_type: u16, index: usize) -> Envelope {
    Envelope::claimable(ch(channel), event_type, format!("{index}").into_bytes()).with_id(EventId::new_v7())
}

/// S8, B2: the buffer holds only what the cumulative `Committed` has not
/// reached; once everything is acknowledged it is empty.
#[tokio::test]
async fn cumulative_acknowledgements_empty_the_unacknowledged_buffer_over_tcp() {
    let engine = Engine::start(EngineConfig::default()).await;
    let server = TcpServer::start(&engine).await;
    let producer = Producer::start(tcp(), &Servers::new([&server.address]), ProducerConfig::default());
    for index in 0..500 {
        within("send", producer.send(job("work", index))).await.unwrap();
    }
    within("flush", producer.flush()).await.unwrap();
    assert!(producer.unacked().iter().all(|(_, bytes)| *bytes == 0), "{:?}", producer.unacked());
    let stats = stats(&engine).await;
    assert_eq!((stats.waiting, stats.counters.retransmits), (500, 0));
}

/// 2.3: after a reconnection the producer drops what `Welcome.resume` covers
/// and sends the rest under the same numbers: every event once.
#[tokio::test]
async fn a_reconnection_resumes_after_welcome_resume_with_no_duplicates() {
    let engine = Engine::start(EngineConfig::default()).await;
    let server = TcpServer::start(&engine).await;
    let relay = Relay::start(&server.address).await;
    let producer = Producer::start(tcp(), &Servers::new([&relay.address]), ProducerConfig::default());
    let total = 600;
    for index in 0..total {
        if index % 150 == 75 {
            relay.cut(Cut::Both);
        }
        within("send", producer.send(job("work", index))).await.unwrap();
    }
    within("flush", producer.flush()).await.unwrap();
    let stats = stats(&engine).await;
    assert_eq!(stats.waiting, total as u64, "every event once: none lost, none twice");
    assert_eq!(stats.counters.duplicates, 0);
}

/// M8-7: two processes with one producer id. The older one is told
/// `superseded`, fails its sends and does not come back; the newer one goes
/// on and is not pushed out again.
#[tokio::test]
async fn a_superseded_producer_stops_and_the_other_goes_on_without_flapping() {
    let engine = Engine::start(EngineConfig::default()).await;
    let server = TcpServer::start(&engine).await;
    let servers = Servers::new([&server.address]);
    let id = EventId::new_v7().0;
    let first = Producer::start(tcp(), &servers, ProducerConfig { id: Some(id), nonce: Some([1; 16]), ..ProducerConfig::default() });
    within("first send", first.send_committed(job("work", 0))).await.unwrap();
    let second = Producer::start(tcp(), &servers, ProducerConfig { id: Some(id), nonce: Some([2; 16]), ..ProducerConfig::default() });
    within("second send", second.send_committed(job("work", 1))).await.unwrap();
    eventually("the first producer is told", || first.refused() == Some(ByeReason::Superseded)).await;
    assert_eq!(within("a send after", first.send(job("work", 2))).await, Err(ProducerError::Refused(ByeReason::Superseded)));
    tokio::time::sleep(Duration::from_millis(500)).await;
    for index in 3..10 {
        within("the second goes on", second.send_committed(job("work", index))).await.unwrap();
    }
    assert_eq!(second.refused(), None, "nobody pushed the second out");
    assert_eq!(stats(&engine).await.waiting, 9);
}

/// M8-7: the same process reconnects three times while the server still
/// holds its old connection (only the client's side was cut): the same nonce
/// replaces it quietly, nothing stalls, nothing is lost or doubled.
#[tokio::test]
async fn the_same_nonce_reconnects_three_times_through_a_one_sided_cut_without_stalling() {
    let engine = Engine::start(EngineConfig::default()).await;
    let server = TcpServer::start(&engine).await;
    let relay = Relay::start(&server.address).await;
    let producer = Producer::start(tcp(), &Servers::new([&relay.address]), ProducerConfig::default());
    let mut sent = 0;
    for _ in 0..3 {
        for _ in 0..50 {
            within("send", producer.send(job("work", sent))).await.unwrap();
            sent += 1;
        }
        relay.cut(Cut::ClientOnly);
    }
    for _ in 0..50 {
        within("send after the third cut", producer.send(job("work", sent))).await.unwrap();
        sent += 1;
    }
    within("flush", producer.flush()).await.unwrap();
    assert_eq!(producer.refused(), None);
    let stats = stats(&engine).await;
    assert_eq!(stats.waiting, sent as u64);
}

/// 2.9's `Bye` table: a token the server does not know ends the producer
/// with the reason; it does not knock again.
#[tokio::test]
async fn a_refused_token_ends_the_producer_with_its_reason() {
    let engine = Engine::start(EngineConfig::default()).await;
    let server = TcpServer::start(&engine).await;
    let connector: Arc<dyn Connector> = Arc::new(Tcp::new("not-a-token"));
    let producer = Producer::start(connector, &Servers::new([&server.address]), ProducerConfig::default());
    assert_eq!(within("send", producer.send(job("work", 0))).await, Err(ProducerError::Refused(ByeReason::Token)));
}

/// A peer that accepts and says nothing ends the attempt at the handshake
/// limit; the producer moves on to the server that answers.
#[tokio::test]
async fn a_silent_peer_ends_the_attempt_and_does_not_hold_the_connection_open() {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = silent.local_addr().unwrap().to_string();
    let options = ruvent_client::remote::Options { handshake: Duration::from_millis(100), ..Default::default() };
    let started = std::time::Instant::now();
    let error = within("the attempt ends", ruvent_client::remote::connect(&address, TOKEN, ruvent::Hello::producer("x"), options)).await.err().unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
    assert!(started.elapsed() >= Duration::from_millis(100));
    let (mut peer, _) = silent.accept().await.unwrap();
    let mut said = Vec::new();
    // The hello, then the end of the stream: the socket was given up.
    within("the socket closes", tokio::io::AsyncReadExt::read_to_end(&mut peer, &mut said)).await.unwrap();
    assert!(!said.is_empty());
}
