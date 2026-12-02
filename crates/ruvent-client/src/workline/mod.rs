//! One work connection as its owner (the worker) sees
//! it: the live link, the joins sent on it, and the unacknowledged buffer of
//! its completions (2.3: a work connection numbers its completions under its
//! own producer id).
//!
//! | state | key | scope | lifetime | bound | cleared by |
//! | --- | --- | --- | --- | --- | --- |
//! | live link and requests | request number → join, candidate query or claim | one connection | welcome ~ disconnection | one query per service plus reserved slots and joins | the owner ([`WorkLine::down`]) |
//! | completion buffer | (server, seq) | work line | handed over ~ `Committed` | S8 bytes; past it further completions are held and the worker suspends new claims on this line | `Committed`, `Welcome.resume` |

use crate::buffer::Unacked;
use crate::line::Line;
use ruvent_contract::{Call, Envelope, EventId, Link, Welcome, WorkKey, WorkerId};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// A completion, numbered when it enters the buffer.
#[derive(Clone)]
pub(crate) struct Completion {
    pub id: EventId,
    /// The worker uuid the event was claimed under.
    pub worker: WorkerId,
    pub follow_ups: Vec<Envelope>,
}

impl Completion {
    fn call(&self, seq: u64) -> Call {
        Call::Complete { seq, id: self.id, worker: self.worker, follow_ups: self.follow_ups.clone() }
    }

    fn bytes(&self) -> u64 {
        64 + self.follow_ups.iter().map(|event| event.payload.len() as u64 + 64).sum::<u64>()
    }
}

pub(crate) enum Request {
    Join(usize),
    Candidates { service: usize, after: Option<WorkKey>, limit: u32 },
    Claim { service: usize, id: EventId, key: WorkKey, bytes: u64 },
}

/// The actor can issue discovery and acquisition requests to other servers
/// while this connection's writer is backpressured. The service slots bound
/// queued claims, and each join permits one candidate query at a time.
struct Requests {
    calls: mpsc::UnboundedSender<Call>,
    writer: JoinHandle<()>,
}

impl Drop for Requests {
    fn drop(&mut self) {
        self.writer.abort();
    }
}

pub(crate) struct Live {
    requests: Requests,
    pub epoch: u64,
    pub link: Arc<dyn Link>,
    /// Outstanding requests on this connection, keyed by the wire request number.
    pub asked: HashMap<u32, Request>,
    /// Joins in effect: service index → the join's name (its `Join`'s req), and back.
    pub joins: HashMap<usize, u32>,
    pub services: HashMap<u32, usize>,
}

pub(crate) struct WorkLine {
    pub line: Line,
    pub live: Option<Live>,
    buffer: Unacked<Completion>,
    held: VecDeque<Completion>,
    limit: u64,
    next_req: u32,
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

impl WorkLine {
    pub(crate) fn new(line: Line, limit: u64) -> Self {
        WorkLine { line, live: None, buffer: Unacked::new(), held: VecDeque::new(), limit, next_req: 1 }
    }

    /// Welcomed: drop what the server applied, send the rest again (2.9
    /// "서버 재기동": completions kept through a restart go out under their event and worker uuid).
    pub(crate) async fn up(&mut self, epoch: u64, link: Arc<dyn Link>, welcome: &Welcome) {
        let _ = self.buffer.resume(welcome.resume);
        let resend: Vec<Call> = self.buffer.iter().map(|entry| entry.item.call(entry.seq)).collect();
        let (calls, mut queue) = mpsc::unbounded_channel();
        let transport = link.clone();
        let reconnect = self.line.reconnect.clone();
        let writer = tokio::spawn(async move {
            while let Some(call) = queue.recv().await {
                if transport.send(call).await.is_err() {
                    reconnect.send_replace(epoch);
                    break;
                }
            }
        });
        self.live = Some(Live { requests: Requests { calls, writer }, epoch, link: link.clone(), asked: HashMap::new(), joins: HashMap::new(), services: HashMap::new() });
        for call in resend {
            if link.send(call).await.is_err() {
                return;
            }
        }
        self.release_held().await;
    }

    pub(crate) fn down(&mut self, epoch: u64) -> bool {
        if self.live.as_ref().is_some_and(|live| live.epoch == epoch) {
            self.live = None;
            return true;
        }
        false
    }

    pub(crate) fn is(&self, epoch: u64) -> bool {
        self.live.as_ref().is_some_and(|live| live.epoch == epoch)
    }

    /// Sends a call that is not numbered, if connected.
    pub(crate) async fn tell(&self, call: Call) {
        if let Some(live) = &self.live {
            let _ = live.link.send(call).await;
        }
    }

    /// Joins `channel` (`None`: every channel) for `types` as `worker`; the answer names `index`.
    pub(crate) fn join(&mut self, index: usize, worker: WorkerId, selection: crate::worker::Selection, lease: Duration, dispatch: bool) {
        let crate::worker::Selection { channel, types } = selection;
        self.ask(Request::Join(index), |req| Call::Join { req, worker, channel, types, lease_ms: millis(lease), dispatch });
    }

    pub(crate) fn ask(&mut self, request: Request, call: impl FnOnce(u32) -> Call) {
        let Some(live) = &mut self.live else { return };
        while live.asked.contains_key(&self.next_req) || live.services.contains_key(&self.next_req) {
            self.next_req = self.next_req.wrapping_add(1).max(1);
        }
        let req = self.next_req;
        self.next_req = self.next_req.wrapping_add(1).max(1);
        live.asked.insert(req, request);
        if live.requests.calls.send(call(req)).is_err() {
            self.line.reconnect.send_replace(live.epoch);
        }
    }

    pub(crate) fn take(&mut self, req: u32, matches: impl FnOnce(&Request) -> bool) -> Option<Request> {
        let live = self.live.as_mut()?;
        if !matches(live.asked.get(&req)?) {
            self.line.reconnect.send_replace(live.epoch);
            return None;
        }
        live.asked.remove(&req)
    }

    /// At the shutdown deadline a server may already own a claim whose
    /// confirmation is still in transit. Stop further writes before releasing it.
    pub(crate) async fn cancel_claims(&mut self, worker: WorkerId) {
        let Some(live) = &mut self.live else { return };
        live.requests.writer.abort();
        let _ = (&mut live.requests.writer).await;
        for request in live.asked.drain().map(|(_, request)| request) {
            if let Request::Claim { id, .. } = request {
                let _ = live.link.send(Call::Release { id, worker, delay_ms: 0, failed: false }).await;
            }
        }
    }

    pub(crate) fn reconnect(&mut self) {
        if let Some(live) = self.live.take() {
            self.line.reconnect.send_replace(live.epoch);
        }
    }

    pub(crate) fn joined(&mut self, index: usize, req: u32) {
        if let Some(live) = &mut self.live {
            if let Some(old) = live.joins.insert(index, req) {
                live.services.remove(&old);
            }
            live.services.insert(req, index);
        }
    }

    pub(crate) fn backpressured(&self) -> bool {
        !self.held.is_empty() || (!self.buffer.is_empty() && self.buffer.bytes() >= self.limit)
    }

    pub(crate) fn has_claims(&self) -> bool {
        self.live.as_ref().is_some_and(|live| live.asked.values().any(|request| matches!(request, Request::Claim { .. })))
    }

    /// The name of the service's join on this connection, once it is in effect.
    pub(crate) fn join_of(&self, index: usize) -> Option<u32> {
        self.live.as_ref().and_then(|live| live.joins.get(&index).copied())
    }

    /// The service a join name belongs to.
    pub(crate) fn service_of(&self, join: u32) -> Option<usize> {
        self.live.as_ref().and_then(|live| live.services.get(&join).copied())
    }

    /// Numbers and sends a completion, or holds it while the buffer is full.
    pub(crate) async fn complete(&mut self, completion: Completion) {
        if !self.held.is_empty() || self.full(&completion) {
            self.held.push_back(completion);
            return;
        }
        self.number(completion).await;
    }

    async fn number(&mut self, completion: Completion) {
        let bytes = completion.bytes();
        let call = {
            let seq = self.buffer.push(completion.clone(), bytes);
            completion.call(seq)
        };
        if let Some(live) = &self.live {
            let _ = live.link.send(call).await;
        }
    }

    fn full(&self, completion: &Completion) -> bool {
        !self.buffer.is_empty() && self.buffer.bytes().saturating_add(completion.bytes()) > self.limit
    }

    pub(crate) async fn committed(&mut self, seq: u64) {
        self.buffer.ack(seq);
        self.release_held().await;
    }

    async fn release_held(&mut self) {
        while let Some(next) = self.held.front() {
            if self.full(next) {
                return;
            }
            if let Some(completion) = self.held.pop_front() {
                self.number(completion).await;
            }
        }
    }

    /// Nothing numbered is waiting for its acknowledgement and nothing is held.
    pub(crate) fn settled(&self) -> bool {
        self.buffer.is_empty() && self.held.is_empty()
    }
}
