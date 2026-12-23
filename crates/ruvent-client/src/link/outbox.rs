//! The calls one connection's owner has decided to send, on their way to the
//! link.
//!
//! [`Link::send`] waits while the transport's queue is full: a server that
//! stopped reading. An owner that waited there would stop serving every other
//! server with it, so it puts the call here and goes on, and one task per
//! connection does the waiting. Calls leave in the order they were put in.
//!
//! | state | key | scope | lifetime | bound | cleared by |
//! | --- | --- | --- | --- | --- | --- |
//! | calls on their way | order | one connection | put in ~ taken by the link | none of its own: what the owner may have outstanding (its unacknowledged buffer, its open requests, one emit per waiting handler) | the writer; dropping the outbox drops them |

use ruvent_contract::{Call, Closed, Link};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

struct Item {
    call: Call,
    /// Told once the link took the call, or will not.
    taken: Option<oneshot::Sender<Result<(), Closed>>>,
}

/// Aborts the task when dropped.
struct Writer(JoinHandle<()>);

impl Drop for Writer {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// One connection's outgoing calls. Dropping it stops the writer where it is.
pub(crate) struct Outbox {
    items: mpsc::UnboundedSender<Item>,
    writer: Writer,
}

impl Outbox {
    /// `failed` runs once if the link refuses a call: the connection is over.
    pub(crate) fn new(link: Arc<dyn Link>, failed: impl FnOnce() + Send + 'static) -> Outbox {
        let (items, mut queue) = mpsc::unbounded_channel::<Item>();
        let writer = tokio::spawn(async move {
            while let Some(Item { call, taken }) = queue.recv().await {
                let sent = link.send(call).await;
                let over = sent.is_err();
                if let Some(taken) = taken {
                    let _ = taken.send(sent);
                }
                if over {
                    failed();
                    return;
                }
            }
        });
        Outbox { items, writer: Writer(writer) }
    }

    pub(crate) fn send(&self, call: Call) {
        // Refused only after the link refused a call, and that was reported.
        let _ = self.items.send(Item { call, taken: None });
    }

    /// [`Outbox::send`], telling `taken` how it went. Dropped without a word
    /// when the connection ended first.
    pub(crate) fn send_told(&self, call: Call, taken: oneshot::Sender<Result<(), Closed>>) {
        let _ = self.items.send(Item { call, taken: Some(taken) });
    }

    /// Resolves once the link took everything put in so far.
    pub(crate) async fn finish(self) {
        let Outbox { items, mut writer } = self;
        drop(items);
        let _ = (&mut writer.0).await;
    }
}
