//! The read task: records → calls.
//!
//! A record's head comes first, then its body into its own buffer. A
//! connection never stops reading on its own: the completions that free
//! memory arrive on it, and what does not fit is the ledger's to turn away.
//! It waits only while the engine's inbox is full.

use ruvent::Session;
use ruvent_protocol::{Body, Decoder, Message, ProtocolError, RecordReader};
use std::io;
use std::sync::Arc;
use tokio::net::tcp::OwnedReadHalf;
use tokio::sync::{oneshot, watch};

/// Why the read task stopped applying calls.
#[derive(Debug)]
pub(super) enum ReadEnd {
    /// The peer closed its side at a record boundary.
    Eof,
    /// The socket failed, or the stream ended inside a record.
    Broken,
    /// A record was refused: the connection is closed with `Fault` and `Bye{protocol}`.
    Protocol(ProtocolError),
    /// The owner asked it to stop, or the engine is gone. It now reads and
    /// drops until the peer closes.
    Released,
}

pub(super) struct Reading {
    reader: RecordReader<OwnedReadHalf>,
    decoder: Decoder,
    session: Arc<Session>,
    closing: watch::Receiver<bool>,
}

impl Reading {
    pub(super) fn new(reader: RecordReader<OwnedReadHalf>, decoder: Decoder, session: Arc<Session>, closing: watch::Receiver<bool>) -> Self {
        Reading { reader, decoder, session, closing }
    }

    /// Applies calls until the peer stops, a record is refused, or the owner
    /// says `closing`.
    async fn calls(&mut self) -> ReadEnd {
        let mut closing = self.closing.clone();
        loop {
            let step = tokio::select! {
                biased;
                _ = closing.changed() => return ReadEnd::Released,
                step = self.next() => step,
            };
            if let Err(end) = step {
                return end;
            }
        }
    }

    /// Reads one record and, when it completes a message, applies it.
    async fn next(&mut self) -> Result<(), ReadEnd> {
        let raw = match self.reader.head().await {
            Ok(Some(raw)) => raw,
            Ok(None) => return Err(ReadEnd::Eof),
            Err(error) => return Err(broken(error)),
        };
        let carries = self.decoder.admit(&raw).map_err(ReadEnd::Protocol)?;
        let body = if carries && raw.body_len > 0 { Body::Bytes(self.reader.body(raw.body_len).await.map_err(broken)?) } else { Body::None };
        match self.decoder.decode(&raw, body).map_err(ReadEnd::Protocol)? {
            Some(Message::Call(call)) => self.session.call(call).await.map_err(|_| ReadEnd::Released),
            Some(_) => Err(ReadEnd::Protocol(ProtocolError::WrongDirection(raw.tag))),
            None => Ok(()),
        }
    }
}

fn broken(error: io::Error) -> ReadEnd {
    match error.get_ref().and_then(|inner| inner.downcast_ref::<ProtocolError>()) {
        Some(protocol) => ReadEnd::Protocol(protocol.clone()),
        None => ReadEnd::Broken,
    }
}

/// The read task: applies calls, lets go of the session and says why it
/// stopped, then — when the connection is being closed — reads and drops
/// until the peer closes (the staged close's last step; the owner's deadline
/// aborts it).
pub(super) async fn run(mut reading: Reading, ended: oneshot::Sender<ReadEnd>) {
    let outcome = reading.calls().await;
    let Reading { mut reader, session, decoder, .. } = reading;
    // Release the session and any unfinished completion before draining the socket.
    drop((session, decoder));
    let discard = matches!(outcome, ReadEnd::Released | ReadEnd::Protocol(_));
    let _ = ended.send(outcome);
    if discard {
        let _ = reader.discard().await;
    }
}
