use crate::{
    ConnectionEnd, Event, Goaway, MessageError, PeerSettings, SharedConnection,
    driver::{operate, wait},
    state::{Interest, State},
};
use core::pin::pin;
use kosuzu_hpack::Field;
use kosuzu_wire::{ErrorCode, StreamId};
use nitori_sync::Turn;
use snafu::Snafu;

/// Terminal state shared by operations that require a live connection.
#[derive(Debug, Snafu)]
#[snafu(display("connection ended ({end:?})"))]
pub struct ConnectionEndedError {
    /// Retained termination summary.
    pub end: ConnectionEnd,
}

/// An operation could not wait for the driver.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum WaitError {
    /// The driver has finished.
    #[snafu(context(false), display("connection ended while waiting"))]
    Ended {
        /// Terminal state.
        source: ConnectionEndedError,
    },
}

/// Failure accessing one stream.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum StreamError {
    /// No stream record remains.
    #[snafu(display("stream is closed"))]
    Closed,
    /// Both directions were aborted or the peer stopped an upload.
    #[snafu(display("stream reset with code {code}"))]
    Reset {
        /// Peer or local reset code.
        code: ErrorCode,
    },
}

/// Failure to open a request.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum OpenRequestError {
    /// Wait failed.
    #[snafu(context(false), display("cannot open a request (wait failed)"))]
    Wait {
        /// Underlying failure.
        source: WaitError,
    },
    /// Only clients can open request streams.
    #[snafu(display("only clients can open request streams"))]
    NotClient,
    /// Cannot open a request while draining.
    #[snafu(display("cannot open a request while draining"))]
    Draining,
    /// Client stream identifiers exhausted.
    #[snafu(display("client stream identifiers exhausted"))]
    StreamIdsExhausted,
}

/// Failure to accept a request.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum AcceptRequestError {
    /// Wait failed.
    #[snafu(context(false), display("cannot accept a request (wait failed)"))]
    Wait {
        /// Underlying failure.
        source: WaitError,
    },
    /// Only servers can accept requests.
    #[snafu(display("only servers can accept requests"))]
    NotServer,
    /// No more requests while draining.
    #[snafu(display("no more requests while draining"))]
    Draining,
}

/// Failure to send a PING.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum PingError {
    /// Connection ended.
    #[snafu(context(false), display("cannot send a PING (connection ended)"))]
    Ended {
        /// Underlying failure.
        source: ConnectionEndedError,
    },
    /// A PING is already outstanding.
    #[snafu(display("a PING is already outstanding"))]
    PingOutstanding,
}

/// Failure to wait for a PING acknowledgement.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum PingAckError {
    /// Wait failed.
    #[snafu(
        context(false),
        display("cannot wait for a PING acknowledgement (wait failed)")
    )]
    Wait {
        /// Underlying failure.
        source: WaitError,
    },
    /// The PING nonce is not tracked.
    #[snafu(display("the PING nonce is not tracked"))]
    UnknownPing,
}

/// Failure to receive a stream event.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum ReceiveError {
    /// Wait failed.
    #[snafu(context(false), display("cannot receive a stream event (wait failed)"))]
    Wait {
        /// Underlying failure.
        source: WaitError,
    },
    /// Stream unavailable.
    #[snafu(
        context(false),
        display("cannot receive a stream event (stream unavailable)")
    )]
    Stream {
        /// Underlying failure.
        source: StreamError,
    },
}

/// Failure to send HEADERS.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum SendHeadersError {
    /// Wait failed.
    #[snafu(context(false), display("cannot send HEADERS (wait failed)"))]
    Wait {
        /// Underlying failure.
        source: WaitError,
    },
    /// Stream unavailable.
    #[snafu(context(false), display("cannot send HEADERS (stream unavailable)"))]
    Stream {
        /// Underlying failure.
        source: StreamError,
    },
    /// Invalid field section.
    #[snafu(context(false), display("cannot send HEADERS (invalid field section)"))]
    Message {
        /// Underlying failure.
        source: MessageError,
    },
}

/// Failure to send DATA.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum SendDataError {
    /// Wait failed.
    #[snafu(context(false), display("cannot send DATA (wait failed)"))]
    Wait {
        /// Underlying failure.
        source: WaitError,
    },
    /// Stream unavailable.
    #[snafu(context(false), display("cannot send DATA (stream unavailable)"))]
    Stream {
        /// Underlying failure.
        source: StreamError,
    },
    /// Invalid body transition.
    #[snafu(context(false), display("cannot send DATA (invalid body transition)"))]
    Body {
        /// Underlying failure.
        source: crate::DataError,
    },
}

/// A handle was requested before the driver claimed its connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Snafu)]
#[snafu(display("connection driver has not been claimed"))]
pub struct DriverUnclaimedError;

/// Application access to one connection. Cloneable when its wrapper is.
#[derive(Clone)]
#[must_use = "use the handle to open, accept or control requests"]
pub struct ConnectionHandle<S: SharedConnection> {
    shared: S,
}
/// Independent ends of one request.
#[must_use = "dropping both ends can cancel an unfinished request"]
pub struct BidirectionalStream<R, W> {
    /// Reads peer events.
    pub receive: R,
    /// Writes local fields and DATA.
    pub send: W,
}
type Request<S> = BidirectionalStream<ReceiveEnd<S>, SendEnd<S>>;
impl<S: SharedConnection> ConnectionHandle<S> {
    /// Attach after [`crate::ConnectionDriver::new`] has claimed this connection.
    /// A completed connection still permits access to its retained summary.
    pub fn new(shared: S) -> Result<Self, DriverUnclaimedError> {
        if !shared.with(|c| c.claimed()) {
            return Err(DriverUnclaimedError);
        }
        Ok(Self { shared })
    }
}
impl<S: SharedConnection + Clone> ConnectionHandle<S> {
    fn stream(&self, id: StreamId) -> Request<S> {
        BidirectionalStream {
            receive: ReceiveEnd {
                handle: self.clone(),
                id,
            },
            send: SendEnd {
                handle: self.clone(),
                id,
            },
        }
    }
    /// Claim stream 1 of a [legacy upgrade](crate::h2c) once across all
    /// handle clones. The client can only receive the response. The server
    /// can only send it. The request was already handled by HTTP/1.1.
    /// Returns None on ordinary connections or after the first claim.
    pub fn take_upgrade_stream(&self) -> Option<Request<S>> {
        let id = self.shared.with(|d| d.take_upgrade())?;
        Some(self.stream(id))
    }
    /// Reserve the next client ID. Initial headers are scheduled in ID
    /// order. Send or cancel older reservations to let later ones start.
    /// Waiting callers take turns in FIFO order. Cancellation passes the
    /// turn on without consuming an identifier.
    pub async fn open_request(&self) -> Result<Request<S>, OpenRequestError> {
        let mut turn = pin!(Turn::new(&self.shared, |c| c.open_queue()));
        let _grant = turn.as_mut().acquire().await;
        Ok(self.stream(wait(&self.shared, Interest::Open, State::open).await?))
    }
    /// Wait for a validated request. Its first event is the request head.
    /// Only the oldest waiter competes for the next request. Cancelling
    /// that waiter lets its successor claim the unconsumed request.
    pub async fn accept_request(&self) -> Result<Request<S>, AcceptRequestError> {
        let mut turn = pin!(Turn::new(&self.shared, |c| c.accept_queue()));
        let _grant = turn.as_mut().acquire().await;
        Ok(self.stream(wait(&self.shared, Interest::Accept, State::accept).await?))
    }
}
impl<S: SharedConnection> ConnectionHandle<S> {
    /// Wait for peer settings. On an upgraded server the HTTP2-Settings
    /// field is effective immediately, before the client's wire preface.
    pub async fn peer_settings(&self) -> Result<PeerSettings, WaitError> {
        if let Some(peer) = self.settings() {
            return Ok(peer);
        }
        wait(&self.shared, Interest::Settings, |s| Ok(s.summary.peer)).await
    }
    /// Latest settings, retained after termination.
    pub fn settings(&self) -> Option<PeerSettings> {
        self.shared.with(|d| d.summary().peer)
    }
    /// Most recent peer shutdown notice.
    pub fn peer_goaway(&self) -> Option<Goaway> {
        self.shared.with(|d| d.summary().goaway)
    }
    /// Retained termination summary.
    pub fn end(&self) -> Option<ConnectionEnd> {
        self.shared.with(|d| d.summary().end)
    }
    /// Refuse new requests and drain existing streams.
    pub fn send_goaway(&self) -> Result<(), ConnectionEndedError> {
        operate(&self.shared, |s| {
            s.goaway();
            Ok(())
        })
    }
    /// Issue one challenge. Use a different nonce for each round trip.
    pub fn send_ping(&self, nonce: [u8; 8]) -> Result<(), PingError> {
        operate(&self.shared, |s| Ok(s.ping(nonce)))?
    }
    /// Wait for a matching acknowledgement, before issuing another challenge.
    pub async fn ping_ack(&self, nonce: [u8; 8]) -> Result<(), PingAckError> {
        wait(&self.shared, Interest::Ping(nonce), |s| {
            if s.pong == Some(nonce) {
                Ok(Some(()))
            } else if s.ping == Some(nonce) {
                Ok(None)
            } else {
                Err(PingAckError::UnknownPing)
            }
        })
        .await
    }
}
/// Exclusive receive end. Dropping it discards unread bytes and returns credit.
#[must_use = "dropping the receive end discards unread events and releases credit"]
pub struct ReceiveEnd<S: SharedConnection> {
    handle: ConnectionHandle<S>,
    id: StreamId,
}
/// Exclusive send end. Dropping an unfinished writer abandons the stream.
/// A queued END_STREAM continues to be sent after the writer is dropped.
#[must_use = "dropping an unfinished send end abandons the stream"]
pub struct SendEnd<S: SharedConnection> {
    handle: ConnectionHandle<S>,
    id: StreamId,
}
macro_rules! end {
    ($name:ident,$read:expr) => {
        impl<S: SharedConnection> $name<S> {
            /// Request stream identifier.
            pub fn id(&self) -> StreamId {
                self.id
            }
            /// The originating connection.
            pub fn connection_handle(&self) -> &ConnectionHandle<S> {
                &self.handle
            }
            /// Abort both directions. An unopened reservation is local only.
            pub fn reset(&mut self, code: ErrorCode) -> Result<(), ConnectionEndedError> {
                operate(&self.handle.shared, |s| {
                    s.reset(self.id, code, true);
                    Ok(())
                })
            }
        }
        impl<S: SharedConnection> Drop for $name<S> {
            fn drop(&mut self) {
                let _ = nitori_sync::unwinding::catch(|| {
                    let result = operate(&self.handle.shared, |s| {
                        s.release(self.id, $read);
                        Ok(())
                    });
                    if $read && result.is_err() {
                        drop(self.handle.shared.with(|d| d.completed().remove(&self.id)))
                    }
                });
            }
        }
    };
}
end!(ReceiveEnd, true);
end!(SendEnd, false);
impl<S: SharedConnection> ReceiveEnd<S> {
    /// Consume one event or return None at END_STREAM.
    pub async fn receive(&mut self) -> Result<Option<Event>, ReceiveError> {
        match wait(&self.handle.shared, Interest::Read(self.id), |s| {
            s.receive(self.id)
        })
        .await
        {
            Err(
                e @ ReceiveError::Wait {
                    source: WaitError::Ended { .. },
                },
            ) => self.handle.shared.with(|d| {
                d.completed()
                    .get_mut(&self.id)
                    .ok_or(e)?
                    .as_mut()
                    .map(|q| q.pop_front())
                    .map_err(|code| StreamError::Reset { code: *code }.into())
            }),
            other => other,
        }
    }
}
impl<S: SharedConnection> SendEnd<S> {
    /// Queue an initial, informational, final or trailing section. Include
    /// pseudo-headers in wire order. An outgoing request with Host must
    /// also carry the corresponding `:authority`. The operation copies fields only
    /// once there is space in the two-item output queue.
    pub async fn send_headers(
        &mut self,
        fields: &[Field],
        end_stream: bool,
    ) -> Result<(), SendHeadersError> {
        wait(&self.handle.shared, Interest::Write(self.id), |s| {
            s.enqueue_headers(self.id, fields, end_stream)
        })
        .await
    }
    /// Copy one application chunk into the queue. A successful return
    /// commits the whole chunk for flow-controlled transmission. Pending
    /// commits nothing. Use bounded chunks to limit local send memory.
    pub async fn send_data(&mut self, bytes: &[u8], end_stream: bool) -> Result<(), SendDataError> {
        wait(&self.handle.shared, Interest::Write(self.id), |s| {
            s.enqueue_data(self.id, bytes, end_stream)
        })
        .await
    }
}
