use crate::{
    ConnectionDriver, ConnectionEnd, ConnectionState, Part, ProtocolError,
    driver::DriverAccess,
    state::{Commit, Input, Output, initial},
};

use core::{
    future::Future,
    pin::{Pin, pin},
    task::{Context, Poll},
};
use kosuzu_wire::Role;
use nitori_call::Receiver;
use nitori_io::{Flush, Read, Write};

/// The failed operation, retaining transport-specific sources.
#[derive(Debug, snafu::Snafu)]
pub enum DriveError<R, W, F> {
    /// Reading the underlying byte stream failed.
    #[snafu(display("transport read failed"))]
    Read {
        /// IO cause.
        source: R,
    },
    /// Writing a frame failed.
    #[snafu(display("transport write failed"))]
    Write {
        /// IO cause.
        source: W,
    },
    /// Flushing the transport failed.
    #[snafu(display("transport flush failed"))]
    Flush {
        /// IO cause.
        source: F,
    },
    /// No capacity for a non-empty write.
    #[snafu(display("transport accepted no bytes"))]
    WriteZero,
    /// An outstanding DATA write requires credit the peer can no longer send.
    #[snafu(display("no further send credit for stream {id:?} after EOF"))]
    CreditAtEof {
        /// A stream blocked on its own or the connection window.
        id: kosuzu_wire::StreamId,
    },
    /// Connection-level protocol failure.
    #[snafu(context(false))]
    #[snafu(display("HTTP/2 connection failed"))]
    Protocol {
        /// Original failure.
        source: ProtocolError,
    },
}

pub(crate) struct Transport<I> {
    io: I,
    input: Input,
    output: Output,
    dirty: bool,
    preface: bool,
    read_eof: bool,
    closing: Option<ProtocolError>,
}
impl<I> Transport<I> {
    pub fn new<P: Part>(io: I, role: Role, part: P) -> Self {
        Self {
            io,
            input: Input::new(role),
            output: initial(role, part).into(),
            dirty: false,
            preface: true,
            read_eof: false,
            closing: None,
        }
    }
}

type Failure<F> = DriveError<<F as Read>::Error, <F as Write<()>>::Error, <F as Flush>::Error>;
type Outcome<F> = Result<ConnectionEnd, Failure<F>>;

impl<I: Receiver + Unpin> Transport<I>
where
    I::Family: Read<Metadata = ()> + Write<(), Report = ()> + Flush,
{
    fn drive<S: ConnectionState<Io = I>>(
        &mut self,
        access: &mut DriverAccess<S>,
        cx: &mut Context<'_>,
    ) -> Poll<Outcome<I::Family>> {
        // Bound work even when both halves are permanently ready. Each
        // iteration attempts both directions, including during backpressure.
        let mut buf = [0; 4096];
        let mut blocked = false;
        for _ in 0..128 {
            let mut progress = false;
            if !blocked && !self.dirty && self.output.bytes.is_empty() && self.closing.is_none() {
                let next = access.operate(|s| {
                    Ok(if let Some(error) = s.failure.take() {
                        let bytes = s.fatal::<S::Parts>(error.code());
                        self.closing = Some(error);
                        bytes.into()
                    } else {
                        s.next_frame::<S::Parts>()
                    })
                });
                match next {
                    Ok(bytes) => self.output = bytes,
                    Err(err) => return Poll::Ready(Ok(err.end)),
                }
            }
            if !blocked && !self.output.bytes.is_empty() {
                let result = access.guarded(|| {
                    let view = pin!(Pin::new(&mut self.io).view());
                    I::Family::poll_write(view, cx, &mut self.output.bytes, &())
                });
                match result {
                    Poll::Pending => {
                        blocked = true;
                        // Re-select unstarted stream frames or credit grants after
                        // processing peer SETTINGS, resets or control frames.
                        if !self.dirty && !matches!(self.output.commit, Commit::Fixed) {
                            self.output = bytes::Bytes::new().into()
                        }
                    }
                    Poll::Ready(Ok(Some(_))) => {
                        progress = true;
                        self.dirty = true;
                        if self.preface && self.output.bytes.is_empty() {
                            self.preface = false;
                            let _ = access.operate(|s| {
                                s.advertised = !s.client() && s.enabled;
                                Ok(())
                            });
                        }
                        let commit = if self.output.bytes.is_empty()
                            || !matches!(self.output.commit, Commit::Credit { .. })
                        {
                            core::mem::replace(&mut self.output.commit, Commit::Fixed)
                        } else {
                            Commit::Fixed
                        };
                        if !matches!(commit, Commit::Fixed) {
                            let _ = access.operate(|s| {
                                s.commit(commit);
                                Ok(())
                            });
                        }
                    }
                    Poll::Ready(Ok(None)) => return Poll::Ready(Err(DriveError::WriteZero)),
                    Poll::Ready(Err(source)) => {
                        return Poll::Ready(Err(DriveError::Write { source }));
                    }
                }
            }
            if !blocked && self.dirty && self.output.bytes.is_empty() {
                let result = access.guarded(|| {
                    let view = pin!(Pin::new(&mut self.io).view());
                    I::Family::poll_flush(view, cx)
                });
                match result {
                    Poll::Pending => blocked = true,
                    Poll::Ready(Ok(())) => {
                        self.dirty = false;
                        progress = true
                    }
                    Poll::Ready(Err(source)) => {
                        return Poll::Ready(Err(DriveError::Flush { source }));
                    }
                }
            }
            if self.output.bytes.is_empty() && !self.dirty {
                if let Some(source) = self.closing.take() {
                    return Poll::Ready(Err(DriveError::Protocol { source }));
                }
                if self.read_eof {
                    let end = access.operate(|s| {
                        Ok(if s.failure.is_some() {
                            None
                        } else if s.output_finished() {
                            Some(Ok(ConnectionEnd::Eof))
                        } else {
                            s.blocked_after_eof()
                                .map(|id| Err(DriveError::CreditAtEof { id }))
                        })
                    });
                    match end {
                        Ok(Some(outcome)) => return Poll::Ready(outcome),
                        Ok(None) => {}
                        Err(err) => return Poll::Ready(Ok(err.end)),
                    }
                }
                if !self.read_eof
                    && access
                        .operate(|s| Ok(s.failure.is_none() && s.drained()))
                        .unwrap_or(false)
                {
                    return Poll::Ready(Ok(ConnectionEnd::Drained));
                }
            }
            if !self.read_eof
                && self.closing.is_none()
                && access.operate(|s| Ok(s.failure.is_none())).unwrap_or(false)
            {
                let read = access.guarded(|| {
                    let view = pin!(Pin::new(&mut self.io).view());
                    I::Family::poll_read(view, cx, &mut buf.as_mut_slice())
                });
                match read {
                    Poll::Pending => {}
                    Poll::Ready(Err(source)) => {
                        return Poll::Ready(Err(DriveError::Read { source }));
                    }
                    Poll::Ready(Ok(None)) => {
                        let complete = match access.operate(|s| {
                            if !self.input.complete(s) || !s.input_finished() {
                                return Ok(false);
                            }
                            s.peer_finished();
                            Ok(true)
                        }) {
                            Ok(complete) => complete,
                            Err(err) => return Poll::Ready(Ok(err.end)),
                        };
                        if !complete {
                            return Poll::Ready(Err(DriveError::Protocol {
                                source: ProtocolError::Truncated,
                            }));
                        }
                        self.read_eof = true;
                        progress = true;
                    }
                    Poll::Ready(Ok(Some(segment))) => {
                        let _ = access.operate(|s| {
                            if let Err(error) =
                                self.input.feed::<S::Parts>(s, &buf[..segment.count.get()])
                            {
                                s.failure = Some(error)
                            }
                            Ok(())
                        });
                        progress = true;
                    }
                }
            }
            if !progress {
                return Poll::Pending;
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}
impl<S: ConnectionState> Unpin for ConnectionDriver<S> where S::Io: Unpin {}
impl<S: ConnectionState> Future for ConnectionDriver<S>
where
    S::Io: Receiver + Unpin,
    <S::Io as Receiver>::Family: Read<Metadata = ()> + Write<(), Report = ()> + Flush,
{
    type Output = Outcome<<S::Io as Receiver>::Family>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if let Some(end) = this.access.register(cx.waker().clone()) {
            this.transport = None;
            return Poll::Ready(Ok(end));
        }
        let transport = this
            .transport
            .as_mut()
            .expect("live driver owns the transport");
        let result = transport.drive(&mut this.access, cx);
        if let Poll::Ready(ref outcome) = result {
            let end = match outcome {
                Ok(end) => *end,
                Err(DriveError::Protocol { source }) => ConnectionEnd::Failed(source.code()),
                Err(_) => ConnectionEnd::Transport,
            };
            this.access.finish(end);
            this.transport = None;
        }
        result
    }
}
