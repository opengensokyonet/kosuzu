use crate::{
    Buf, ErrorCode, FrameHeader, FrameType as T, Part, Role, Scope, StreamId,
    flags::*,
    settings::{SettingError, Settings},
};
use core::num::NonZeroU32;
use snafu::{ResultExt, Snafu, ensure};

/// Contents of a received frame. Consult the header for END_STREAM,
/// END_HEADERS and ACK. Fragments exclude optional fields and padding.
#[derive(Clone, Copy, Debug)]
pub enum Payload<'a> {
    /// Application data.
    Data(&'a [u8]),
    /// Compressed field block fragment.
    Headers(&'a [u8]),
    /// Deprecated priority information was checked and discarded.
    Priority,
    /// Reason for resetting a stream.
    RstStream(ErrorCode),
    /// Parameters in wire order. ACK has an empty list.
    Settings(Settings<'a>),
    /// Server push request.
    PushPromise {
        /// Nonzero even identifier.
        promised_stream_id: StreamId,
        /// Compressed request field block fragment.
        fragment: &'a [u8],
    },
    /// Opaque eight-octet challenge or response.
    Ping([u8; 8]),
    /// Connection shutdown information.
    Goaway {
        /// Last peer-initiated stream that might have been acted on.
        last_stream_id: StreamId,
        /// Reason for shutdown.
        error_code: ErrorCode,
        /// Untrusted diagnostic bytes.
        debug_data: &'a [u8],
    },
    /// Increase in the connection or stream flow-control window.
    WindowUpdate(NonZeroU32),
    /// Next fragment of the current field block.
    Continuation(&'a [u8]),
    /// Discarded extension. The header retains its type and length.
    Unknown,
}

/// A protocol violation in a complete frame. The next byte is a frame boundary.
#[derive(Debug, Snafu)]
#[snafu(display("invalid payload for {header:?}"))]
pub struct PayloadError {
    /// Offending envelope.
    pub header: FrameHeader,
    /// Specific rule that failed.
    pub source: ViolationError,
}
impl PayloadError {
    /// HTTP/2 response code, preserving the distinction between the size
    /// of a frame and the maximum size advertised in a setting.
    pub fn error_code(&self) -> ErrorCode {
        match &self.source {
            ViolationError::FixedLength { .. }
            | ViolationError::MissingField { .. }
            | ViolationError::AckPayload
            | ViolationError::PartialSetting => ErrorCode::FRAME_SIZE_ERROR,
            ViolationError::Setting { source } => source.error_code(),
            _ => ErrorCode::PROTOCOL_ERROR,
        }
    }
    /// RFC 9113 §§6.3, 6.9 and the legacy self-dependency rule.
    pub fn scope(&self) -> Scope {
        match self.source {
            ViolationError::FixedLength { .. } if self.header.kind() == T::PRIORITY => {
                Scope::Stream(self.header.stream_id())
            }
            ViolationError::SelfDependency { .. } => Scope::Stream(self.header.stream_id()),
            ViolationError::ZeroIncrement if !self.header.stream_id().is_zero() => {
                Scope::Stream(self.header.stream_id())
            }
            _ => Scope::Connection,
        }
    }
}

/// A frame-specific violation of RFC 9113 §6.
#[derive(Debug, Snafu)]
pub enum ViolationError {
    /// Stream-specific frame addressed to stream zero.
    #[snafu(display("missing stream identifier"))]
    MissingStream,
    /// Control frame addressed to a stream.
    #[snafu(display("expected stream zero"))]
    UnexpectedStream,
    /// Fixed-length payload of the wrong size.
    #[snafu(display("expected exactly {expected} payload bytes"))]
    FixedLength {
        /// Required octets.
        expected: usize,
    },
    /// Not enough space for mandatory fields implied by the type and flags.
    #[snafu(display("expected at least {minimum} payload bytes"))]
    MissingField {
        /// Minimum before padding.
        minimum: usize,
    },
    /// Padding runs into mandatory fields.
    #[snafu(display("padding of {length} bytes exceeds available space"))]
    Padding {
        /// Pad Length byte.
        length: u8,
    },
    /// Legacy priority signal depending on the same stream. For HEADERS,
    /// retain the original payload and process the field block even after
    /// resetting the stream (RFC 9113 §4.3).
    #[snafu(display("stream depends on itself"))]
    SelfDependency {
        /// Range within the original payload to pass to HPACK for HEADERS.
        /// Standalone PRIORITY frames have no field block.
        fragment: Option<core::ops::Range<usize>>,
    },
    /// SETTINGS with ACK must be empty.
    #[snafu(display("SETTINGS acknowledgement carries a payload"))]
    AckPayload,
    /// SETTINGS consists of six-octet pairs.
    #[snafu(display("partial SETTINGS parameter"))]
    PartialSetting,
    /// A claimed setting has an invalid value.
    #[snafu(display("invalid SETTINGS parameter"))]
    Setting {
        /// Specific parameter error.
        source: SettingError,
    },
    /// Only servers initiate push.
    #[snafu(display("client sent PUSH_PROMISE"))]
    ClientPush,
    /// PUSH_PROMISE must be associated with a client request.
    #[snafu(display("push on a server-initiated stream"))]
    PushOnServerStream,
    /// The reserved stream must be server-initiated.
    #[snafu(display("invalid promised stream {id:?}"))]
    PromisedStream {
        /// Identifier after ignoring the reserved bit.
        id: StreamId,
    },
    /// WINDOW_UPDATE must increase the window.
    #[snafu(display("zero window increment"))]
    ZeroIncrement,
}

pub(super) fn parse<P: Part>(
    header: FrameHeader,
    body: &[u8],
    sender: Role,
) -> Result<Payload<'_>, PayloadError> {
    parse_fields::<P>(header, body, sender).context(PayloadSnafu { header })
}

fn parse_fields<P: Part>(
    header: FrameHeader,
    mut body: &[u8],
    sender: Role,
) -> Result<Payload<'_>, ViolationError> {
    let stream = header.stream_id();
    let kind = header.kind();
    let flags = header.flags();
    match kind {
        T::SETTINGS | T::PING | T::GOAWAY => ensure!(stream.is_zero(), UnexpectedStreamSnafu),
        T::WINDOW_UPDATE => {}
        _ if kind.is_known() => ensure!(!stream.is_zero(), MissingStreamSnafu),
        _ => return Ok(Payload::Unknown),
    }

    let length = body.len();
    let exact = |expected| {
        if length == expected {
            Ok(())
        } else {
            FixedLengthSnafu { expected }.fail()
        }
    };
    let minimum = |minimum| {
        if length >= minimum {
            Ok(())
        } else {
            MissingFieldSnafu { minimum }.fail()
        }
    };
    let dependency = |bytes: &mut &[u8], fragment| {
        // The most significant bit is Exclusive, not part of the identifier.
        ensure!(
            StreamId::from_wire(bytes.get_u32()) != stream,
            SelfDependencySnafu { fragment }
        );
        bytes.advance(1);
        Ok(())
    };
    Ok(match kind {
        T::DATA | T::HEADERS | T::PUSH_PROMISE => {
            let padded = flags & PADDED != 0;
            let prefix = match kind {
                T::HEADERS if flags & PRIORITY != 0 => 5,
                T::PUSH_PROMISE => 4,
                _ => 0,
            };
            minimum(usize::from(padded) + prefix)?;
            if padded {
                let length = body.get_u8();
                ensure!(
                    usize::from(length) <= body.len() - prefix,
                    PaddingSnafu { length }
                );
                body = &body[..body.len() - usize::from(length)];
            }
            match kind {
                T::DATA => Payload::Data(body),
                T::HEADERS => {
                    if prefix != 0 {
                        let start = usize::from(padded) + prefix;
                        let end = start + (body.len() - prefix);
                        dependency(&mut body, Some(start..end))?;
                    }
                    Payload::Headers(body)
                }
                _ => {
                    ensure!(sender == Role::Server, ClientPushSnafu);
                    ensure!(stream.is_client(), PushOnServerStreamSnafu);
                    let id = StreamId::from_wire(body.get_u32());
                    ensure!(id.is_server(), PromisedStreamSnafu { id });
                    Payload::PushPromise {
                        promised_stream_id: id,
                        fragment: body,
                    }
                }
            }
        }
        T::PRIORITY => {
            exact(5)?;
            dependency(&mut body, None)?;
            Payload::Priority
        }
        T::RST_STREAM => {
            exact(4)?;
            Payload::RstStream(ErrorCode::new(body.get_u32()))
        }
        T::SETTINGS => {
            ensure!(flags & ACK == 0 || length == 0, AckPayloadSnafu);
            let (entries, remainder) = body.as_chunks::<6>();
            ensure!(remainder.is_empty(), PartialSettingSnafu);
            Payload::Settings(Settings::from_entries::<P>(entries, sender).context(SettingSnafu)?)
        }
        T::PING => {
            exact(8)?;
            let mut opaque = [0; 8];
            opaque.copy_from_slice(body);
            Payload::Ping(opaque)
        }
        T::GOAWAY => {
            minimum(8)?;
            Payload::Goaway {
                last_stream_id: StreamId::from_wire(body.get_u32()),
                error_code: ErrorCode::new(body.get_u32()),
                debug_data: body,
            }
        }
        T::WINDOW_UPDATE => {
            exact(4)?;
            let Some(n) = NonZeroU32::new(body.get_u32() & 0x7fff_ffff) else {
                return ZeroIncrementSnafu.fail();
            };
            Payload::WindowUpdate(n)
        }
        T::CONTINUATION => Payload::Continuation(body),
        _ => Payload::Unknown,
    })
}
