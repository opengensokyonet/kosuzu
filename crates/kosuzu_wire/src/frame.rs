//! One frame at a time, without connection state or HPACK processing.
use crate::{
    FrameHeader, FrameType, MaxFrameSize, Part, Role, StreamId,
    header::{DecodeHeaderError, FrameSizeError},
    settings::SendSettingError,
};
use core::marker::PhantomData;
use nitori_bytes::SplitTo;
use snafu::{ResultExt, Snafu};

mod outgoing;
mod payload;
pub use outgoing::Outgoing;
pub use payload::{Payload, PayloadError, ViolationError};

/// An incoming frame. Unknown types have no retained body.
#[derive(Debug, Clone, Copy)]
pub struct Frame<'a> {
    /// Envelope, including the entire flow-controlled length of DATA.
    pub header: FrameHeader,
    /// Interpreted payload.
    pub payload: Payload<'a>,
}

/// Failure reading a frame from an in-memory slice.
#[derive(Debug, Snafu)]
pub enum DecodeError {
    /// Failure before reading any payload.
    #[snafu(display("invalid frame header"))]
    Header {
        /// Truncation or size violation.
        source: DecodeHeaderError,
    },
    /// Insufficient payload bytes.
    #[snafu(display("only {available} bytes for {header:?}"))]
    Truncated {
        /// The complete header.
        header: FrameHeader,
        /// Octets following the header.
        available: usize,
    },
    /// A complete frame failed validation.
    #[snafu(transparent)]
    Payload {
        /// Violated rule and error scope.
        source: PayloadError,
    },
}

/// Failure before any outgoing bytes are committed.
#[derive(Debug, Snafu)]
pub enum PrepareError {
    /// Payload exceeds the receiver's limit.
    #[snafu(transparent)]
    Size {
        /// Length and configured limit.
        source: FrameSizeError,
    },
    /// The frame is invalid.
    #[snafu(transparent)]
    Payload {
        /// Violated rule.
        source: PayloadError,
    },
    /// Sender-specific setting restrictions.
    #[snafu(transparent)]
    Setting {
        /// Violated advertising rule.
        source: SendSettingError,
    },
}

/// One sender's frame codec. The type parameter selects optional settings.
#[derive(Clone, Copy, Debug)]
pub struct Codec<P = ()> {
    sender: Role,
    limit: MaxFrameSize,
    parts: PhantomData<fn() -> P>,
}
impl Codec {
    /// The six RFC 9113 settings and the initial frame size.
    pub fn new(sender: Role) -> Self {
        Self {
            sender,
            limit: MaxFrameSize::default(),
            parts: PhantomData,
        }
    }
}
impl<P: Part> Codec<P> {
    /// Add a static settings part. Overlapping claims cannot be instantiated.
    ///
    /// ```compile_fail,E0080
    /// use kosuzu_wire::{Codec,Role,ExtendedConnect};
    /// let _ = Codec::new(Role::Server).with(ExtendedConnect).with(ExtendedConnect);
    /// ```
    #[must_use = "use the returned codec to enable the settings part"]
    pub fn with<Q: Part>(self, _part: Q) -> Codec<(P, Q)> {
        const {
            let _ = <(P, Q)>::SETTINGS;
        }
        Codec {
            sender: self.sender,
            limit: self.limit,
            parts: PhantomData,
        }
    }
    /// Set the receiver's negotiated limit.
    #[must_use = "use the returned codec to enforce the negotiated limit"]
    pub fn with_max_frame_size(mut self, limit: MaxFrameSize) -> Self {
        self.limit = limit;
        self
    }
    /// Maximum payload bytes accepted or sent.
    pub const fn max_frame_size(&self) -> MaxFrameSize {
        self.limit
    }

    /// Borrow one frame, consuming nothing on short input or header failure.
    /// Complete frames, including rejected payloads, are consumed in full.
    pub fn decode<'a>(&self, input: &mut &'a [u8]) -> Result<Option<Frame<'a>>, DecodeError> {
        if input.is_empty() {
            return Ok(None);
        }
        let mut cursor = *input;
        let header = FrameHeader::decode(&mut cursor, self.limit).context(HeaderSnafu)?;
        let result = self.parse(header, &mut cursor);
        if matches!(result, Ok(_) | Err(DecodeError::Payload { .. })) {
            *input = cursor;
        }
        result.map(Some)
    }

    /// Parse one payload after its nine-byte header has already been consumed.
    ///
    /// Recheck the advertised length against this codec's limit. On a size
    /// error or short input the cursor stays unchanged. Otherwise consume
    /// exactly [`FrameHeader::length`] bytes, even for an unknown frame or
    /// a rejected payload. The returned frame borrows only that prefix.
    pub fn parse<'a>(
        &self,
        header: FrameHeader,
        input: &mut &'a [u8],
    ) -> Result<Frame<'a>, DecodeError> {
        FrameSizeError::check(header.length(), self.limit)
            .map_err(DecodeHeaderError::from)
            .context(HeaderSnafu)?;
        let available = input.len();
        let Ok(body) = SplitTo::split_to(input, header.length()) else {
            return TruncatedSnafu { header, available }.fail();
        };
        let payload = payload::parse::<P>(header, body, self.sender)?;
        Ok(Frame { header, payload })
    }

    /// Validate a wire-format payload and derive the length before writing.
    /// On output, standard frame flags, reserved bits and padding are normalized.
    /// The caller determines the flag semantics of nonstandard frame types.
    pub fn prepare<'a>(
        &self,
        kind: FrameType,
        flags: u8,
        stream_id: StreamId,
        body: &'a [u8],
    ) -> Result<Outgoing<'a>, PrepareError> {
        let header = FrameHeader::new(body.len(), kind, flags, stream_id, self.limit)?;
        if let Payload::Settings(settings) = payload::parse::<P>(header, body, self.sender)? {
            settings.check_send()?;
        }
        Ok(Outgoing::new(header, body))
    }
}
