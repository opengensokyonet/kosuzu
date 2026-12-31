//! The nine-octet envelope of RFC 9113 §§4.1–4.2.
use crate::{Buf, BufMut, CapacityError, ErrorCode, StreamId};
use snafu::{Snafu, ensure};

/// A value of SETTINGS_MAX_FRAME_SIZE.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct MaxFrameSize(u32);

/// Invalid SETTINGS_MAX_FRAME_SIZE, a connection PROTOCOL_ERROR.
///
/// ```compile_fail,E0616
/// fn overwrite(error: &mut kosuzu_wire::header::MaxFrameSizeError) {
///     error.value = 0;
/// }
/// ```
#[derive(Debug, Snafu)]
#[snafu(display("maximum frame size {value} outside 16384..=16777215"))]
pub struct MaxFrameSizeError {
    value: u32,
}
impl MaxFrameSizeError {
    /// Rejected setting.
    pub const fn value(&self) -> u32 {
        self.value
    }
}

impl MaxFrameSize {
    /// Initial and minimum permitted size in octets.
    pub const MIN: Self = Self(16384);
    /// Largest 24-bit length.
    pub const MAX: Self = Self(0xff_ffff);
    /// Check the inclusive range defined by §6.5.2.
    pub fn new(value: u32) -> Result<Self, MaxFrameSizeError> {
        ensure!(
            (Self::MIN.0..=Self::MAX.0).contains(&value),
            MaxFrameSizeSnafu { value }
        );
        Ok(Self(value))
    }
    /// Maximum payload length in octets.
    pub const fn get(self) -> u32 {
        self.0
    }
}
impl Default for MaxFrameSize {
    fn default() -> Self {
        Self::MIN
    }
}

/// Flags defined in RFC 9113 §6.
pub mod flags {
    /// Last DATA or HEADERS on the sending side.
    pub const END_STREAM: u8 = 1;
    /// SETTINGS or PING acknowledgement.
    pub const ACK: u8 = 1;
    /// Last fragment of a field block.
    pub const END_HEADERS: u8 = 4;
    /// A Pad Length byte is present.
    pub const PADDED: u8 = 8;
    /// HEADERS includes a deprecated stream dependency and weight.
    pub const PRIORITY: u8 = 0x20;
}

/// Open frame type registry. Unknown types retain their numeric value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FrameType(pub u8);

macro_rules! frame_types {
    ($($name:ident = $id:literal => $mask:expr;)+) => {
        impl FrameType {
            $(#[doc = concat!("RFC 9113 ",stringify!($name)," frame.")]
              pub const $name:Self=Self($id);)+
            /// Whether the payload has a layout defined by RFC 9113.
            pub const fn is_known(self)->bool{ matches!(self,$(Self::$name)|+) }
            const fn mask(self)->u8 {
                match self {
                    $(Self::$name => $mask,)+
                    // Extensions assign their own flags.
                    _ => 0xff,
                }
            }
        }
    };
}
use flags::*;
frame_types! {
    DATA=0 => END_STREAM|PADDED;
    HEADERS=1 => END_STREAM|END_HEADERS|PADDED|PRIORITY;
    PRIORITY=2 => 0;
    RST_STREAM=3 => 0;
    SETTINGS=4 => ACK;
    PUSH_PROMISE=5 => END_HEADERS|PADDED;
    PING=6 => ACK;
    GOAWAY=7 => 0;
    WINDOW_UPDATE=8 => 0;
    CONTINUATION=9 => END_HEADERS;
}

/// An envelope exceeding the configured or representable length.
///
/// ```compile_fail,E0616
/// fn overwrite(error: &mut kosuzu_wire::header::FrameSizeError) {
///     error.length = 0;
/// }
/// ```
#[derive(Debug, Snafu)]
#[snafu(display("payload of {length} octets exceeds {limit:?}"))]
pub struct FrameSizeError {
    length: usize,
    limit: MaxFrameSize,
}
impl FrameSizeError {
    /// Number of payload bytes.
    pub const fn length(&self) -> usize {
        self.length
    }
    /// Configured maximum.
    pub const fn limit(&self) -> MaxFrameSize {
        self.limit
    }
    pub(crate) fn check(length: usize, limit: MaxFrameSize) -> Result<(), Self> {
        ensure!(
            length <= limit.get() as usize,
            FrameSizeSnafu { length, limit }
        );
        Ok(())
    }
    /// RFC 9113 §4.2. This codec rejects oversized frames at connection scope.
    pub const fn error_code(&self) -> ErrorCode {
        ErrorCode::FRAME_SIZE_ERROR
    }
}

/// Failure to read a complete frame header from memory.
#[derive(Debug, Snafu)]
pub enum DecodeHeaderError {
    /// The cursor is unchanged.
    #[snafu(display("only {available} of 9 header bytes available"))]
    Truncated {
        /// Octets available in the source.
        available: usize,
    },
    /// The header was consumed, leaving the entire payload unread.
    #[snafu(transparent)]
    Size {
        /// Length and limit.
        source: FrameSizeError,
    },
}

/// The first frame in a connection preface must be non-ACK SETTINGS.
#[derive(Debug, Snafu)]
pub enum InitialSettingsError {
    /// A different frame arrived first.
    #[snafu(display("expected initial SETTINGS, got {kind:?}"))]
    UnexpectedFrame {
        /// Received frame type.
        kind: FrameType,
    },
    /// An acknowledgement cannot provide the initial settings.
    #[snafu(display("initial SETTINGS is an acknowledgement"))]
    Acknowledgement,
}
impl InitialSettingsError {
    /// Invalid preface, RFC 9113 §3.4.
    pub const fn error_code(&self) -> ErrorCode {
        ErrorCode::PROTOCOL_ERROR
    }
}

/// A size-checked envelope. Frame-specific rules are checked by [`crate::Codec`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameHeader {
    length: u32,
    kind: FrameType,
    flags: u8,
    stream_id: StreamId,
}
impl FrameHeader {
    /// Encoded header size, excluded from the length field.
    pub const LEN: usize = 9;
    /// Check the length and clear flags unused by the standard frame type.
    pub fn new(
        length: usize,
        kind: FrameType,
        flags: u8,
        stream_id: StreamId,
        limit: MaxFrameSize,
    ) -> Result<Self, FrameSizeError> {
        FrameSizeError::check(length, limit)?;
        Ok(Self {
            length: length as u32,
            kind,
            flags: flags & kind.mask(),
            stream_id,
        })
    }
    /// Read a header across chunks. Ignore the reserved bit.
    pub fn decode(
        input: &mut (impl Buf + ?Sized),
        limit: MaxFrameSize,
    ) -> Result<Self, DecodeHeaderError> {
        let available = input.remaining();
        ensure!(available >= Self::LEN, TruncatedSnafu { available });
        let length = input.get_uint(3) as usize;
        let kind = FrameType(input.get_u8());
        let flags = input.get_u8();
        let stream_id = StreamId::from_wire(input.get_u32());
        Ok(Self::new(length, kind, flags, stream_id, limit)?)
    }
    /// Write the header with the reserved bit cleared.
    pub fn encode(self, out: &mut (impl BufMut + ?Sized)) -> Result<(), CapacityError> {
        CapacityError::check(out, Self::LEN)?;
        self.put(out);
        Ok(())
    }
    pub(crate) fn put(self, out: &mut (impl BufMut + ?Sized)) {
        out.put_uint(self.length.into(), 3);
        out.put_u8(self.kind.0);
        out.put_u8(self.flags);
        out.put_u32(self.stream_id.get());
    }
    /// Check the type and ACK bit of the first frame in either direction.
    /// The frame still needs normal payload validation.
    pub fn check_initial_settings(self) -> Result<(), InitialSettingsError> {
        ensure!(
            self.kind == FrameType::SETTINGS,
            UnexpectedFrameSnafu { kind: self.kind }
        );
        ensure!(self.flags & ACK == 0, AcknowledgementSnafu);
        Ok(())
    }
    /// Payload octets, including padding and deprecated fields.
    pub const fn length(self) -> usize {
        self.length as usize
    }
    /// Frame type.
    pub const fn kind(self) -> FrameType {
        self.kind
    }
    /// Defined flag bits or the raw flags of an extension.
    pub const fn flags(self) -> u8 {
        self.flags
    }
    /// Affected stream or zero for connection control.
    pub const fn stream_id(self) -> StreamId {
        self.stream_id
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn segmented_buffers_at_every_header_boundary() {
        let bytes = [0x0a, 0xbc, 0xde, 0xff, 0xde, 0x72, 0x34, 0x56, 0x78];
        for boundary in 0..=9 {
            let (first, second) = bytes.split_at(boundary);
            let mut source = first.chain(second).chain(&b"tail"[..]);
            let header = FrameHeader::decode(&mut source, MaxFrameSize::MAX).unwrap();
            assert_eq!(header.length(), 0x0a_bcde);
            assert_eq!(header.stream_id().get(), 0x7234_5678);
            assert_eq!(source.chunk(), b"tail");
            let mut out = [0; 9];
            let (a, b) = out.split_at_mut(boundary);
            header.encode(&mut a.chain_mut(b)).unwrap();
            assert_eq!(bytes, out);
        }
    }
}
