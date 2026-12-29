//! HTTP/2 error codes ([RFC 9113 §7]).
//!
//! [RFC 9113 §7]: https://www.rfc-editor.org/rfc/rfc9113.html#section-7

use core::fmt;

/// A 32-bit code carried in RST_STREAM or GOAWAY.
///
/// Unknown codes retain their wire values and trigger no special behavior.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ErrorCode(u32);

impl ErrorCode {
    /// Graceful shutdown or another condition without an error.
    pub const NO_ERROR: Self = Self(0x00);
    /// A protocol violation with no more specific error code.
    pub const PROTOCOL_ERROR: Self = Self(0x01);
    /// An unexpected internal failure.
    pub const INTERNAL_ERROR: Self = Self(0x02);
    /// The peer violated flow control.
    pub const FLOW_CONTROL_ERROR: Self = Self(0x03);
    /// The peer failed to acknowledge SETTINGS in time.
    pub const SETTINGS_TIMEOUT: Self = Self(0x04);
    /// A frame arrived after the sending side of the stream closed.
    pub const STREAM_CLOSED: Self = Self(0x05);
    /// A frame had an invalid size.
    pub const FRAME_SIZE_ERROR: Self = Self(0x06);
    /// The endpoint refused the stream before application processing.
    pub const REFUSED_STREAM: Self = Self(0x07);
    /// The endpoint no longer needs the stream.
    pub const CANCEL: Self = Self(0x08);
    /// The endpoint could not maintain the field compression context.
    pub const COMPRESSION_ERROR: Self = Self(0x09);
    /// A tunnel established by CONNECT closed abnormally.
    pub const CONNECT_ERROR: Self = Self(0x0a);
    /// The peer's behavior may generate excessive load.
    pub const ENHANCE_YOUR_CALM: Self = Self(0x0b);
    /// The transport fails to meet minimum security requirements.
    pub const INADEQUATE_SECURITY: Self = Self(0x0c);
    /// The endpoint requires HTTP/1.1.
    pub const HTTP_1_1_REQUIRED: Self = Self(0x0d);

    /// Constructs a code from any wire value.
    pub const fn new(value: u32) -> Self {
        Self(value)
    }

    /// The value on the wire.
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl From<u32> for ErrorCode {
    fn from(value: u32) -> Self {
        Self::new(value)
    }
}

impl From<ErrorCode> for u32 {
    fn from(code: ErrorCode) -> Self {
        code.get()
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:#04x}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_in_rfc_order() {
        let codes = [
            ErrorCode::NO_ERROR,
            ErrorCode::PROTOCOL_ERROR,
            ErrorCode::INTERNAL_ERROR,
            ErrorCode::FLOW_CONTROL_ERROR,
            ErrorCode::SETTINGS_TIMEOUT,
            ErrorCode::STREAM_CLOSED,
            ErrorCode::FRAME_SIZE_ERROR,
            ErrorCode::REFUSED_STREAM,
            ErrorCode::CANCEL,
            ErrorCode::COMPRESSION_ERROR,
            ErrorCode::CONNECT_ERROR,
            ErrorCode::ENHANCE_YOUR_CALM,
            ErrorCode::INADEQUATE_SECURITY,
            ErrorCode::HTTP_1_1_REQUIRED,
        ];
        for (value, code) in (0u32..).zip(codes) {
            assert_eq!(code.get(), value);
        }
    }

    #[test]
    fn unknown_codes_keep_all_bits() {
        for value in [0x0e, 0x8000_0000, u32::MAX] {
            assert_eq!(ErrorCode::new(value).get(), value);
        }
    }
}
