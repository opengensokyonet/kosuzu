//! The fixed prefix of the HTTP/2 client connection preface ([RFC 9113 §3.4]).
//!
//! [RFC 9113 §3.4]: https://www.rfc-editor.org/rfc/rfc9113.html#section-3.4

use crate::{Buf, error_code::ErrorCode};
use snafu::Snafu;

/// The 24 octets a client sends before its initial SETTINGS frame.
pub const CLIENT_CONNECTION_PREFACE: &[u8; 24] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

/// The first byte that differs from [`CLIENT_CONNECTION_PREFACE`].
///
/// ```compile_fail,E0616
/// fn overwrite(error: &mut kosuzu_wire::preface::PrefaceMismatchError) {
///     error.offset = 0;
/// }
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Snafu)]
#[snafu(display("unexpected client preface byte {received:#04x} at offset {offset}"))]
pub struct PrefaceMismatchError {
    offset: usize,
    received: u8,
}
impl PrefaceMismatchError {
    /// Zero-based index of the differing byte within the client preface.
    pub const fn offset(&self) -> usize {
        self.offset
    }
    /// The received byte, distinct from the expected byte at [`Self::offset`].
    pub const fn received(&self) -> u8 {
        self.received
    }
}

/// The client sent an invalid or incomplete connection prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum PrefaceError {
    /// The first octet that differed from [`CLIENT_CONNECTION_PREFACE`].
    #[snafu(transparent)]
    Mismatch {
        /// Position and actual byte of the first mismatch.
        source: PrefaceMismatchError,
    },
    /// The connection ended before the entire prefix arrived.
    #[non_exhaustive]
    #[snafu(display("client preface ended after {matched} matching bytes"))]
    Truncated {
        /// The number of matching octets received.
        matched: usize,
    },
}

impl PrefaceError {
    /// The connection error code required by RFC 9113 §3.4.
    pub const fn error_code(&self) -> ErrorCode {
        ErrorCode::PROTOCOL_ERROR
    }
}

/// An incremental matcher for [`CLIENT_CONNECTION_PREFACE`].
///
/// The caller checks the initial SETTINGS frame separately. After a failure,
/// [`Self::feed`] and [`Self::finish`] repeat the first error without consuming input.
#[derive(Debug)]
pub struct Preface {
    matched: Result<usize, PrefaceError>,
}

impl Preface {
    /// Starts at the first octet of the client connection preface.
    pub const fn new() -> Self {
        Self { matched: Ok(0) }
    }

    /// Maximum number of prefix bytes still accepted. Returns zero after
    /// completion or failure. Use [`Self::finish`] to distinguish them.
    pub const fn remaining(&self) -> usize {
        match self.matched {
            Ok(matched) => CLIENT_CONNECTION_PREFACE.len() - matched,
            Err(_) => 0,
        }
    }

    /// Consumes up to the end of the prefix or the first mismatch, inclusive.
    ///
    /// Returns `true` once the prefix is complete, leaving all following bytes
    /// in `input`. A result of `false` means more input is needed.
    pub fn feed(&mut self, input: &mut (impl Buf + ?Sized)) -> Result<bool, PrefaceError> {
        let mut offset = self.matched?;
        while let Some(&expected) = CLIENT_CONNECTION_PREFACE.get(offset) {
            if !input.has_remaining() {
                return Ok(false);
            }
            let received = input.get_u8();
            if received != expected {
                let error = PrefaceError::Mismatch {
                    source: PrefaceMismatchError { offset, received },
                };
                self.matched = Err(error);
                return Err(error);
            }
            offset += 1;
            self.matched = Ok(offset);
        }
        Ok(true)
    }

    /// Signals end of input and rejects any incomplete prefix.
    pub fn finish(&mut self) -> Result<(), PrefaceError> {
        let matched = self.matched?;
        if matched != CLIENT_CONNECTION_PREFACE.len() {
            let error = PrefaceError::Truncated { matched };
            self.matched = Err(error);
            return Err(error);
        }
        Ok(())
    }
}

impl Default for Preface {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SETTINGS: &[u8] = &[0, 0, 0, 4, 0, 0, 0, 0, 0];

    #[test]
    fn every_split_leaves_the_initial_settings_frame_intact() {
        let prefix = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
        for split in 0..=prefix.len() {
            let mut preface = Preface::new();
            let (mut first, rest) = prefix.split_at(split);
            assert_eq!(preface.feed(&mut first), Ok(split == prefix.len()));
            assert!(first.is_empty());
            let (head, tail) = rest.split_at(rest.len() / 2);
            let mut input = head.chain(tail).chain(SETTINGS);
            assert_eq!(preface.feed(&mut input), Ok(true));
            assert_eq!(preface.finish(), Ok(()));
            assert_eq!(preface.feed(&mut input), Ok(true));
            assert_eq!(input.chunk(), SETTINGS);
        }
    }

    #[test]
    fn single_octets_and_empty_inputs_preserve_progress() {
        const INITIAL: usize = Preface::new().remaining();
        assert_eq!(INITIAL, 24);
        let mut preface = Preface::new();
        for (offset, byte) in CLIENT_CONNECTION_PREFACE.iter().enumerate() {
            assert_eq!(preface.feed(&mut &[][..]), Ok(false));
            assert_eq!(preface.remaining(), INITIAL - offset);
            let mut input = core::slice::from_ref(byte);
            assert_eq!(
                preface.feed(&mut input),
                Ok(offset + 1 == CLIENT_CONNECTION_PREFACE.len())
            );
            assert!(input.is_empty());
            assert_eq!(preface.remaining(), INITIAL - offset - 1);
        }
        assert_eq!(preface.finish(), Ok(()));
        assert_eq!(preface.remaining(), 0);
    }

    #[test]
    fn mismatch_consumes_only_through_the_offending_octet() {
        for offset in 0..CLIENT_CONNECTION_PREFACE.len() {
            let mut bytes = *CLIENT_CONNECTION_PREFACE;
            bytes[offset] ^= 0xff;
            let mut input = bytes.as_slice();
            let mut preface = Preface::new();
            let error = preface.feed(&mut input).unwrap_err();
            assert_eq!(preface.remaining(), 0);
            assert_eq!(error.error_code(), ErrorCode::PROTOCOL_ERROR);
            let PrefaceError::Mismatch { source } = error else {
                panic!()
            };
            assert_eq!(source.offset(), offset);
            assert_eq!(source.received(), bytes[offset]);
            assert_eq!(input, &bytes[offset + 1..]);
            assert_eq!(preface.feed(&mut input), Err(error));
            assert_eq!(input, &bytes[offset + 1..]);
            assert_eq!(preface.finish(), Err(error));
        }
    }

    #[test]
    fn premature_end_is_permanent_at_every_offset() {
        for matched in 0..CLIENT_CONNECTION_PREFACE.len() {
            let mut preface = Preface::new();
            let (mut first, mut rest) = CLIENT_CONNECTION_PREFACE.split_at(matched);
            assert_eq!(preface.feed(&mut first), Ok(false));
            let error = preface.finish().unwrap_err();
            assert_eq!(preface.remaining(), 0);
            assert_eq!(error.error_code(), ErrorCode::PROTOCOL_ERROR);
            assert_eq!(error, PrefaceError::Truncated { matched });
            assert_eq!(preface.feed(&mut rest), Err(error));
            assert_eq!(rest, &CLIENT_CONNECTION_PREFACE[matched..]);
            assert_eq!(preface.finish(), Err(error));
        }
    }
}
