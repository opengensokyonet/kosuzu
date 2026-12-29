//! Frame operations on `nitori_io` byte streams. Import the generated
//! `*HostExt` traits for methods on executors, or `*Ext` inside a call.
//!
//! All operations wait only on the underlying IO. Use generated `sync_*`
//! methods only with always-ready hosts. Pending there panics. Dropping
//! an operation never rolls back committed bytes. Discard the connection
//! after cancellation unless the host proves that no bytes moved.
//!
//! ```
//! use kosuzu_wire::{Codec,Role,Payload,io::ReadFrameHostExt};
//! let mut input = b"\0\0\x03\0\x01\0\0\0\x01end".as_slice();
//! let mut scratch = [0; 3];
//! let codec = Codec::new(Role::Client);
//! let frame = input.sync_read_frame_unpin(&codec, &mut scratch)?.unwrap();
//! assert!(matches!(frame.payload, Payload::Data(b"end")));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
use crate::{
    ErrorCode, FrameHeader, FrameType, Scope, frame::PayloadError, header::FrameSizeError,
};
use nitori_io::error::IncompleteError;
use snafu::Snafu;

// The call macro generates undocumented extension traits and constructors.
#[allow(missing_docs)]
mod operations;
pub use operations::*;

/// Failure before the first payload octet.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum ReadHeaderError<E> {
    /// The source ended inside the nine-octet header.
    #[snafu(display("truncated frame header"))]
    Truncated {
        /// Number of header bytes received.
        source: IncompleteError,
    },
    /// Transport failure.
    #[snafu(display("header read failed after {completed} bytes"))]
    Read {
        /// Original failure.
        source: E,
        /// Consumed header prefix.
        completed: usize,
    },
    /// Payload exceeds the receiver's limit. No payload was read.
    #[snafu(transparent)]
    Size {
        /// Length and limit.
        source: FrameSizeError,
    },
}

impl<E> ReadHeaderError<E> {
    /// Only a length violation identifies a peer error at this stage.
    pub fn error_code(&self) -> Option<ErrorCode> {
        match self {
            Self::Size { source } => Some(source.error_code()),
            Self::Truncated { .. } | Self::Read { .. } => None,
        }
    }

    /// Oversized frames are rejected at connection scope.
    pub fn scope(&self) -> Option<Scope> {
        self.error_code().map(|_| Scope::Connection)
    }
}

/// Interruption while reading or discarding payload bytes.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum TransferError<E> {
    /// EOF before the declared payload length.
    #[snafu(display("truncated payload for {header:?} after {completed} bytes"))]
    Truncated {
        /// Envelope declaring the expected length.
        header: FrameHeader,
        /// Received payload bytes.
        completed: usize,
    },
    /// Transport failure.
    #[snafu(display("payload read failed for {header:?} after {completed} bytes"))]
    Read {
        /// Original failure.
        source: E,
        /// Envelope.
        header: FrameHeader,
        /// Received payload bytes.
        completed: usize,
    },
}

/// Failure after reading the header.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum ReadPayloadError<E> {
    /// Header obtained with a different, larger limit.
    #[snafu(transparent)]
    Size {
        /// Size violation.
        source: FrameSizeError,
    },
    /// Retry [`read_payload`] with the same header and a larger buffer.
    #[snafu(display("only {available} bytes of storage for {header:?}"))]
    Capacity {
        /// Header whose body has not been consumed.
        header: FrameHeader,
        /// Available storage.
        available: usize,
    },
    /// Source ended early or failed.
    #[snafu(transparent)]
    Transfer {
        /// Progress and cause.
        source: TransferError<E>,
    },
    /// Invalid frame. The entire body has been consumed.
    #[snafu(transparent)]
    Rejected {
        /// Rule and scope.
        source: PayloadError,
    },
}

impl<E> ReadPayloadError<E> {
    /// An incomplete SETTINGS frame is a connection PROTOCOL_ERROR (§6.5).
    /// Other short reads, storage limits and transport failures do not
    /// identify a peer error code.
    pub fn error_code(&self) -> Option<ErrorCode> {
        match self {
            Self::Size { source } => Some(source.error_code()),
            Self::Rejected { source } => Some(source.error_code()),
            Self::Transfer {
                source: TransferError::Truncated { header, .. },
            } if header.kind() == FrameType::SETTINGS => Some(ErrorCode::PROTOCOL_ERROR),
            Self::Transfer { .. } | Self::Capacity { .. } => None,
        }
    }

    /// Recovery scope for the violation returned by [`Self::error_code`].
    pub fn scope(&self) -> Option<Scope> {
        match self {
            Self::Rejected { source } => Some(source.scope()),
            _ => self.error_code().map(|_| Scope::Connection),
        }
    }
}

/// Which part of a frame failed.
#[derive(Debug, Snafu)]
pub enum ReadFrameError<E> {
    /// No complete, acceptable header.
    #[snafu(display("cannot read frame header"))]
    Header {
        /// Header failure.
        source: ReadHeaderError<E>,
    },
    /// A complete header was consumed.
    #[snafu(display("cannot read frame payload"))]
    Payload {
        /// Payload failure.
        source: ReadPayloadError<E>,
    },
}

impl<E> ReadFrameError<E> {
    /// HTTP/2 code when the failure identifies a protocol violation.
    pub fn error_code(&self) -> Option<ErrorCode> {
        match self {
            Self::Header { source } => source.error_code(),
            Self::Payload { source } => source.error_code(),
        }
    }

    /// Recovery scope for the protocol violation returned by [`Self::error_code`].
    pub fn scope(&self) -> Option<Scope> {
        match self {
            Self::Header { source } => source.scope(),
            Self::Payload { source } => source.scope(),
        }
    }
}

#[cfg(test)]
mod tests;
