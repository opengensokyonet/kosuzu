//! HTTP/2 framing (RFC 9113) and opt-in SETTINGS extensions.
//!
//! A [`Codec`] describes one direction. Use the sender's role and the
//! receiver's advertised frame size. Field block fragments stay compressed.
//!
//! ```
//! use kosuzu_wire::{Codec, Role, StreamId, FrameType, Payload, flags};
//! let codec = Codec::new(Role::Client);
//! let mut bytes = [0u8; 12];
//! codec.prepare(FrameType::DATA, flags::END_STREAM, StreamId::new(1)?, b"end")?
//!     .encode(&mut bytes.as_mut_slice())?;
//! let frame = codec.decode(&mut bytes.as_slice())?.unwrap();
//! assert!(matches!(frame.payload, Payload::Data(b"end")));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
#![no_std]
#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![warn(
    clippy::std_instead_of_core,
    clippy::std_instead_of_alloc,
    clippy::alloc_instead_of_core
)]
#![feature(impl_trait_in_assoc_type)]

extern crate alloc;
pub mod error_code;
pub mod frame;
pub mod header;
pub mod io;
pub mod preface;
pub mod settings;
pub mod stream;

pub use error_code::ErrorCode;
pub use frame::{Codec, Frame, Payload};
pub use header::{FrameHeader, FrameType, MaxFrameSize, flags};
pub use preface::{CLIENT_CONNECTION_PREFACE, Preface};
pub use settings::{ExtendedConnect, Part};
pub use stream::StreamId;

use bytes::{Buf, BufMut};

/// The endpoint sending a frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// Opens request streams.
    Client,
    /// Accepts requests and can promise pushes.
    Server,
}

/// Where a protocol violation must be handled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope {
    /// Terminate the connection.
    Connection,
    /// Reset the indicated stream.
    Stream(StreamId),
}

/// Insufficient output capacity. Nothing was written.
#[derive(Debug, snafu::Snafu)]
#[snafu(display("need {required} output bytes, have {available}"))]
pub struct CapacityError {
    /// Number of bytes to write.
    pub required: usize,
    /// Capacity of the supplied buffer.
    pub available: usize,
}
impl CapacityError {
    fn check(out: &(impl BufMut + ?Sized), required: usize) -> Result<(), Self> {
        let available = out.remaining_mut();
        snafu::ensure!(
            available >= required,
            CapacitySnafu {
                required,
                available
            }
        );
        Ok(())
    }
}
