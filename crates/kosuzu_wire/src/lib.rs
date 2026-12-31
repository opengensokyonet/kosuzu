//! HTTP/2 framing, settings, error codes, and connection preface codecs
//! ([RFC 9113]) with opt-in `SETTINGS` extensions ([RFC 8441]).
//!
//! **Early preview (`0.1.0-alpha.1`):** Experimental API that may change
//! before stability.
//! Also re-exported as `kosuzu::wire` from the
//! [`kosuzu`](https://docs.rs/kosuzu) umbrella crate.
//!
//! This crate builds in `no_std` environments with `alloc` and forbids
//! `unsafe` code.
//!
//! # Modules and key types
//!
//! - [`frame`]: [`Codec`], [`Frame`], [`Payload`], and [`frame::Outgoing`].
//!   A [`Codec`] describes one direction using the sender's [`Role`] and the
//!   receiver's advertised [`MaxFrameSize`]; field block fragments remain
//!   compressed.
//! - [`header`]: [`FrameHeader`], [`FrameType`], [`MaxFrameSize`], and
//!   [`flags`].
//! - [`preface`]: [`CLIENT_CONNECTION_PREFACE`] and incremental [`Preface`]
//!   verification.
//! - [`settings`]: [`settings::Settings`], [`Part`], and opt-in
//!   [`ExtendedConnect`] (`SETTINGS_ENABLE_CONNECT_PROTOCOL`).
//! - [`stream`], [`error_code`], [`Scope`], and [`CapacityError`]:
//!   [`StreamId`], [`ErrorCode`], violation scope, and output capacity checks.
//! - [`Codec::parse`]: parse a payload after checking the frame header against
//!   connection state.
//!
//! # Example
//!
//! ```
//! use kosuzu_wire::{Codec, FrameType, Payload, Role, StreamId, flags};
//!
//! let codec = Codec::new(Role::Client);
//! let mut bytes = [0u8; 12];
//! codec
//!     .prepare(FrameType::DATA, flags::END_STREAM, StreamId::new(1)?, b"end")?
//!     .encode(&mut bytes.as_mut_slice())?;
//! let frame = codec.decode(&mut bytes.as_slice())?.unwrap();
//! assert!(matches!(frame.payload, Payload::Data(b"end")));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! [RFC 9113]: https://www.rfc-editor.org/rfc/rfc9113.html
//! [RFC 8441]: https://www.rfc-editor.org/rfc/rfc8441.html
#![no_std]
#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![warn(
    clippy::std_instead_of_core,
    clippy::std_instead_of_alloc,
    clippy::alloc_instead_of_core
)]

#[cfg(test)]
extern crate std;
pub mod error_code;
pub mod frame;
pub mod header;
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
///
/// ```compile_fail,E0616
/// fn overwrite(error: &mut kosuzu_wire::CapacityError) {
///     error.available = 0;
/// }
/// ```
#[derive(Debug, snafu::Snafu)]
#[snafu(display("need {required} output bytes, have {available}"))]
pub struct CapacityError {
    required: usize,
    available: usize,
}
impl CapacityError {
    /// Number of bytes to write.
    pub const fn required(&self) -> usize {
        self.required
    }
    /// Capacity of the supplied buffer.
    pub const fn available(&self) -> usize {
        self.available
    }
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
