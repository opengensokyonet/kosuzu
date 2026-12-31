//! Multiplexed HTTP/2 connection driver and independent request stream ends
//! over a single duplex `nitori_io` byte stream ([RFC 9113]).
//!
//! **Early preview (`0.1.0-alpha.1`):** Experimental API that may change
//! before stability. Requires nightly Rust (`impl_trait_in_assoc_type`).
//! Also re-exported as `kosuzu::connection` from the
//! [`kosuzu`](https://docs.rs/kosuzu) umbrella crate.
//!
//! This crate builds in `no_std` environments with `alloc` and forbids
//! `unsafe` code. No executor or timer is required.
//!
//! # Feature flags
//!
//! - `std` (enabled by default) forwards standard library support to the
//!   transport, synchronization and error dependencies. With unwinding,
//!   independent wakeups complete before a panic propagates. Disable default
//!   features for `no_std` with `alloc`, where cleanup runs directly.
//!
//! Wrap [`Connection`] in `Rc<RefCell<_>>`, `Arc<Mutex<_>>` (with `std`) or
//! [`nitori_sync::Exclusive`]. Claim [`ConnectionDriver`] before creating
//! application handles on shared state.
//!
//! # Key items and modules
//!
//! - Driver and handles: [`Connection`], [`ConnectionDriver`],
//!   [`ConnectionHandle`], [`BidirectionalStream`], [`ReceiveEnd`], and
//!   [`SendEnd`].
//! - Messages and events: [`Headers`], [`BuildHeaders`], [`Control`],
//!   [`Event`], [`Goaway`], and [`PeerSettings`].
//! - Extensions and upgrades: [`Part`], [`extended_connect`] (RFC 8441), and
//!   [`h2c`] (RFC 7540 §3.2 legacy HTTP/1.1 upgrade).
//! - Diagnostics: [`DriveError`], [`ProtocolError`], [`MessageError`],
//!   [`StreamError`], and [`ConnectionEnd`].
//!
//! # Built-in resource limits
//!
//! Requests are client-initiated and server push is disabled. Each of at
//! most 100 retained streams has 65,535 bytes of receive credit, and the
//! connection retains at most 1 MiB of `DATA`. Header lists and compressed
//! blocks are each limited to 64 KiB, with at most 16 `CONTINUATION` frames
//! and 16 informational responses per stream. Burst limits are 128 received
//! or peer-induced resets, 128 empty nonterminal `DATA` frames, and 1,024
//! control frames (including unknown frames); valid progress reduces
//! accumulated counts incrementally, and exceeding any limit closes the
//! connection. Pending control output is capped at 2,048 frames.
//!
//! # Example
//!
//! A host owns the task polling [`ConnectionDriver`] alongside
//! application tasks using [`ConnectionHandle`]:
//!
//! ```
//! use std::{cell::RefCell, rc::Rc};
//! use kosuzu_connection::{Connection, ConnectionHandle, ConnectionDriver};
//! use kosuzu_wire::Role;
//!
//! fn attach<I>(io: I) {
//!     let shared = Rc::new(RefCell::new(Connection::new(Role::Client, io)));
//!     let driver = ConnectionDriver::new(shared.clone()).unwrap();
//!     let handle = ConnectionHandle::new(shared).unwrap();
//!     let request = async move {
//!         let mut stream = handle.open_request().await?;
//!         // Send pseudo-headers first, preserving the indexing policy.
//!         use iku_semantics::field::FieldIndexing;
//!         use kosuzu_hpack::Field;
//!         let fields = [
//!             (":method", "GET"),
//!             (":scheme", "https"),
//!             (":authority", "example.org"),
//!             (":path", "/"),
//!         ]
//!         .map(|(name, value)| Field {
//!             name: name.into(),
//!             value: value.into(),
//!             indexing: FieldIndexing::Allow,
//!         });
//!         stream.send.send_headers(&fields, true).await?;
//!         while let Some(event) = stream.receive.receive().await? {
//!             println!("{event:?}");
//!         }
//!         Ok::<_, Box<dyn std::error::Error>>(())
//!     };
//!     // Drive both together on the host executor.
//!     # drop((driver, request));
//! }
//! ```
//!
//! Integration excerpt — accepting multiplexed requests on a server and
//! borrowing a `kasen_record::TlsStream` (negotiated with ALPN `h2`) so TLS
//! `close_notify` can run after HTTP/2 drains (requires `bytes` and `tokio`;
//! see `crates/kosuzu_connection/tests/https2/exchange.rs` for full runnable
//! tests):
//!
//! ```rust,ignore
//! use std::{cell::RefCell, rc::Rc};
//!
//! use bytes::Bytes;
//! use iku_semantics::{field::FieldIndexing, head::RequestControl as _};
//! use kosuzu_connection::{
//!     AcceptRequestError, Connection, ConnectionHandle, Control, Event,
//!     ConnectionDriver,
//! };
//! use kosuzu_hpack::Field;
//! use kosuzu_wire::Role;
//!
//! {
//!     let shared = Rc::new(RefCell::new(Connection::new(Role::Server, &mut tls)));
//!     let driver = ConnectionDriver::new(shared.clone())?;
//!     let handle = ConnectionHandle::new(shared)?;
//!
//!     let drive = async move { Ok::<_, Box<dyn std::error::Error>>(driver.await?) };
//!     let serve = async move {
//!         let status: [Field<Bytes>; 1] = [Field {
//!             name: Bytes::from_static(b":status"),
//!             value: Bytes::from_static(b"200"),
//!             indexing: FieldIndexing::Allow,
//!         }];
//!         loop {
//!             let mut stream = match handle.accept_request().await {
//!                 Ok(stream) => stream,
//!                 Err(AcceptRequestError::Draining) | Err(AcceptRequestError::Wait { .. }) => break,
//!                 Err(err) => return Err(err.into()),
//!             };
//!             while let Some(event) = stream.receive.receive().await? {
//!                 if let Event::Headers(headers) = event {
//!                     match headers.control {
//!                         Control::Request(req) => {
//!                             let _method = req.method();
//!                         }
//!                         Control::Trailers => {}
//!                         _ => {}
//!                     }
//!                 }
//!             }
//!             stream.send.send_headers(&status, false).await?;
//!             stream.send.send_data(b"ok", true).await?;
//!         }
//!         Ok::<(), Box<dyn std::error::Error>>(())
//!     };
//!
//!     let (_end, ()) = tokio::try_join!(drive, serve)?;
//! }
//! tls.shutdown().await?;
//! ```
//!
//! [RFC 9113]: https://www.rfc-editor.org/rfc/rfc9113.html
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
#[cfg(test)]
extern crate std;

mod driver;
pub mod h2c;
mod handles;
mod message;
mod state;
mod transport;
pub use driver::{
    Connection, ConnectionDriver, ConnectionState, DriverClaimedError, SharedConnection,
};
pub use handles::{
    AcceptRequestError, BidirectionalStream, ConnectionEndedError, ConnectionHandle,
    DriverUnclaimedError, OpenRequestError, PingAckError, PingError, ReceiveEnd, ReceiveError,
    SendDataError, SendEnd, SendHeadersError, StreamError, WaitError,
};
pub use message::{BuildHeaders, Control, DataError, Headers, IncompleteBodyError, MessageError};
pub use state::{ConnectionEnd, Event, Goaway, PeerSettings, ProtocolError};
pub use transport::DriveError;

mod sealed {
    pub trait Selection {}
}
/// Static selection of the HTTP/2 settings and request forms.
pub trait Part: sealed::Selection + Copy + 'static {
    /// Corresponding wire settings registry.
    type Wire: kosuzu_wire::Part;
    /// Construct the selected settings registry.
    fn wire() -> Self::Wire;
    /// Whether the protocol pseudo-header is understood.
    const EXTENDED: bool;
    /// Whether this endpoint permits extended requests.
    fn enabled(self) -> bool;
}
impl sealed::Selection for () {}
impl Part for () {
    type Wire = ();
    fn wire() {}
    const EXTENDED: bool = false;
    fn enabled(self) -> bool {
        false
    }
}
/// RFC 8441 negotiation. Only servers advertise support.
pub mod extended_connect {
    /// Select with [crate::Connection::with_part]. Use
    /// [Part::disabled] to disable client requests or omit the server advertisement.
    #[derive(Clone, Copy, Default)]
    pub struct Part {
        disabled: bool,
    }
    impl Part {
        /// Keep the extension installed without authorizing requests.
        pub const fn disabled() -> Self {
            Self { disabled: true }
        }
    }
    impl super::sealed::Selection for Part {}
    impl super::Part for Part {
        type Wire = kosuzu_wire::ExtendedConnect;
        fn wire() -> Self::Wire {
            kosuzu_wire::ExtendedConnect
        }
        const EXTENDED: bool = true;
        fn enabled(self) -> bool {
            !self.disabled
        }
    }
}
