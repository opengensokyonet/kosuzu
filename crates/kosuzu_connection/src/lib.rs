//! HTTP/2 over a single byte stream. Share a [ConnectionDriver] in a
//! host-selected cell, poll one [SharedConnectionDriver] and clone the
//! [ConnectionHandle] for application tasks. Enable the `std` feature for
//! a Send driver with `Arc<Mutex<_>>`. No executor or timer is required.
//!
//! Requests are client initiated. Server push is disabled. Each of at most
//! 100 retained streams has 65,535 bytes of receive credit. The connection
//! can retain 1 MiB of DATA. Header lists and compressed blocks are each
//! limited to 64 KiB, with at most 16 continuations and 16 informational
//! responses per stream. Burst limits are 128 received or peer-induced
//! resets, 128 empty nonterminal DATA frames and 1024 control frames
//! (including unknown frames). Valid progress reduces accumulated counts
//! incrementally. Exceeding a limit closes the connection.
//! Control output is capped at 2048 pending frames.
//!
//! A host owns the task polling the shared driver.
//!
//! ```
//! use std::{cell::RefCell, rc::Rc};
//! use kosuzu_connection::{ConnectionDriver, ConnectionHandle, SharedConnectionDriver};
//! use kosuzu_wire::Role;
//!
//! fn attach<I>(io: I) {
//!     let shared = Rc::new(RefCell::new(ConnectionDriver::new(Role::Client, io)));
//!     let driver = SharedConnectionDriver::new(shared.clone()).unwrap();
//!     let handle = ConnectionHandle::new(shared);
//!     let request = async move {
//!         let mut stream = handle.open_request().await?;
//!         // Send pseudo-headers first, preserving the indexing policy.
//!         use iku_semantics::field::FieldIndexing;
//!         use kosuzu_hpack::Field;
//!         let fields = [(":method", "GET"), (":scheme", "https"),
//!             (":authority", "example.org"), (":path", "/")].map(|(name, value)|
//!                 Field { name: name.into(), value: value.into(), indexing: FieldIndexing::Allow });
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

mod driver;
pub mod h2c;
mod handles;
mod message;
mod state;
mod transport;
pub use driver::{ConnectionDriver, DriverClaimedError, SharedConnection, SharedConnectionDriver};
pub use handles::{
    AcceptRequestError, BidirectionalStream, ConnectionEndedError, ConnectionHandle,
    OpenRequestError, PingAckError, PingError, ReceiveEnd, ReceiveError, SendDataError, SendEnd,
    SendHeadersError, StreamError, WaitError,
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
    /// Select with [crate::ConnectionDriver::with_part]. Use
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
