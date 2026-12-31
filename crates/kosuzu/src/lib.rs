//! HTTP/2 framing, HPACK header compression, and multiplexed connection
//! driver for Open Gensokyo Network.
//!
//! This crate is a thin `no_std` (with `alloc`) umbrella over `kosuzu_wire`,
//! `kosuzu_hpack`, and `kosuzu_connection`, forbidding `unsafe` code. Depend
//! on `kosuzu` for a single entry point with Cargo feature selection, or
//! depend on the individual `kosuzu_*` subcrates directly.
//!
//! **Early preview (`0.1.0-alpha.1`):** APIs are experimental and may change
//! before stability. Enabling `wire` or `connection` (included in default
//! features) requires nightly Rust (`impl_trait_in_assoc_type`).
//!
//! # Feature flags
//!
//! - `wire` *(enabled by default)*: re-exports `kosuzu_wire` as
//!   `kosuzu::wire`, providing RFC 9113 connection preface, frame codecs,
//!   settings, error codes, and `nitori_io` async frame operations.
//! - `hpack` *(enabled by default)*: re-exports `kosuzu_hpack` as
//!   `kosuzu::hpack`, providing stateful RFC 7541 header block compression
//!   and decompression.
//! - `connection` *(enabled by default; implies `wire` and `hpack`)*:
//!   re-exports `kosuzu_connection` as `kosuzu::connection`, providing the
//!   multiplexed HTTP/2 connection driver, independent stream ends,
//!   opt-in RFC 8441 Extended CONNECT, and legacy `h2c` upgrade support.
//! - `std` *(opt-in)*: enables `kosuzu_connection/std` (`nitori_driver/std`
//!   and `nitori_sync/std`) for a `Send` connection driver backed by
//!   `Arc<Mutex<_>>`.
//!
//! # Module overview
//!
//! - `wire` (`feature = "wire"`): `Codec`, `Frame`, `FrameHeader`,
//!   `FrameType`, `Payload`, `Preface`, `Role`, `Scope`, `StreamId`,
//!   `ErrorCode`, `ExtendedConnect`, `Part`, `flags`, `io`, and `settings`.
//! - `hpack` (`feature = "hpack"`): `Encoder`, `Decoder`, `Field`, `Fields`,
//!   `Huffman`, `static_table`, and HPACK error types.
//! - `connection` (`feature = "connection"`): `ConnectionDriver`,
//!   `SharedConnectionDriver`, `ConnectionHandle`, `BidirectionalStream`,
//!   `ReceiveEnd`, `SendEnd`, `extended_connect`, `h2c`, `Event`, `Goaway`,
//!   `PeerSettings`, `DriveError`, and `ProtocolError`.
//!
//! # Examples
//!
//! Encoding and decoding an HTTP/2 `DATA` frame:
//!
//! ```rust
//! # #[cfg(feature = "wire")]
//! # fn main() -> Result<(), Box<dyn core::error::Error>> {
//! use kosuzu::wire::{Codec, FrameType, Payload, Role, StreamId, flags};
//!
//! let codec = Codec::new(Role::Client);
//! let mut bytes = [0u8; 12];
//! codec
//!     .prepare(FrameType::DATA, flags::END_STREAM, StreamId::new(1)?, b"end")?
//!     .encode(&mut bytes.as_mut_slice())?;
//!
//! let frame = codec.decode(&mut bytes.as_slice())?.unwrap();
//! assert!(matches!(frame.payload, Payload::Data(b"end")));
//! # Ok(())
//! # }
//! # #[cfg(not(feature = "wire"))]
//! # fn main() {}
//! ```
//!
//! Integration excerpt — multiplexing HTTP/2 requests over a
//! `kasen_record::TlsStream` negotiated with ALPN `h2` (requires
//! `iku_semantics`, `kasen_record`, `bytes`, and
//! `tokio = { version = "1", features = ["macros", "rt"] }`, inside an async
//! context with connected `io` and `tls_config` against a concurrently running
//! server; see `crates/kosuzu_connection/tests/https2/exchange.rs` for full
//! runnable client/server suites and graceful `GOAWAY` + TLS `close_notify`
//! shutdown):
//!
//! ```rust,ignore
//! use std::{cell::RefCell, rc::Rc};
//!
//! use bytes::Bytes;
//! use iku_semantics::{field::FieldIndexing, status::StatusClass};
//! use kasen_record::{ClientRecordOptions, connect};
//! use kosuzu::connection::{
//!     ConnectionDriver, ConnectionHandle, Control, Event, SharedConnectionDriver,
//! };
//! use kosuzu::hpack::Field;
//! use kosuzu::wire::Role;
//!
//! let mut tls = connect(io, tls_config, ClientRecordOptions::default()).await?;
//! if tls.alpn() != Some(&b"h2"[..]) {
//!     return Err("server did not negotiate ALPN h2".into());
//! }
//!
//! {
//!     let shared = Rc::new(RefCell::new(ConnectionDriver::new(Role::Client, &mut tls)));
//!     let driver = SharedConnectionDriver::new(shared.clone())?;
//!     let handle = ConnectionHandle::new(shared);
//!
//!     let drive = async move { Ok::<_, Box<dyn std::error::Error>>(driver.await?) };
//!     let requests = async move {
//!         let mut stream = handle.open_request().await?;
//!         // `send_headers` expects owned `Field<Bytes>`, not borrowed `Field::new`.
//!         let fields: [Field<Bytes>; 4] = [
//!             (&b":method"[..], &b"GET"[..]),
//!             (&b":scheme"[..], &b"https"[..]),
//!             (&b":authority"[..], &b"example.org"[..]),
//!             (&b":path"[..], &b"/"[..]),
//!         ]
//!         .map(|(name, value)| Field {
//!             name: Bytes::from_static(name),
//!             value: Bytes::from_static(value),
//!             indexing: FieldIndexing::Allow,
//!         });
//!         stream.send.send_headers(&fields, true).await?;
//!         while let Some(event) = stream.receive.receive().await? {
//!             match event {
//!                 Event::Headers(headers) => match headers.control {
//!                     Control::Response(status)
//!                         if status.value.class() == StatusClass::Informational =>
//!                     {
//!                         // Skip 1xx informational responses (such as 103 Early Hints).
//!                     }
//!                     Control::Response(status) => assert_eq!(status.value.get(), 200),
//!                     Control::Trailers => {}
//!                     _ => {}
//!                 },
//!                 Event::Data(_chunk) => {}
//!             }
//!         }
//!         handle.send_goaway()?;
//!         Ok::<(), Box<dyn std::error::Error>>(())
//!     };
//!
//!     let (_end, ()) = tokio::try_join!(drive, requests)?;
//! }
//!
//! tls.shutdown().await?;
//! ```

#![no_std]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

#[cfg(feature = "wire")]
pub use kosuzu_wire as wire;

#[cfg(feature = "hpack")]
pub use kosuzu_hpack as hpack;

#[cfg(feature = "connection")]
pub use kosuzu_connection as connection;
