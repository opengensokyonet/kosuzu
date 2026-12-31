//! Stateful HPACK header block compression for HTTP/2 ([RFC 7541]).
//!
//! **Early preview (`0.1.0-alpha.1`):** Experimental API that may change
//! before stability. Also re-exported as `kosuzu::hpack` from the
//! [`kosuzu`](https://docs.rs/kosuzu) umbrella crate.
//!
//! This crate builds in `no_std` environments with `alloc` and forbids
//! `unsafe` code.
//!
//! # Key items
//!
//! - [`Encoder`] and [`Huffman`]: stateful HPACK encoder supporting
//!   per-field [`iku_semantics::field::FieldIndexing`] policies and
//!   dynamic table size negotiation (`set_max_protocol_table_size` /
//!   `set_max_table_size`).
//! - [`Decoder`] and [`Fields`]: streaming decoder over possibly segmented
//!   `bytes::Buf` field blocks with configurable header-list and per-field
//!   limits.
//! - [`Field`] and [`static_table`]: raw field lines with forwarding policy
//!   and the RFC 7541 static table.
//! - Errors: [`DecodeError`], [`LiteralError`], and [`TableSizeError`].
//!
//! Keep one [`Encoder`] and one [`Decoder`] per connection. Supply a
//! complete field block (possibly in segments) and exhaust the [`Fields`]
//! iterator before accepting the decoded fields. Names and values are
//! unvalidated octets; HTTP syntax, pseudo-header validation, and compressed
//! block limits belong to the caller.
//!
//! # Example
//!
//! Encode two consecutive header blocks on the same connection: dynamic table
//! reuse shrinks the second block, while `authorization` keeps
//! [`FieldIndexing::Never`] across decoding:
//!
//! ```
//! use iku_semantics::field::FieldIndexing;
//! use kosuzu_hpack::{Decoder, Encoder, Field};
//!
//! let mut encoder = Encoder::new(4096);
//! let mut decoder = Decoder::new(4096, 8192);
//! let fields = [
//!     Field::new(b":method", b"GET", FieldIndexing::Allow),
//!     Field::new(
//!         b"x-custom-header",
//!         b"repeated-header-value-0123456789",
//!         FieldIndexing::Allow,
//!     ),
//!     Field::new(b"authorization", b"opaque", FieldIndexing::Never),
//! ];
//!
//! let mut first_block = Vec::new();
//! encoder.encode(&fields, &mut first_block)?;
//!
//! let mut second_block = Vec::new();
//! encoder.encode(&fields, &mut second_block)?;
//! assert!(second_block.len() < first_block.len());
//!
//! for block in [first_block.as_slice(), second_block.as_slice()] {
//!     for field in decoder.decode(block) {
//!         let field = field?;
//!         if field.name == "authorization" {
//!             assert_eq!(field.indexing, FieldIndexing::Never);
//!         }
//!     }
//! }
//! # Ok::<(), Box<dyn core::error::Error>>(())
//! ```
//!
//! [RFC 7541]: https://www.rfc-editor.org/rfc/rfc7541.html
#![no_std]
#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![warn(
    clippy::std_instead_of_core,
    clippy::std_instead_of_alloc,
    clippy::alloc_instead_of_core
)]

extern crate alloc;
#[cfg(test)]
extern crate std;

use bytes::Bytes;
use iku_semantics::field::FieldIndexing;

mod decoder;
mod encoder;
pub mod static_table;
mod table;

pub use decoder::{DecodeError, Decoder, Fields, LiteralError};
pub use encoder::{Encoder, Huffman, TableSizeError};

/// A raw field line, including any leading colon and the forwarding policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Field<B = Bytes> {
    /// Name in its original spelling.
    pub name: B,
    /// Value, without HTTP syntax checks or whitespace normalization.
    pub value: B,
    /// On decode, indexed and incrementally indexed fields give
    /// [`FieldIndexing::Allow`]. The other literals give
    /// [`FieldIndexing::NoInsert`] or [`FieldIndexing::Never`].
    pub indexing: FieldIndexing,
}

impl<'a> Field<&'a [u8]> {
    /// Borrow the name and value for encoding.
    pub const fn new(name: &'a [u8], value: &'a [u8], indexing: FieldIndexing) -> Self {
        Self {
            name,
            value,
            indexing,
        }
    }
}

impl Field {
    /// Borrow the decoded field for forwarding with its indexing policy.
    pub fn as_borrowed(&self) -> Field<&[u8]> {
        Field::new(&self.name, &self.value, self.indexing)
    }
}

#[cfg(test)]
mod appendix_c;
#[cfg(test)]
mod tests;
