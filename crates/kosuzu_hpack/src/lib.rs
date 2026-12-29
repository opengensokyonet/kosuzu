//! HPACK header blocks (RFC 7541).
//!
//! Keep one encoder and one decoder per connection. Supply a complete block,
//! possibly in segments, and exhaust the iterator before accepting the fields.
//! Names and values are unvalidated octets. HTTP syntax, pseudo-header rules
//! and compressed block limits belong to the caller.
//!
//! ```
//! use iku_semantics::field::FieldIndexing;
//! use kosuzu_hpack::{Decoder, Encoder, Field};
//!
//! let mut encoder = Encoder::new(4096);
//! let mut decoder = Decoder::new(4096, 8192);
//! let fields = [Field::new(b":method", b"GET", FieldIndexing::Allow),
//!               Field::new(b"authorization", b"opaque", FieldIndexing::Never)];
//! let mut wire = Vec::new();
//! encoder.encode(&fields, &mut wire)?;
//! for field in decoder.decode(wire.as_slice()) {
//!     let field = field?;
//!     if field.name == "authorization" {
//!         assert_eq!(field.indexing, FieldIndexing::Never);
//!     }
//! }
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

extern crate alloc;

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
