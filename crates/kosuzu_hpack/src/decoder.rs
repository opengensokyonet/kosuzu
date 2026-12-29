use alloc::vec::Vec;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use core::iter::FusedIterator;
use iku_field_coding::{huffman, integer};
use iku_semantics::field::FieldIndexing;
use snafu::{ResultExt, Snafu};

use crate::{
    Field,
    table::{OVERHEAD, Table},
};

/// Failure in a string literal (RFC 7541 §5.2).
#[derive(Debug, PartialEq, Eq, Snafu)]
pub enum LiteralError {
    /// Missing first length octet.
    #[snafu(display("missing literal length"))]
    MissingLength,
    /// Invalid length continuation.
    #[snafu(display("invalid literal length"))]
    Length {
        /// Integer decoding failure.
        source: integer::ReadError,
    },
    /// The block ends inside the payload.
    #[snafu(display("literal declares {declared} octets with {remaining} remaining"))]
    Truncated {
        /// Payload size from the prefix.
        declared: u64,
        /// Remaining block size.
        remaining: usize,
    },
    /// Invalid Huffman code or padding.
    #[snafu(display("invalid Huffman literal"))]
    Huffman {
        /// The violated coding rule.
        source: huffman::DecodeError,
    },
}

/// A terminal failure of the inbound compression context.
#[derive(Debug, PartialEq, Eq, Snafu)]
pub enum DecodeError {
    /// An earlier block failed or was abandoned.
    #[snafu(display("HPACK decoder is no longer synchronized"))]
    Poisoned,
    /// An indexed field uses the reserved index zero.
    #[snafu(display("indexed field uses index zero"))]
    ZeroIndex,
    /// Malformed indexed field prefix.
    #[snafu(display("invalid field index"))]
    FieldIndex {
        /// Integer decoding failure.
        source: integer::ReadError,
    },
    /// Malformed literal name reference.
    #[snafu(display("invalid name index"))]
    NameIndex {
        /// Integer decoding failure.
        source: integer::ReadError,
    },
    /// The indexed field does not exist.
    #[snafu(display("unknown HPACK field index {index}"))]
    UnknownField {
        /// Wire index.
        index: u64,
    },
    /// The referenced name does not exist.
    #[snafu(display("unknown HPACK name index {index}"))]
    UnknownName {
        /// Wire index.
        index: u64,
    },
    /// Invalid literal name.
    #[snafu(display("invalid literal field name"))]
    Name {
        /// Literal decoding failure.
        source: LiteralError,
    },
    /// Invalid literal value.
    #[snafu(display("invalid literal field value"))]
    Value {
        /// Literal decoding failure.
        source: LiteralError,
    },
    /// A field exceeds the per-field budget, including overhead.
    #[snafu(display("decoded field exceeds {limit} octets"))]
    FieldTooLarge {
        /// Configured maximum.
        limit: usize,
    },
    /// The decoded list exceeds the aggregate budget, including overhead.
    #[snafu(display("decoded header list exceeds {limit} octets"))]
    HeaderListTooLarge {
        /// Configured maximum.
        limit: usize,
    },
    /// Malformed capacity update.
    #[snafu(display("invalid dynamic table size"))]
    TableSize {
        /// Integer decoding failure.
        source: integer::ReadError,
    },
    /// A size update followed a field.
    #[snafu(display("dynamic table size update after a field"))]
    LateUpdate,
    /// More than the minimum and final capacities were sent.
    #[snafu(display("more than two dynamic table size updates"))]
    TooManyUpdates,
    /// The first update was not the minimum.
    #[snafu(display("dynamic table size decreased from {first} to {second} within a block"))]
    DecreasingUpdates {
        /// Initial update.
        first: u32,
        /// Final update.
        second: u32,
    },
    /// A required reduction was omitted after a SETTINGS acknowledgement.
    #[snafu(display("missing dynamic table size reduction to at most {limit}"))]
    MissingReduction {
        /// Smallest acknowledged limit.
        limit: u32,
    },
    /// The update exceeded the applicable limit.
    #[snafu(display("dynamic table size {size} exceeds {limit}"))]
    TableSizeTooLarge {
        /// Wire value.
        size: u64,
        /// Maximum permitted for this update.
        limit: u32,
    },
}

/// The decompression context for all inbound field blocks on a connection.
pub struct Decoder {
    table: Table,
    max_protocol_table_size: u32,
    required_reduction: Option<u32>,
    max_header_list_size: usize,
    max_field_size: usize,
    poisoned: bool,
}

impl Decoder {
    /// Start at the agreed capacity (4096 for HTTP/2). The local hard limit
    /// charges the uncompressed name and value plus 32 octets per occurrence,
    /// including indexed fields. A violation requires closing the connection.
    pub fn new(max_protocol_table_size: u32, max_header_list_size: usize) -> Self {
        Self {
            table: Table::new(max_protocol_table_size),
            max_protocol_table_size,
            required_reduction: None,
            max_header_list_size,
            max_field_size: usize::MAX,
            poisoned: false,
        }
    }

    /// Additionally limit each field, including its 32 octets of overhead.
    /// The aggregate limit wins ties.
    pub fn set_max_field_size(&mut self, limit: usize) {
        self.max_field_size = limit;
    }

    /// Change the hard limit for subsequent decoded lists.
    pub fn set_max_header_list_size(&mut self, limit: usize) {
        self.max_header_list_size = limit;
    }

    /// Apply an acknowledged SETTINGS_HEADER_TABLE_SIZE. The next block must
    /// signal any required reduction, even after a later increase (RFC 9113 §4.3).
    pub fn set_max_protocol_table_size(&mut self, limit: u32) {
        self.max_protocol_table_size = limit;
        if limit < self.table.maximum() {
            self.required_reduction = Some(self.required_reduction.unwrap_or(limit).min(limit));
        }
    }

    /// Current dynamic table occupancy in RFC 7541 §4.1 octets.
    pub fn table_size(&self) -> u32 {
        self.table.size()
    }

    /// Capacity selected by the peer.
    pub fn max_table_size(&self) -> u32 {
        self.table.maximum()
    }

    /// Whether a failed or abandoned block prevents further decoding.
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Iterate over one complete, possibly segmented block. Consume the
    /// iterator even for a reset stream. A decoding error or leaving a
    /// suffix unread permanently invalidates this decoder. Already read
    /// bytes stay consumed. On success the entire input is consumed.
    pub fn decode<B: Buf>(&mut self, src: B) -> Fields<'_, B> {
        let position = if self.poisoned {
            Position::Poisoned
        } else {
            Position::Start
        };
        // Only successful exhaustion restores the context, even on unwind
        // or if the caller forgets the iterator.
        self.poisoned = true;
        Fields {
            src,
            remaining: self.max_header_list_size,
            decoder: self,
            position,
        }
    }

    fn updates(&mut self, src: &mut impl Buf) -> Result<(), DecodeError> {
        let mut first = None;
        let mut count = 0;
        while src.has_remaining() && src.chunk()[0] & 0xe0 == 0x20 {
            if count == 2 {
                return Err(DecodeError::TooManyUpdates);
            }
            let size = integer::read::<5>(src.get_u8(), src)
                .context(TableSizeSnafu)?
                .value()
                .get();
            let limit = self
                .required_reduction
                .unwrap_or(self.max_protocol_table_size);
            if size > u64::from(limit) {
                return Err(DecodeError::TableSizeTooLarge { size, limit });
            }
            let size = size as u32;
            // Strict RFC 7541 §4.2 check: at most two size updates at block
            // start, with the minimum intermediate size first (non-decreasing).
            if let Some(first) = first
                && size < first
            {
                return Err(DecodeError::DecreasingUpdates {
                    first,
                    second: size,
                });
            }
            self.required_reduction = None;
            self.table.resize(size);
            first = Some(size);
            count += 1;
        }
        if let Some(limit) = self.required_reduction {
            return Err(DecodeError::MissingReduction { limit });
        }
        Ok(())
    }
}

enum Position {
    Poisoned,
    Start,
    Lines,
    Done,
}

/// Fields of a single block in wire order. The first error ends iteration.
#[must_use = "leaving a block unread invalidates the decoder"]
pub struct Fields<'a, B> {
    src: B,
    decoder: &'a mut Decoder,
    position: Position,
    remaining: usize,
}

impl<B: Buf> Iterator for Fields<'_, B> {
    type Item = Result<Field, DecodeError>;

    fn next(&mut self) -> Option<Self::Item> {
        match core::mem::replace(&mut self.position, Position::Done) {
            Position::Done => return None,
            Position::Poisoned => return Some(Err(DecodeError::Poisoned)),
            Position::Start => {
                if let Err(error) = self.decoder.updates(&mut self.src) {
                    return Some(Err(error));
                }
                if !self.src.has_remaining() {
                    self.decoder.poisoned = false;
                    return None;
                }
            }
            Position::Lines => {}
        }
        let result = self.read_field();
        if result.is_ok() {
            if self.src.has_remaining() {
                self.position = Position::Lines;
            } else {
                self.decoder.poisoned = false;
            }
        }
        Some(result)
    }
}

impl<B: Buf> FusedIterator for Fields<'_, B> {}

impl<B: Buf> Fields<'_, B> {
    fn read_field(&mut self) -> Result<Field, DecodeError> {
        let src = &mut self.src;
        let first = src.get_u8();
        if first & 0xe0 == 0x20 {
            return Err(DecodeError::LateUpdate);
        }
        let mut budget = Budget {
            left: self.remaining.min(self.decoder.max_field_size),
            exceeded: if self.remaining <= self.decoder.max_field_size {
                Limit::List(self.decoder.max_header_list_size)
            } else {
                Limit::Field(self.decoder.max_field_size)
            },
        };
        let initial = budget.left;
        budget.charge(OVERHEAD)?;
        let table = &mut self.decoder.table;
        let field = if first & 0x80 != 0 {
            let index = integer::read::<7>(first, src)
                .context(FieldIndexSnafu)?
                .value()
                .get();
            if index == 0 {
                return Err(DecodeError::ZeroIndex);
            }
            let field = table
                .get(index)
                .ok_or(DecodeError::UnknownField { index })?;
            budget.charge(field.name.len())?;
            budget.charge(field.value.len())?;
            field
        } else {
            let indexing = match first {
                0x40..=0x7f => FieldIndexing::Allow,
                0x10..=0x1f => FieldIndexing::Never,
                _ => FieldIndexing::NoInsert,
            };
            let index = if indexing == FieldIndexing::Allow {
                integer::read::<6>(first, src)
            } else {
                integer::read::<4>(first, src)
            }
            .context(NameIndexSnafu)?
            .value()
            .get();
            let name = if index == 0 {
                budget.literal(src, |source| DecodeError::Name { source })?
            } else {
                let name = table
                    .get(index)
                    .ok_or(DecodeError::UnknownName { index })?
                    .name;
                budget.charge(name.len())?;
                name
            };
            let value = budget.literal(src, |source| DecodeError::Value { source })?;
            let field = Field {
                name,
                value,
                indexing,
            };
            if indexing == FieldIndexing::Allow {
                table.insert(field.clone());
            }
            field
        };
        self.remaining -= initial - budget.left;
        Ok(field)
    }
}

enum Limit {
    List(usize),
    Field(usize),
}

struct Budget {
    left: usize,
    exceeded: Limit,
}

impl Budget {
    fn charge(&mut self, len: usize) -> Result<(), DecodeError> {
        self.left = self.left.checked_sub(len).ok_or_else(|| self.overrun())?;
        Ok(())
    }

    fn overrun(&self) -> DecodeError {
        match self.exceeded {
            Limit::Field(limit) => DecodeError::FieldTooLarge { limit },
            Limit::List(limit) => DecodeError::HeaderListTooLarge { limit },
        }
    }

    fn literal(
        &mut self,
        src: &mut impl Buf,
        wrap: impl Fn(LiteralError) -> DecodeError,
    ) -> Result<Bytes, DecodeError> {
        let first = src
            .try_get_u8()
            .map_err(|_| wrap(LiteralError::MissingLength))?;
        let declared = integer::read::<7>(first, src)
            .context(LengthSnafu)
            .map_err(&wrap)?
            .value()
            .get();
        let coded = first & 0x80 != 0;
        if !coded && declared > self.left as u64 {
            return Err(self.overrun());
        }
        let remaining = src.remaining();
        if declared > remaining as u64 {
            return Err(wrap(LiteralError::Truncated {
                declared,
                remaining,
            }));
        }
        let len = declared as usize;
        let payload = src.take(len);
        let bytes = if coded {
            match huffman::decode::<Vec<u8>>(payload, self.left) {
                Ok(bytes) => Bytes::from(bytes),
                Err(huffman::DecodeError::OutputTooLong { .. }) => return Err(self.overrun()),
                Err(source) => return Err(wrap(LiteralError::Huffman { source })),
            }
        } else {
            // Keep a small resident literal from pinning a whole input block.
            let mut bytes = BytesMut::with_capacity(len);
            bytes.put(payload);
            bytes.freeze()
        };
        self.charge(bytes.len())?;
        Ok(bytes)
    }
}
