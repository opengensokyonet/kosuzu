use super::*;
use alloc::{string::ToString, vec, vec::Vec};
use bytes::{Buf, BytesMut};
use core::error::Error;
use iku_field_coding::{huffman, integer};
use iku_semantics::field::FieldIndexing::{Allow, Never, NoInsert};

fn read(decoder: &mut Decoder, wire: &[u8]) -> Vec<Field> {
    decoder.decode(wire).collect::<Result<_, _>>().unwrap()
}

fn reject(decoder: &mut Decoder, wire: &[u8], expected: DecodeError) {
    let mut fields = decoder.decode(wire);
    assert_eq!(fields.find_map(Result::err), Some(expected));
    assert_eq!(fields.next(), None);
    assert!(decoder.is_poisoned());
    let mut next = &[0x82][..];
    assert_eq!(
        decoder.decode(&mut next).next(),
        Some(Err(DecodeError::Poisoned))
    );
    assert_eq!(next, &[0x82]);
}

#[test]
fn invalid_references_and_truncated_integers() {
    use integer::ReadError::{Incomplete, Overflow, TooLong};
    for (wire, error) in [
        (&[0x80][..], DecodeError::ZeroIndex),
        (&[0xbe], DecodeError::UnknownField { index: 62 }),
        (&[0x7e], DecodeError::UnknownName { index: 62 }),
        (&[0x0f, 0x2f], DecodeError::UnknownName { index: 62 }),
        (&[0xff], DecodeError::FieldIndex { source: Incomplete }),
        (&[0x7f], DecodeError::NameIndex { source: Incomplete }),
        (&[0x1f, 0x80], DecodeError::NameIndex { source: Incomplete }),
        (&[0x3f], DecodeError::TableSize { source: Incomplete }),
        (&[0xff; 11], DecodeError::FieldIndex { source: Overflow }),
        (
            &[
                0xff, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80,
            ],
            DecodeError::FieldIndex { source: TooLong },
        ),
    ] {
        reject(&mut Decoder::new(4096, 8192), wire, error);
    }
}

#[test]
fn literal_errors_preserve_context_and_source_chain() {
    use LiteralError::{Length, MissingLength, Truncated};
    for (wire, error) in [
        (
            &[0][..],
            DecodeError::Name {
                source: MissingLength,
            },
        ),
        (
            &[0x41],
            DecodeError::Value {
                source: MissingLength,
            },
        ),
        (
            &[0x10, 0xff],
            DecodeError::Name {
                source: Length {
                    source: integer::ReadError::Incomplete,
                },
            },
        ),
        (
            &[1, 0x7f],
            DecodeError::Value {
                source: Length {
                    source: integer::ReadError::Incomplete,
                },
            },
        ),
        (
            &[0, 3, 1],
            DecodeError::Name {
                source: Truncated {
                    declared: 3,
                    remaining: 1,
                },
            },
        ),
        (
            &[1, 0x82, 1],
            DecodeError::Value {
                source: Truncated {
                    declared: 2,
                    remaining: 1,
                },
            },
        ),
    ] {
        reject(&mut Decoder::new(256, 128), wire, error);
    }

    use huffman::DecodeError::{EndOfString, ExcessPadding, InvalidPadding};
    for (wire, source) in [
        (&[1, 0x84, 0xff, 0xff, 0xff, 0xff][..], EndOfString),
        (&[1, 0x81, 0xff], ExcessPadding),
        (&[1, 0x81, 0x18], InvalidPadding),
    ] {
        let error = DecodeError::Value {
            source: LiteralError::Huffman { source },
        };
        let mut decoder = Decoder::new(128, 128);
        let actual = decoder.decode(wire).next().unwrap().unwrap_err();
        assert_eq!(actual, error);
        assert_eq!(actual.to_string(), "invalid literal field value");
        let literal = actual.source().unwrap();
        assert_eq!(literal.to_string(), "invalid Huffman literal");
        assert!(literal.source().unwrap().is::<huffman::DecodeError>());
        assert!(decoder.is_poisoned());
    }
    reject(
        &mut Decoder::new(128, 128),
        &[0, 0x81, 0xff],
        DecodeError::Name {
            source: LiteralError::Huffman {
                source: ExcessPadding,
            },
        },
    );
}

#[test]
fn indexed_amplification_stops_on_first_excess_reference() {
    let mut encoder = Encoder::new(4096);
    let mut decoder = Decoder::new(4096, 8192);
    let mut first = BytesMut::new();
    encoder
        .encode(&[Field::new(b"x", &[b'a'; 4063], Allow)], &mut first)
        .unwrap();
    assert_eq!(read(&mut decoder, &first).len(), 1);
    assert_eq!(decoder.table_size(), 4096);

    let bomb = vec![0xbe; 65536];
    let mut input = bomb.as_slice();
    let mut fields = decoder.decode(&mut input);
    for _ in 0..2 {
        assert_eq!(fields.next().unwrap().unwrap().value.len(), 4063);
    }
    assert_eq!(
        fields.next(),
        Some(Err(DecodeError::HeaderListTooLarge { limit: 8192 }))
    );
    assert_eq!(fields.next(), None);
    assert_eq!(input.len(), bomb.len() - 3);
    assert!(decoder.is_poisoned());
}

#[test]
fn budgets_charge_overhead_and_name_before_value() {
    let mut decoder = Decoder::new(4096, 42);
    assert_eq!(read(&mut decoder, &[0x82]).len(), 1);
    decoder.set_max_field_size(41);
    reject(
        &mut decoder,
        &[0x82],
        DecodeError::FieldTooLarge { limit: 41 },
    );

    let mut decoder = Decoder::new(0, 32);
    assert_eq!(read(&mut decoder, &[0, 0, 0]).len(), 1);
    decoder.set_max_header_list_size(31);
    let mut src = &[0, 0, 0][..];
    assert_eq!(
        decoder.decode(&mut src).next(),
        Some(Err(DecodeError::HeaderListTooLarge { limit: 31 }))
    );
    assert_eq!(src, &[0, 0]);

    let mut decoder = Decoder::new(4096, 1000);
    decoder.set_max_field_size(44);
    let mut src = &b"\x41\x03abc"[..]; // :authority leaves two octets.
    assert_eq!(
        decoder.decode(&mut src).next(),
        Some(Err(DecodeError::FieldTooLarge { limit: 44 }))
    );
    assert_eq!(src, b"abc");
    assert_eq!(decoder.table_size(), 0);

    let mut decoder = Decoder::new(4096, 42 + 34);
    let mut src = &[0x82, 0x40, 1, b'x', 0x85, 0, 0, 0, 0, 0][..];
    let mut fields = decoder.decode(&mut src);
    assert!(fields.next().unwrap().is_ok());
    // Five zero bits per '0'. The second octet contains the excess symbol.
    assert_eq!(
        fields.next(),
        Some(Err(DecodeError::HeaderListTooLarge { limit: 76 }))
    );
    assert_eq!(src, &[0, 0, 0]);
    assert_eq!(decoder.table_size(), 0);

    let mut decoder = Decoder::new(4096, 33);
    let mut src = &[0, 0x85, 0, 0, 0, 0, 0, 0][..];
    assert_eq!(
        decoder.decode(&mut src).next(),
        Some(Err(DecodeError::HeaderListTooLarge { limit: 33 }))
    );
    assert_eq!(src, &[0, 0, 0, 0]);
}

#[test]
fn indexing_policies_and_opaque_octets() {
    let mut encoder = Encoder::new(128);
    encoder.set_huffman(Huffman::Disabled);
    let mut decoder = Decoder::new(128, 512);
    let name = b"X";
    let value = b"\0\r\n\xff";
    let fields = [
        Field::new(name, value, Allow),
        Field::new(name, value, Never),
        Field::new(name, value, NoInsert),
        Field::new(name, b"v", NoInsert),
        Field::new(b":method", b"GET", Never),
    ];
    let mut wire = Vec::new();
    encoder.encode(&fields, &mut wire).unwrap();
    assert_eq!(
        wire,
        b"\x40\x01X\x04\0\r\n\xff\x1f\x2f\x04\0\r\n\xff\xbe\x0f\x2f\x01v\x12\x03GET"
    );
    let decoded = read(&mut decoder, &wire);
    for (i, field) in decoded.iter().enumerate() {
        // A full reference doesn't carry the sender's local NoInsert policy.
        assert_eq!(field.as_borrowed(), fields[if i == 2 { 0 } else { i }]);
    }
    assert_eq!(encoder.table_size(), 37);
    assert_eq!(decoder.table_size(), 37);
}

#[test]
fn size_update_order_limits_and_missing_reductions() {
    for wire in [
        &[0x82, 0x20][..],
        &[1, 0, 0x20],
        &[0x10, 0, 0, 0x20],
        &[0x40, 0, 0, 0x20],
    ] {
        reject(&mut Decoder::new(64, 128), wire, DecodeError::LateUpdate);
    }
    reject(
        &mut Decoder::new(64, 128),
        &[0x3f, 34],
        DecodeError::TableSizeTooLarge {
            size: 65,
            limit: 64,
        },
    );
    reject(
        &mut Decoder::new(64, 128),
        &[0x20, 0x21, 0x22],
        DecodeError::TooManyUpdates,
    );
    reject(
        &mut Decoder::new(64, 128),
        &[0x21, 0x20],
        DecodeError::DecreasingUpdates {
            first: 1,
            second: 0,
        },
    );
    for wire in [&[][..], &[0x82]] {
        let mut decoder = Decoder::new(4096, 128);
        decoder.set_max_protocol_table_size(32);
        reject(
            &mut decoder,
            wire,
            DecodeError::MissingReduction { limit: 32 },
        );
    }
    let mut decoder = Decoder::new(4096, 128);
    decoder.set_max_protocol_table_size(0);
    decoder.set_max_protocol_table_size(128);
    reject(
        &mut decoder,
        &[0x21],
        DecodeError::TableSizeTooLarge { size: 1, limit: 0 },
    );
}

#[test]
fn minimum_capacity_evicts_even_after_regrowth() {
    let mut encoder = Encoder::new(128);
    let mut decoder = Decoder::new(128, 512);
    let fields = [Field::new(b"x", b"a", Allow), Field::new(b"y", b"b", Allow)];
    let mut wire = Vec::new();
    encoder.encode(&fields, &mut wire).unwrap();
    assert_eq!(read(&mut decoder, &wire).len(), 2);
    for size in [64, 34, 56, 128] {
        encoder.set_max_protocol_table_size(size);
        encoder.set_max_table_size(size).unwrap();
        decoder.set_max_protocol_table_size(size);
    }
    assert_eq!(
        encoder.set_max_table_size(129),
        Err(TableSizeError {
            requested: 129,
            limit: 128
        })
    );
    assert_eq!(encoder.table_size(), 34);
    wire.clear();
    encoder.encode(&fields[1..], &mut wire).unwrap();
    assert_eq!(wire, &[0x3f, 3, 0x3f, 97, 0xbe]);
    assert_eq!(read(&mut decoder, &wire)[0].as_borrowed(), fields[1]);
    assert_eq!(decoder.table_size(), 34);
    assert_eq!(decoder.max_table_size(), 128);
    reject(
        &mut decoder,
        &[0xbf],
        DecodeError::UnknownField { index: 63 },
    );
}

#[test]
fn insufficient_capacity_preserves_pending_updates_and_table() {
    let mut encoder = Encoder::new(4096);
    encoder.set_max_table_size(0).unwrap();
    encoder.set_max_table_size(128).unwrap();
    let field = Field::new(b":authority", b"www.example.com", Allow);
    let mut short = [0x55; 17];
    let error = encoder
        .encode(&[field, field], &mut short.as_mut_slice())
        .unwrap_err();
    assert_eq!((error.required(), error.available()), (18, 17));
    assert_eq!(short, [0x55; 17]);
    assert_eq!(encoder.table_size(), 0);
    let mut exact = [0; 18];
    encoder
        .encode(&[field, field], &mut exact.as_mut_slice())
        .unwrap();
    assert_eq!(&exact[..5], &[0x20, 0x3f, 97, 0x41, 0x8c]);
    assert_eq!(exact[17], 0xbe);
    let mut decoder = Decoder::new(4096, 114);
    assert_eq!(read(&mut decoder, &exact).len(), 2);
    assert_eq!(decoder.table_size(), 57);
    let mut next = [0; 1];
    encoder.encode(&[field], &mut next.as_mut_slice()).unwrap();
    assert_eq!(next, [0xbe]);
}

#[test]
fn eviction_keeps_referenced_name_and_oversized_insert_clears() {
    let mut decoder = Decoder::new(34, 256);
    let fields = read(&mut decoder, b"\x40\x01x\x01a\x7e\x01b\xbe");
    assert_eq!(fields[1].as_borrowed(), Field::new(b"x", b"b", Allow));
    assert_eq!(fields[2], fields[1]);
    assert_eq!(decoder.table_size(), 34);
    let fields = read(&mut decoder, b"\x7e\x02cd");
    assert_eq!(fields[0].as_borrowed(), Field::new(b"x", b"cd", Allow));
    assert_eq!(decoder.table_size(), 0);
    reject(
        &mut decoder,
        &[0xbe],
        DecodeError::UnknownField { index: 62 },
    );
}

#[test]
fn abandoned_blocks_cannot_resume_on_another_block() {
    let mut decoder = Decoder::new(128, 128);
    assert!(decoder.decode(&[0x82, 0x83][..]).next().unwrap().is_ok());
    assert!(decoder.is_poisoned());
    reject(&mut decoder, &[], DecodeError::Poisoned);
}

#[test]
fn size_only_blocks_and_zero_capacity() {
    let mut encoder = Encoder::new(4096);
    let mut decoder = Decoder::new(4096, 128);
    encoder.set_max_protocol_table_size(0);
    decoder.set_max_protocol_table_size(0);
    let mut wire = Vec::new();
    encoder.encode(&[], &mut wire).unwrap();
    assert_eq!(wire, &[0x20]);
    assert!(read(&mut decoder, &wire).is_empty());
    wire.clear();
    encoder
        .encode(&[Field::new(b":status", b"307", Allow)], &mut wire)
        .unwrap();
    assert_eq!(wire, b"\x08\x03307");
    assert_eq!(read(&mut decoder, &wire)[0].indexing, NoInsert);
    assert_eq!(decoder.table_size(), 0);
}

// Every advance crosses exactly one segment. Counting chunk reads catches
// rebuilding or rescanning a segmented input as fields accumulate.
struct Octets<'a> {
    bytes: &'a [u8],
    chunks: core::cell::Cell<usize>,
    advances: usize,
}

impl Buf for Octets<'_> {
    fn remaining(&self) -> usize {
        self.bytes.len()
    }

    fn chunk(&self) -> &[u8] {
        self.chunks.set(self.chunks.get() + 1);
        &self.bytes[..self.bytes.len().min(1)]
    }

    fn advance(&mut self, n: usize) {
        assert_eq!(n, 1);
        self.bytes = &self.bytes[n..];
        self.advances += 1;
    }
}

#[test]
fn fragmented_literals_and_long_indices_advance_once_per_octet() {
    for count in [1, 16, 128] {
        let mut wire = Vec::new();
        let mut encoder = Encoder::new(32768);
        let values: Vec<_> = (0..count).map(|i| [i as u8; 130]).collect();
        let mut fields: Vec<_> = values.iter().map(|v| Field::new(b"x", v, Allow)).collect();
        fields.push(fields[0]);
        encoder.encode(&fields, &mut wire).unwrap();
        if count == 128 {
            // Wire index 189 (62 + 127) requires a continuation.
            assert!(wire.ends_with(&[0xff, 62]));
        }
        let mut src = Octets {
            bytes: &wire,
            chunks: core::cell::Cell::new(0),
            advances: 0,
        };
        let mut decoder = Decoder::new(32768, 32768);
        let decoded = decoder
            .decode(&mut src)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            decoded.iter().map(Field::as_borrowed).collect::<Vec<_>>(),
            fields
        );
        assert_eq!(src.advances, wire.len());
        assert!(src.chunks.get() <= 2 * wire.len() + 1);
    }
}

#[test]
fn table_size_and_string_lengths_do_not_wrap() {
    let mut decoder = Decoder::new(u32::MAX, 64);
    let mut encoder = Encoder::new(u32::MAX);
    encoder.set_max_table_size(0).unwrap();
    encoder.set_max_table_size(u32::MAX).unwrap();
    let mut wire = Vec::new();
    encoder.encode(&[], &mut wire).unwrap();
    assert!(read(&mut decoder, &wire).is_empty());
    assert_eq!(decoder.max_table_size(), u32::MAX);
    let mut wire = Vec::new();
    integer::write::<5, _>(
        &mut wire,
        0x20,
        integer::PrefixedField::shortest(1_u64 << 32),
    )
    .unwrap();
    reject(
        &mut decoder,
        &wire,
        DecodeError::TableSizeTooLarge {
            size: 1_u64 << 32,
            limit: u32::MAX,
        },
    );

    let mut wire = vec![0x01];
    integer::write::<7, _>(&mut wire, 0, integer::PrefixedField::shortest(u64::MAX)).unwrap();
    reject(
        &mut Decoder::new(4096, 64),
        &wire,
        DecodeError::HeaderListTooLarge { limit: 64 },
    );
    wire[1] |= 0x80;
    reject(
        &mut Decoder::new(4096, 64),
        &wire,
        DecodeError::Value {
            source: LiteralError::Truncated {
                declared: u64::MAX,
                remaining: 0,
            },
        },
    );
}

#[test]
fn duplicate_entries_and_dynamic_name_continuation() {
    let mut decoder = Decoder::new(102, 512);
    let lines = read(
        &mut decoder,
        b"\x40\x01x\x01a\x7e\x01a\x7f\x00\x01b\xbe\xbf\xc0",
    );
    assert_eq!(decoder.table_size(), 102);
    assert_eq!(lines[3].as_borrowed(), Field::new(b"x", b"b", Allow));
    assert_eq!(lines[4], lines[0]);
    assert_eq!(lines[5], lines[0]);
}

#[test]
fn oversized_outbound_literal_preserves_smaller_entries() {
    let mut encoder = Encoder::new(34);
    let mut decoder = Decoder::new(34, 256);
    let small = Field::new(b"x", b"a", Allow);
    let mut wire = Vec::new();
    encoder
        .encode(&[small, Field::new(b"x", b"ab", Allow), small], &mut wire)
        .unwrap();
    let lines = read(&mut decoder, &wire);
    assert_eq!(lines[1].indexing, NoInsert);
    assert_eq!(lines[2], lines[0]);
    assert_eq!(wire.last(), Some(&0xbe));
    assert_eq!(decoder.table_size(), 34);
    assert_eq!(encoder.table_size(), 34);
}
