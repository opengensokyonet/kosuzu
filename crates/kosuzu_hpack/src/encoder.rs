use bytes::{BufMut, Bytes};
use iku_field_coding::{
    InsufficientCapacityError, huffman,
    integer::{self, PrefixedField},
};
use iku_semantics::field::FieldIndexing;

use crate::{Field, table::Table};

/// How each literal name or value is encoded.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Huffman {
    /// Always send raw bytes.
    Disabled,
    /// Use Huffman coding only if it saves at least one octet.
    #[default]
    IfShorter,
    /// Also code equal-length payloads, as in RFC 7541 Appendix C.6.
    IfNotLonger,
}

/// The requested capacity exceeds the peer's limit.
///
/// ```compile_fail,E0616
/// fn overwrite(error: &mut kosuzu_hpack::TableSizeError) {
///     error.requested = 0;
/// }
/// ```
#[derive(Debug, PartialEq, Eq, snafu::Snafu)]
#[snafu(display("requested HPACK capacity {requested} exceeds peer limit {limit}"))]
pub struct TableSizeError {
    requested: u32,
    limit: u32,
}
impl TableSizeError {
    /// Requested dynamic table capacity.
    pub const fn requested(&self) -> u32 {
        self.requested
    }
    /// Maximum permitted capacity.
    pub const fn limit(&self) -> u32 {
        self.limit
    }
}

/// The compression context for all outbound field blocks on a connection.
///
/// A clone is an independent snapshot. A sender can prepare a block on
/// the snapshot and commit it only once transmission starts.
#[derive(Clone)]
pub struct Encoder {
    table: Table,
    max_protocol_table_size: u32,
    pending_minimum: Option<u32>,
    huffman: Huffman,
}

impl Encoder {
    /// Start with an empty table at the agreed capacity (4096 for HTTP/2).
    /// The initial capacity is already known to the decoder.
    pub fn new(max_protocol_table_size: u32) -> Self {
        Self {
            table: Table::new(max_protocol_table_size),
            max_protocol_table_size,
            pending_minimum: None,
            huffman: Huffman::default(),
        }
    }

    /// Select the literal coding policy for subsequent blocks.
    pub fn set_huffman(&mut self, huffman: Huffman) {
        self.huffman = huffman;
    }

    /// Apply the peer's SETTINGS_HEADER_TABLE_SIZE when acknowledging it.
    /// Clamp the selected capacity on reduction. An increase permits, but
    /// does not request, growth via [`Self::set_max_table_size`].
    pub fn set_max_protocol_table_size(&mut self, limit: u32) {
        self.max_protocol_table_size = limit;
        if self.table.maximum() > limit {
            self.resize(limit);
        }
    }

    /// Choose a capacity up to the current protocol limit. Eviction takes
    /// effect immediately. The next block signals the smallest change and
    /// the final capacity (RFC 7541 §4.2). Rejection leaves both unchanged.
    pub fn set_max_table_size(&mut self, size: u32) -> Result<(), TableSizeError> {
        if size > self.max_protocol_table_size {
            return Err(TableSizeError {
                requested: size,
                limit: self.max_protocol_table_size,
            });
        }
        if size != self.table.maximum() {
            self.resize(size);
        }
        Ok(())
    }

    fn resize(&mut self, size: u32) {
        self.pending_minimum = Some(self.pending_minimum.unwrap_or(size).min(size));
        self.table.resize(size);
    }

    /// Current dynamic table occupancy in RFC 7541 §4.1 octets.
    pub fn table_size(&self) -> u32 {
        self.table.size()
    }

    /// Selected dynamic table capacity.
    pub fn max_table_size(&self) -> u32 {
        self.table.maximum()
    }

    /// Write one complete field block, including any pending size updates.
    /// An allowed literal is inserted if it fits. Larger literals are sent
    /// without insertion so they do not flush useful entries. Never-indexed
    /// fields can reference a name but never a value.
    ///
    /// If capacity is insufficient, both the output and compression context
    /// stay unchanged. Tight buffers may require a measuring pass with a
    /// temporary copy of the table. After success send the block in order.
    pub fn encode(
        &mut self,
        fields: &[Field<&[u8]>],
        dst: &mut impl BufMut,
    ) -> Result<(), InsufficientCapacityError> {
        // At most two updates and three prefixed integers per field.
        // Neither Huffman policy expands a payload.
        let prefix = integer::MAX_ENCODED_LEN as u128;
        let bound = fields.iter().fold(2 * prefix, |sum, f| {
            sum + 3 * prefix + f.name.len() as u128 + f.value.len() as u128
        });
        let available = dst.remaining_mut();
        if bound > available as u128 {
            let mut required = 0;
            write_block(
                &mut self.table.clone(),
                self.pending_minimum,
                self.huffman,
                fields,
                &mut Output::<&mut [u8]>::Measure(&mut required),
            );
            InsufficientCapacityError::check(required, available)?;
        }
        write_block(
            &mut self.table,
            self.pending_minimum.take(),
            self.huffman,
            fields,
            &mut Output::Write(dst),
        );
        Ok(())
    }
}

fn write_block(
    table: &mut Table,
    minimum: Option<u32>,
    huffman: Huffman,
    fields: &[Field<&[u8]>],
    out: &mut Output<'_, impl BufMut>,
) {
    if let Some(minimum) = minimum {
        if minimum < table.maximum() {
            out.integer::<5>(0x20, minimum.into());
        }
        out.integer::<5>(0x20, table.maximum().into());
    }

    for &field in fields {
        if field.indexing != FieldIndexing::Never
            && let Some(index) = table.find(field.name, field.value)
        {
            out.integer::<7>(0x80, index);
            continue;
        }
        let name = table.find_name(field.name).unwrap_or(0);
        let insert = field.indexing == FieldIndexing::Allow && table.fits(field);
        if insert {
            out.integer::<6>(0x40, name);
        } else if field.indexing == FieldIndexing::Never {
            out.integer::<4>(0x10, name);
        } else {
            out.integer::<4>(0, name);
        }
        if name == 0 {
            out.literal(field.name, huffman);
        }
        out.literal(field.value, huffman);
        if insert {
            table.insert(Field {
                name: Bytes::copy_from_slice(field.name),
                value: Bytes::copy_from_slice(field.value),
                indexing: FieldIndexing::Allow,
            });
        }
    }
}

// A measuring pass follows exactly the same table transitions as writing.
enum Output<'a, B> {
    Measure(&'a mut u128),
    Write(&'a mut B),
}

impl<B: BufMut> Output<'_, B> {
    fn integer<const N: u8>(&mut self, flags: u8, value: u64) {
        let field = PrefixedField::shortest(value);
        match self {
            Self::Measure(total) => **total += field.encoded_len::<N>() as u128,
            Self::Write(dst) => {
                let encoded = integer::encode::<N, _>(flags, field)
                    .expect("shortest integers have no padding");
                dst.put_slice(encoded.as_slice());
            }
        }
    }

    fn literal(&mut self, bytes: &[u8], policy: Huffman) {
        let raw = bytes.len() as u128;
        let coded = match policy {
            Huffman::Disabled => None,
            Huffman::IfShorter => Some(huffman::encoded_len(bytes)).filter(|&n| n < raw),
            Huffman::IfNotLonger => Some(huffman::encoded_len(bytes)).filter(|&n| n <= raw),
        };
        let len = coded.unwrap_or(raw);
        self.integer::<7>(if coded.is_some() { 0x80 } else { 0 }, len as u64);
        match self {
            Self::Measure(total) => **total += len,
            Self::Write(dst) if coded.is_some() => {
                dst.put(huffman::EncodedBuf::new(bytes, len as u64))
            }
            Self::Write(dst) => dst.put_slice(bytes),
        }
    }
}
