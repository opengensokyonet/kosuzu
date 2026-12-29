use crate::{Buf, BufMut, CapacityError, FrameHeader, FrameType as T, flags::PADDED};

/// A checked frame ready to send. Variable-length data stays in the
/// caller's buffer. The prefix contains the header and any bytes that
/// must be rewritten to clear a reserved bit.
#[derive(Debug)]
pub struct Outgoing<'a> {
    header: FrameHeader,
    body: &'a [u8],
}
impl<'a> Outgoing<'a> {
    pub(super) fn new(header: FrameHeader, body: &'a [u8]) -> Self {
        Self { header, body }
    }
    /// Validated header with the derived payload length.
    pub fn header(&self) -> FrameHeader {
        self.header
    }
    /// Write the full frame or leave an undersized output untouched.
    pub fn encode(&self, mut out: &mut (impl BufMut + ?Sized)) -> Result<(), CapacityError> {
        CapacityError::check(out, FrameHeader::LEN + self.body.len())?;
        let mut prefix = [0; 11];
        BufMut::put(&mut out, self.bytes(&mut prefix));
        Ok(())
    }
    pub(crate) fn bytes<'b>(&self, prefix: &'b mut [u8; 11]) -> impl Buf + 'b
    where
        'a: 'b,
    {
        let kind = self.header.kind();
        let mut cursor = prefix.as_mut_slice();
        self.header.put(&mut cursor);
        let padded = matches!(kind, T::DATA | T::HEADERS | T::PUSH_PROMISE)
            && self.header.flags() & PADDED != 0;
        // Validation checked both mandatory field lengths and padding.
        let padding = if padded { usize::from(self.body[0]) } else { 0 };
        let mut body = &self.body[..self.body.len() - padding];
        if matches!(kind, T::PUSH_PROMISE | T::GOAWAY | T::WINDOW_UPDATE) {
            if padded {
                cursor.put_u8(body.get_u8());
            }
            cursor.put_u8(body.get_u8() & 0x7f);
        }
        let used = 11 - cursor.len();
        prefix[..used].chain(body).chain(&[0; 255][..padding])
    }
}
