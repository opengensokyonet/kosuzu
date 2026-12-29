//! HTTP/2 stream identifiers ([RFC 9113 §5.1.1]).
//!
//! [RFC 9113 §5.1.1]: https://www.rfc-editor.org/rfc/rfc9113.html#section-5.1.1

use snafu::Snafu;

/// A 31-bit stream identifier, including the connection-wide value zero.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId(u32);

/// A local stream identifier exceeds the 31-bit range.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Snafu)]
#[snafu(display("stream identifier {value} exceeds 31 bits"))]
pub struct StreamIdError {
    value: u32,
}

impl StreamIdError {
    /// The rejected identifier, including its high bit.
    pub const fn value(&self) -> u32 {
        self.value
    }
}

impl StreamId {
    /// The identifier for connection control messages.
    pub const ZERO: Self = Self(0);
    /// The largest stream identifier.
    pub const MAX: Self = Self(0x7fff_ffff);

    /// Checks a local identifier, rejecting any value above [`Self::MAX`].
    pub const fn new(value: u32) -> Result<Self, StreamIdError> {
        if value > Self::MAX.0 {
            return Err(StreamIdError { value });
        }
        Ok(Self(value))
    }

    /// Ignore the reserved high bit on receipt ([RFC 9113 §4.1]).
    ///
    /// [RFC 9113 §4.1]: https://www.rfc-editor.org/rfc/rfc9113.html#section-4.1
    pub(crate) const fn from_wire(value: u32) -> Self {
        Self(value & Self::MAX.0)
    }

    /// The identifier with the reserved bit clear.
    pub const fn get(self) -> u32 {
        self.0
    }

    /// Whether this identifier denotes the connection as a whole.
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    /// Whether this identifier is for a client-initiated stream.
    pub const fn is_client(self) -> bool {
        self.0 & 1 == 1
    }

    /// Whether this identifier is for a server-initiated stream.
    pub const fn is_server(self) -> bool {
        !self.is_zero() && !self.is_client()
    }

    /// The next identifier of the same parity, or `None` on exhaustion.
    /// Starting at [`Self::ZERO`] yields the first server stream identifier.
    pub const fn checked_next(self) -> Option<Self> {
        match self.0.checked_add(2) {
            Some(next) if next <= Self::MAX.0 => Some(Self(next)),
            _ => None,
        }
    }
}

impl TryFrom<u32> for StreamId {
    type Error = StreamIdError;

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<StreamId> for u32 {
    fn from(id: StreamId) -> Self {
        id.get()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserved_bit_is_ignored_only_on_receipt() {
        for value in [0, 1, 2, 0x7fff_ffff] {
            let id = StreamId::new(value).unwrap();
            assert_eq!(id.get(), value);
            let reserved = value | 0x8000_0000;
            assert_eq!(StreamId::new(reserved).unwrap_err().value(), reserved);
            assert_eq!(StreamId::from_wire(reserved), id);
        }
    }

    #[test]
    fn zero_belongs_to_neither_endpoint() {
        assert!(!StreamId::ZERO.is_client());
        assert!(!StreamId::ZERO.is_server());
        let client = StreamId::new(1).unwrap();
        assert!(client.is_client());
        assert!(!client.is_server());
        let server = StreamId::ZERO.checked_next().unwrap();
        assert_eq!(server.get(), 2);
        assert!(server.is_server());
        assert!(!server.is_client());
    }

    #[test]
    fn each_parity_exhausts_without_reuse() {
        for last in [0x7fff_fffe, 0x7fff_ffff] {
            let previous = StreamId::new(last - 2).unwrap();
            let next = previous.checked_next().unwrap();
            assert_eq!(next.get(), last);
            assert_eq!(previous.is_client(), next.is_client());
            assert_eq!(next.checked_next(), None);
        }
    }
}
