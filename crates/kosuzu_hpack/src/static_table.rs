//! RFC 7541 Appendix A. See LICENSE-RFC7541.

/// One immutable static entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Entry {
    /// Field name.
    pub name: &'static [u8],
    /// Field value, empty where omitted in Appendix A.
    pub value: &'static [u8],
}

const fn entry(name: &'static [u8], value: &'static [u8]) -> Entry {
    Entry { name, value }
}

/// Static entries in wire order. Index 1 refers to the first entry.
pub static ENTRIES: [Entry; 61] = [
    entry(b":authority", b""),                   // 1
    entry(b":method", b"GET"),                   // 2
    entry(b":method", b"POST"),                  // 3
    entry(b":path", b"/"),                       // 4
    entry(b":path", b"/index.html"),             // 5
    entry(b":scheme", b"http"),                  // 6
    entry(b":scheme", b"https"),                 // 7
    entry(b":status", b"200"),                   // 8
    entry(b":status", b"204"),                   // 9
    entry(b":status", b"206"),                   // 10
    entry(b":status", b"304"),                   // 11
    entry(b":status", b"400"),                   // 12
    entry(b":status", b"404"),                   // 13
    entry(b":status", b"500"),                   // 14
    entry(b"accept-charset", b""),               // 15
    entry(b"accept-encoding", b"gzip, deflate"), // 16
    entry(b"accept-language", b""),              // 17
    entry(b"accept-ranges", b""),                // 18
    entry(b"accept", b""),                       // 19
    entry(b"access-control-allow-origin", b""),  // 20
    entry(b"age", b""),                          // 21
    entry(b"allow", b""),                        // 22
    entry(b"authorization", b""),                // 23
    entry(b"cache-control", b""),                // 24
    entry(b"content-disposition", b""),          // 25
    entry(b"content-encoding", b""),             // 26
    entry(b"content-language", b""),             // 27
    entry(b"content-length", b""),               // 28
    entry(b"content-location", b""),             // 29
    entry(b"content-range", b""),                // 30
    entry(b"content-type", b""),                 // 31
    entry(b"cookie", b""),                       // 32
    entry(b"date", b""),                         // 33
    entry(b"etag", b""),                         // 34
    entry(b"expect", b""),                       // 35
    entry(b"expires", b""),                      // 36
    entry(b"from", b""),                         // 37
    entry(b"host", b""),                         // 38
    entry(b"if-match", b""),                     // 39
    entry(b"if-modified-since", b""),            // 40
    entry(b"if-none-match", b""),                // 41
    entry(b"if-range", b""),                     // 42
    entry(b"if-unmodified-since", b""),          // 43
    entry(b"last-modified", b""),                // 44
    entry(b"link", b""),                         // 45
    entry(b"location", b""),                     // 46
    entry(b"max-forwards", b""),                 // 47
    entry(b"proxy-authenticate", b""),           // 48
    entry(b"proxy-authorization", b""),          // 49
    entry(b"range", b""),                        // 50
    entry(b"referer", b""),                      // 51
    entry(b"refresh", b""),                      // 52
    entry(b"retry-after", b""),                  // 53
    entry(b"server", b""),                       // 54
    entry(b"set-cookie", b""),                   // 55
    entry(b"strict-transport-security", b""),    // 56
    entry(b"transfer-encoding", b""),            // 57
    entry(b"user-agent", b""),                   // 58
    entry(b"vary", b""),                         // 59
    entry(b"via", b""),                          // 60
    entry(b"www-authenticate", b""),             // 61
];

/// Look up a one-based HPACK index. Zero and dynamic indices return `None`.
pub fn get(index: u64) -> Option<Entry> {
    ENTRIES
        .get(usize::try_from(index.checked_sub(1)?).ok()?)
        .copied()
}

fn first(name: &[u8]) -> Option<usize> {
    // Appendix A puts "accept" after its three longer siblings. Both
    // remaining ranges are sorted and equal names are contiguous.
    let offset = if name == b"accept" {
        18
    } else if name <= ENTRIES[17].name {
        ENTRIES[..18].partition_point(|e| e.name < name)
    } else {
        19 + ENTRIES[19..].partition_point(|e| e.name < name)
    };
    ENTRIES
        .get(offset)
        .filter(|e| e.name == name)
        .map(|_| offset)
}

/// The lowest static wire index with this byte-exact name.
pub fn find_name(name: &[u8]) -> Option<u8> {
    first(name).map(|offset| offset as u8 + 1)
}

/// The static wire index with this byte-exact name and value.
pub fn find(name: &[u8], value: &[u8]) -> Option<u8> {
    let start = first(name)?;
    let offset = ENTRIES[start..]
        .iter()
        .take_while(|e| e.name == name)
        .position(|e| e.value == value)?;
    Some((start + offset) as u8 + 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_based_lookup_and_first_name() {
        for (offset, &entry) in ENTRIES.iter().enumerate() {
            let index = offset as u8 + 1;
            assert_eq!(get(index.into()), Some(entry));
            assert_eq!(find(entry.name, entry.value), Some(index));
            let first = ENTRIES.iter().position(|e| e.name == entry.name).unwrap();
            assert_eq!(find_name(entry.name), Some(first as u8 + 1));
        }
        assert_eq!(get(0), None);
        assert_eq!(get(62), None);
        assert_eq!(get(u64::MAX), None);
        assert_eq!(find(b"accept-encoding", b"gzip, deflate"), Some(16));
        assert_eq!(find_name(b"Accept"), None);
        assert_eq!(find_name(b"www-authenticate"), Some(61));
        assert_eq!(find(b":method", b"get"), None);
    }
}
