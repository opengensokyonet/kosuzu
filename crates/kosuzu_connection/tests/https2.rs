//! HTTP/2 exchanges over TLS 1.3 with ALPN negotiation.

mod https2 {
    use iku_semantics::field::FieldIndexing;
    use kosuzu_hpack::Field;
    use memory::{join, pair, run};
    mod curl;
    mod exchange;
    mod memory;
    mod tls;
    fn field(name: &'static str, value: &'static str) -> Field {
        Field {
            name: name.into(),
            value: value.into(),
            indexing: FieldIndexing::Allow,
        }
    }
}
