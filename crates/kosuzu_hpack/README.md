# kosuzu_hpack

Stateful HPACK header block encoder and decoder for HTTP/2 ([RFC 7541](https://www.rfc-editor.org/rfc/rfc7541.html)) built on `iku_field_coding` and `iku_semantics::field::FieldIndexing`. Builds in `no_std` with `alloc` and forbids `unsafe` code.

> **Early preview (`0.1.0-alpha.2`):** Experimental preview release. Public APIs may change before stability.

Also re-exported as `kosuzu::hpack` from the [`kosuzu`](https://docs.rs/kosuzu) umbrella crate.

## Installation

```toml
[dependencies]
kosuzu_hpack = "0.1.0-alpha.2"
iku_semantics = "0.1.0-alpha.2"
```

## Example

**Runnable example** — keep one `Encoder` and one `Decoder` per connection, process complete header blocks strictly in connection-level wire order across all streams, and always exhaust the `decoder.decode(block)` iterator to completion so dynamic-table updates stay synchronized. Repeated non-sensitive headers compress via the dynamic table, while `FieldIndexing::Never` (such as `authorization`) is never indexed and preserves its forwarding policy across hops:

```rust
use iku_semantics::field::FieldIndexing;
use kosuzu_hpack::{Decoder, Encoder, Field};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut encoder = Encoder::new(4096);
    let mut decoder = Decoder::new(4096, 8192);
    let fields = [
        Field::new(b":method", b"GET", FieldIndexing::Allow),
        Field::new(
            b"x-custom-header",
            b"repeated-header-value-0123456789",
            FieldIndexing::Allow,
        ),
        Field::new(b"authorization", b"opaque", FieldIndexing::Never),
    ];

    let mut first_block = Vec::new();
    encoder.encode(&fields, &mut first_block)?;

    let mut second_block = Vec::new();
    encoder.encode(&fields, &mut second_block)?;
    assert!(second_block.len() < first_block.len());

    // Decode every block in wire order and consume the entire iterator.
    for block in [first_block.as_slice(), second_block.as_slice()] {
        for field in decoder.decode(block) {
            let field = field?;
            if field.name == "authorization" {
                assert_eq!(field.indexing, FieldIndexing::Never);
            }
        }
    }
    Ok(())
}
```

## Links

- Documentation: [docs.rs/kosuzu_hpack](https://docs.rs/kosuzu_hpack)
- Umbrella crate: [docs.rs/kosuzu](https://docs.rs/kosuzu)
- Repository: [opengensokyonet/kosuzu](https://github.com/opengensokyonet/kosuzu)

## License

Licensed under either [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option. The HPACK static table and examples carry the [IETF notice for RFC 7541](LICENSE-RFC7541). Explanatory documentation is licensed under [CC BY 4.0](LICENSE-CC-BY).
