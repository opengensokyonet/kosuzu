# kosuzu

HTTP/2 framing, HPACK header compression, and connection driver for [Open Gensokyo Network](https://github.com/opengensokyonet), administratively supported by Starspun Works.

`kosuzu` is a thin `no_std` (with `alloc`) umbrella crate re-exporting `kosuzu_wire`, `kosuzu_hpack`, and `kosuzu_connection` behind Cargo features, with `#![forbid(unsafe_code)]`.

> **Early preview (`0.1.0-alpha.1`):** Experimental preview release. Public APIs may change before stability. Nightly Rust is required when `wire` or `connection` is enabled.

## Feature flags

| Feature | Default | Re-exported module | Underlying crate | Notes |
| --- | --- | --- | --- | --- |
| `wire` | yes | `kosuzu::wire` | [`kosuzu_wire`](https://docs.rs/kosuzu_wire) | RFC 9113 HTTP/2 framing, settings, preface, and `nitori_io` frame ops. |
| `hpack` | yes | `kosuzu::hpack` | [`kosuzu_hpack`](https://docs.rs/kosuzu_hpack) | RFC 7541 HPACK header block encoder and decoder. |
| `connection` | yes | `kosuzu::connection` | [`kosuzu_connection`](https://docs.rs/kosuzu_connection) | Multiplexed HTTP/2 connection driver, RFC 8441 Extended CONNECT, and `h2c`. Implies `wire` and `hpack`. |
| `std` | no | — | — | Enables `kosuzu_connection/std` for a `Send` driver with `Arc<Mutex<_>>`. |

## Installation

Default `no_std + alloc` features (`wire`, `hpack`, `connection`):

```toml
[dependencies]
kosuzu = "0.1.0-alpha.1"
```

With `std` enabled for cross-thread `Arc<Mutex<_>>` driving:

```toml
[dependencies]
kosuzu = { version = "0.1.0-alpha.1", features = ["std"] }
```

HPACK only:

```toml
[dependencies]
kosuzu = { version = "0.1.0-alpha.1", default-features = false, features = ["hpack"] }
```

## Choosing `kosuzu` vs subcrates

Use `kosuzu` when you want a single dependency for HTTP/2 framing, HPACK, and connection driving. Depend directly on `kosuzu_hpack` or `kosuzu_wire` if you only need header compression or low-level frame codecs.

## Quick start

### Stateful HPACK header compression (`kosuzu::hpack`)

**Runnable example** — requires `kosuzu = "0.1.0-alpha.1"` and `iku_semantics = "0.1.0-alpha.1"` in `Cargo.toml`:

```toml
[dependencies]
kosuzu = "0.1.0-alpha.1"
iku_semantics = "0.1.0-alpha.1"
```

Keep one `Encoder` and one `Decoder` per connection, exhausting each `decoder.decode(block)` iterator in connection wire order across all streams:

```rust
use iku_semantics::field::FieldIndexing;
use kosuzu::hpack::{Decoder, Encoder, Field};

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

    let mut first = Vec::new();
    encoder.encode(&fields, &mut first)?;
    let mut second = Vec::new();
    encoder.encode(&fields, &mut second)?;
    assert!(second.len() < first.len());

    for block in [first.as_slice(), second.as_slice()] {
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

### Multiplexed HTTP/2 over `kasen_record` (ALPN `h2`)

**Integration excerpt** — inside an async context with a connected duplex `nitori_io` transport `io` and a `tls_config` offering ALPN `h2` against a concurrently running server. Direct dependencies (including `tokio`'s `macros` and `rt` features for `tokio::try_join!`):

```toml
[dependencies]
bytes = "1.12.1"
iku_semantics = "0.1.0-alpha.1"
kasen_record = "0.1.0-alpha.1"
kosuzu = "0.1.0-alpha.1"
tokio = { version = "1", features = ["macros", "rt"] }
```

`send_headers` takes owned `Field<Bytes>` (not borrowed `Field::new`), 1xx informational responses precede the final `Control::Response`, and trailers arrive as `Event::Headers` with `Control::Trailers`:

```rust,ignore
use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use iku_semantics::{field::FieldIndexing, status::StatusClass};
use kasen_record::{ClientRecordOptions, connect};
use kosuzu::connection::{
    ConnectionDriver, ConnectionHandle, Control, Event, SharedConnectionDriver,
};
use kosuzu::hpack::Field;
use kosuzu::wire::Role;

let mut tls = connect(io, tls_config, ClientRecordOptions::default()).await?;
if tls.alpn() != Some(&b"h2"[..]) {
    return Err("server did not negotiate ALPN h2".into());
}

{
    let shared = Rc::new(RefCell::new(ConnectionDriver::new(Role::Client, &mut tls)));
    let driver = SharedConnectionDriver::new(shared.clone())?;
    let handle = ConnectionHandle::new(shared);

    let drive = async move { Ok::<_, Box<dyn std::error::Error>>(driver.await?) };
    let exchange = async move {
        let mut stream = handle.open_request().await?;
        let fields: [Field<Bytes>; 4] = [
            (&b":method"[..], &b"GET"[..]),
            (&b":scheme"[..], &b"https"[..]),
            (&b":authority"[..], &b"example.org"[..]),
            (&b":path"[..], &b"/"[..]),
        ]
        .map(|(name, value)| Field {
            name: Bytes::from_static(name),
            value: Bytes::from_static(value),
            indexing: FieldIndexing::Allow,
        });
        stream.send.send_headers(&fields, true).await?;

        while let Some(event) = stream.receive.receive().await? {
            match event {
                Event::Headers(headers) => match headers.control {
                    Control::Response(status)
                        if status.value.class() == StatusClass::Informational =>
                    {
                        // Skip 1xx informational responses (such as 103 Early Hints).
                    }
                    Control::Response(status) => assert_eq!(status.value.get(), 200),
                    Control::Trailers => {}
                    _ => {}
                },
                Event::Data(_chunk) => {}
            }
        }
        handle.send_goaway()?;
        Ok::<(), Box<dyn std::error::Error>>(())
    };

    let (_end, ()) = tokio::try_join!(drive, exchange)?;
}

tls.shutdown().await?;
```

See `crates/kosuzu_connection/tests/https2/exchange.rs` in the repository for full runnable client/server multiplexing, dynamic HPACK reuse, Extended CONNECT tunnels, `GOAWAY` drain, and TLS `close_notify` ordering.

## Links

- Documentation: [docs.rs/kosuzu](https://docs.rs/kosuzu)
- Repository: [opengensokyonet/kosuzu](https://github.com/opengensokyonet/kosuzu)

## License

Licensed under either [Apache-2.0](https://github.com/opengensokyonet/kosuzu/blob/main/LICENSE-APACHE) or [MIT](https://github.com/opengensokyonet/kosuzu/blob/main/LICENSE-MIT), at your option. The HPACK static table and examples carry the [IETF notice for RFC 7541](https://github.com/opengensokyonet/kosuzu/blob/main/crates/kosuzu_hpack/LICENSE-RFC7541). Explanatory documentation is licensed under [CC BY 4.0](https://github.com/opengensokyonet/kosuzu/blob/main/LICENSE-CC-BY).
