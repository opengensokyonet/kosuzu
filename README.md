# kosuzu

HTTP/2 connections, framing, and HPACK header compression for [Open Gensokyo Network](https://github.com/opengensokyonet), administratively supported by Starspun Works.

`kosuzu` implements HTTP/2 framing (RFC 9113), HPACK header compression (RFC 7541), Extended CONNECT negotiation (RFC 8441), legacy HTTP/1.1 `h2c` upgrade handoff (RFC 7540 §3.2), and a multiplexed HTTP/2 connection driver built on `iku` HTTP semantics and `nitori_driver` / `nitori_io`. All crates support `no_std` with `alloc` and forbid `unsafe` code.

> **Early preview (`0.1.0-alpha.1`):** All crates in this repository are experimental preview releases. Public APIs and feature sets may change before stability. Nightly Rust is required for `kosuzu_wire`, `kosuzu_connection`, and default `kosuzu` features (see [Development](#development)).

Source: [opengensokyonet/kosuzu](https://github.com/opengensokyonet/kosuzu).

## Crates

| Crate | Purpose | `no_std` |
| --- | --- | --- |
| [`kosuzu`](crates/kosuzu/README.md) | Thin umbrella crate re-exporting `kosuzu_wire`, `kosuzu_hpack`, and `kosuzu_connection` behind Cargo features. | yes (`alloc`) |
| [`kosuzu_wire`](crates/kosuzu_wire/README.md) | HTTP/2 connection preface, 10 standard frames, 6 settings, error codes, and opt-in `SETTINGS` extensions (RFC 9113). | yes (`alloc`) |
| [`kosuzu_hpack`](crates/kosuzu_hpack/README.md) | Stateful HPACK header block encoder and decoder (RFC 7541) built on `iku_field_coding` and `iku_semantics::field::FieldIndexing`. | yes (`alloc`) |
| [`kosuzu_connection`](crates/kosuzu_connection/README.md) | Multiplexed HTTP/2 connection driver, independent stream send/receive ends, RFC 8441 Extended CONNECT, and `h2c` upgrade support. | yes (`alloc`; opt-in `std` for `Send` `Arc<Mutex<_>>` driver) |

### Choosing between `kosuzu` and individual crates

- **Use `kosuzu`** when you want one dependency exposing `kosuzu::wire`, `kosuzu::hpack`, and `kosuzu::connection` with Cargo feature selection.
- **Use fine-grained subcrates directly** when you only need one layer—for example, `kosuzu_hpack` alone for RFC 7541 compression without `nitori_driver`, or `kosuzu_wire` alone for low-level HTTP/2 frame parsing.

## Installation

Default features (`wire`, `hpack`, `connection`, `no_std + alloc`):

```toml
[dependencies]
kosuzu = "0.1.0-alpha.1"
```

Enable `std` for a `Send` connection driver backed by `Arc<Mutex<_>>`:

```toml
[dependencies]
kosuzu = { version = "0.1.0-alpha.1", features = ["std"] }
```

Or depend on an individual crate directly:

```toml
[dependencies]
kosuzu_hpack = "0.1.0-alpha.1"
```

## Quick start

### Stateful HPACK compression and `Never` indexing preservation (`kosuzu::hpack`)

**Runnable example** — requires `kosuzu = "0.1.0-alpha.1"` and `iku_semantics = "0.1.0-alpha.1"`. Keep one `Encoder` and one `Decoder` per connection, and consume each decoded iterator to completion in wire order across all streams: repeated non-sensitive headers shrink via the dynamic table, while `FieldIndexing::Never` (such as `authorization`) is preserved end to end:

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

    let mut first_block = Vec::new();
    encoder.encode(&fields, &mut first_block)?;

    let mut second_block = Vec::new();
    encoder.encode(&fields, &mut second_block)?;
    assert!(second_block.len() < first_block.len());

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

### Encoding and decoding an HTTP/2 frame (`kosuzu::wire`)

**Runnable example** — requires only `kosuzu = "0.1.0-alpha.1"`:

```rust
use kosuzu::wire::{Codec, FrameType, Payload, Role, StreamId, flags};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let codec = Codec::new(Role::Client);
    let mut bytes = [0u8; 12];
    codec
        .prepare(FrameType::DATA, flags::END_STREAM, StreamId::new(1)?, b"end")?
        .encode(&mut bytes.as_mut_slice())?;

    let frame = codec.decode(&mut bytes.as_slice())?.unwrap();
    assert!(matches!(frame.payload, Payload::Data(b"end")));
    Ok(())
}
```

### Multiplexed HTTP/2 client over TLS (`kosuzu::connection` + `kasen_record`)

**Integration excerpt** — inside an async function with a connected duplex `nitori_io` transport `io` and a `tls_config` offering ALPN `h2` against a concurrently running server. Direct dependencies (note `tokio` needs the `macros` and `rt` features for `tokio::try_join!`):

```toml
[dependencies]
bytes = "1.12.1"
iku_semantics = "0.1.0-alpha.1"
kasen_record = "0.1.0-alpha.1"
kosuzu = "0.1.0-alpha.1"
tokio = { version = "1", features = ["macros", "rt"] }
```

After negotiating ALPN `h2` with `kasen_record`, borrow `&mut tls` into `ConnectionDriver`, drive `SharedConnectionDriver` concurrently with application tasks holding cloned `ConnectionHandle`s (`tokio::try_join!`), initiate graceful shutdown with `handle.send_goaway()?`, and call `tls.shutdown().await?` once the driver and all handles are dropped. Note that `send_headers` accepts owned `Field<Bytes>` (the default type parameter of `Field`), not borrowed `Field<&[u8]>` returned by `Field::new`, and trailing field sections arrive as `Event::Headers` with `Control::Trailers`:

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

// Prerequisites: connected duplex `io` and `tls_config` offering ALPN `h2`.
let mut tls = connect(io, tls_config, ClientRecordOptions::default()).await?;
if tls.alpn() != Some(&b"h2"[..]) {
    return Err("server did not negotiate ALPN h2".into());
}

{
    let shared = Rc::new(RefCell::new(ConnectionDriver::new(Role::Client, &mut tls)));
    let driver = SharedConnectionDriver::new(shared.clone())?;
    let handle = ConnectionHandle::new(shared);

    let drive = async move { Ok::<_, Box<dyn std::error::Error>>(driver.await?) };
    let requests = async move {
        // Open multiple concurrent streams on one connection:
        let mut first = handle.open_request().await?;
        let mut second = handle.open_request().await?;

        // `send_headers` expects owned `Field<Bytes>`, not borrowed `Field::new`.
        let head = |path: &'static [u8]| -> [Field<Bytes>; 4] {
            [
                (&b":method"[..], &b"POST"[..]),
                (&b":scheme"[..], &b"https"[..]),
                (&b":authority"[..], &b"example.org"[..]),
                (&b":path"[..], path),
            ]
            .map(|(name, value)| Field {
                name: Bytes::from_static(name),
                value: Bytes::from_static(value),
                indexing: FieldIndexing::Allow,
            })
        };

        first.send.send_headers(&head(b"/slow"), false).await?;
        first.send.send_data(b"payload-1", true).await?;

        second.send.send_headers(&head(b"/fast"), false).await?;
        second.send.send_data(b"payload-2", true).await?;

        for stream in [&mut second, &mut first] {
            while let Some(event) = stream.receive.receive().await? {
                match event {
                    Event::Headers(headers) => match headers.control {
                        Control::Response(status)
                            if status.value.class() == StatusClass::Informational =>
                        {
                            // Skip 1xx informational responses (such as 103 Early Hints).
                        }
                        Control::Response(status) => assert_eq!(status.value.get(), 200),
                        Control::Trailers => {
                            // Inspect trailing `headers.fields` here.
                        }
                        _ => {}
                    },
                    Event::Data(_chunk) => {}
                }
            }
        }

        // Initiate graceful HTTP/2 drain so `driver` can finish cleanly.
        handle.send_goaway()?;
        Ok::<(), Box<dyn std::error::Error>>(())
    };

    let (_end, ()) = tokio::try_join!(drive, requests)?;
}

// Once `driver` and all handles are dropped, send TLS `close_notify`:
tls.shutdown().await?;
```

On the server side, construct `ConnectionDriver::new(Role::Server, &mut tls)` and accept concurrent request streams with `handle.accept_request().await?`, importing `iku_semantics::head::RequestControl` to inspect `req.method()`, replying with `Field<Bytes>` headers via `stream.send.send_headers(&status, false).await?` and `stream.send.send_data(body, true).await?`, and draining with `handle.send_goaway()?`. See [`crates/kosuzu_connection/tests/https2/exchange.rs`](crates/kosuzu_connection/tests/https2/exchange.rs) for full runnable multiplexed exchanges (concurrent slow and fast streams, dynamic HPACK reuse, Extended CONNECT tunnels, `GOAWAY` drain, and TLS shutdown ordering).

## Driving a connection

`kosuzu::connection` (`kosuzu_connection`) accepts one duplex `nitori_io` stream. Share `ConnectionDriver::new(role, io)` in an `Rc<RefCell<_>>` or, with the `std` feature, an `Arc<Mutex<_>>`. Poll a single `SharedConnectionDriver` alongside application tasks holding a cloned `ConnectionHandle`. The client calls `open_request()`, and the server calls `accept_request()`, each returning independent `ReceiveEnd` and `SendEnd` halves in a `BidirectionalStream`. A write commits to a two-item queue; bound each application chunk to limit local send memory.

The default connection omits RFC 8441 Extended CONNECT. Select `ConnectionDriver::with_part(role, io, extended_connect::Part::default())` at both ends and wait for `peer_settings()` on the client before sending a protocol-bearing `CONNECT`. Only a server advertises support; `extended_connect::Part::disabled()` keeps the extension installed locally without authorizing requests. `CONNECT` requests cannot carry trailers, and successful `CONNECT` responses switch the stream to bidirectional `DATA`.

A clean read EOF stops new requests and allows pending responses to flush. If `DATA` still needs flow-control credit that can no longer arrive, the driver reports `DriveError::CreditAtEof` with the affected stream ID.

### TLS and legacy `h2c` upgrades

After TLS negotiates ALPN `h2`, pass the TLS stream directly to `ConnectionDriver`. To send TLS `close_notify`, pass `&mut stream`, finish the driver and release its handles, then call `stream.shutdown().await` on the TLS stream (HTTP/2 drain can finish before a reciprocal `GOAWAY` arrives). See [`crates/kosuzu_connection/tests/https2/exchange.rs`](crates/kosuzu_connection/tests/https2/exchange.rs) for both shutdown orders and an authenticated Extended CONNECT tunnel.

For peers using the legacy [HTTP/1.1 upgrade](https://www.rfc-editor.org/rfc/rfc7540#section-3.2), use `kosuzu::connection::h2c`:

1. Use `h2c::client_settings()` for the client's `HTTP2-Settings` payload and check the non-`CONNECT` method with `h2c::UpgradeMethod::try_from(&method)`.
2. Before sending `101`, the server validates the single base64url-decoded field with `h2c::ServerSettings::decode(bytes, part)`. On rejection, the server retains the I/O stream and can continue with HTTP/1.1.
3. After the HTTP/1.1 layer finishes the `101` exchange (preserving read-ahead), call `h2c::server(io, method, settings)` or `h2c::client(io, method, part)`. Claim stream 1 with `handle.take_upgrade_stream()` for the response; the first new request uses stream 3.

## Framing, HPACK, and safety boundaries

- **Wire framing (`kosuzu_wire`)**: Covers the 24-byte client preface (`Preface::feed`), frame format, stream identifiers, 10 standard frames, 6 settings, and error codes of RFC 9113 (§§3.4, 4, 5.1.1, 6, 7). Construct a `Codec` with the **sender's role** and the receiver's advertised maximum payload size (initial 16,384 octets; maximum legal 16,777,215). `Codec::new(Role::Server).with(ExtendedConnect)` claims `SETTINGS_ENABLE_CONNECT_PROTOCOL` (ID 8, values `0`/`1`). Deprecated priority signals are syntax-checked (rejecting self-dependencies) and ignored; no priority tree is maintained.
- **HPACK (`kosuzu_hpack`)**: Keep one `Encoder` and one `Decoder` per connection, processing complete field blocks in wire order across all streams. Feed segmented `bytes::Buf` inputs to `Decoder::decode` and exhaust the iterator to completion. Pass `iku_semantics::field::FieldIndexing` to `Encoder::encode`, preserving `Never` when forwarding; undersized `BufMut` destinations leave both output and encoder state unchanged. Apply `SETTINGS_HEADER_TABLE_SIZE` via `set_max_protocol_table_size` and select a local cap with `Encoder::set_max_table_size`.
- **Bounded work (`kosuzu_connection`)**: Server push is disabled. Defaults cap retained streams at 100 (65,535 bytes receive credit each), retained connection `DATA` at 1 MiB, header lists and compressed blocks at 64 KiB each, 16 `CONTINUATION` frames and 16 informational responses per stream, 2,048 queued control frames, and burst counters for resets (128), empty nonterminal `DATA` frames (128), and control/unknown frames (1,024). Treat `GOAWAY` debug data as untrusted bytes.

## Specifications

| Specification | Status | Crates | Notes |
| --- | --- | --- | --- |
| [RFC 7541](https://www.rfc-editor.org/rfc/rfc7541) HPACK: Header Compression for HTTP/2 | Implemented | `kosuzu_hpack` | Dynamic/static tables, Huffman coding (via `iku_field_coding`), and per-field `FieldIndexing` preservation. |
| [RFC 9113](https://www.rfc-editor.org/rfc/rfc9113) HTTP/2 | Implemented | `kosuzu_wire`, `kosuzu_connection` | Client-initiated request streams, framing, settings, flow control, GOAWAY drain, and burst/DoS bounds. Server push is disabled; deprecated priority trees are not maintained. |
| [RFC 8441](https://www.rfc-editor.org/rfc/rfc8441) Bootstrapping WebSockets with HTTP/2 | Implemented | `kosuzu_wire`, `kosuzu_connection` | Opt-in `SETTINGS_ENABLE_CONNECT_PROTOCOL` and Extended CONNECT stream switching. |
| [RFC 7540 §3.2](https://www.rfc-editor.org/rfc/rfc7540#section-3.2) Starting HTTP/2 for `http` URIs (`h2c`) | Implemented | `kosuzu_connection` | `h2c` settings validation and stream-1 upgrade handoff. |

## Development

Install [rustup](https://rustup.rs/), Bash, Python 3.11 or later, and `curl` with TLS 1.3 and HTTP/2 support. `rust-toolchain.toml` pins `nightly-2026-12-22` with `rustfmt`, `clippy`, and the `x86_64-unknown-none` target. Nightly language features (`impl_trait_in_assoc_type`) are required by `kosuzu_wire` and `kosuzu_connection`. The HTTPS/2 loopback test binds a TCP listener on IPv4 loopback using public test-only fixtures.

Build local API documentation:

```sh
cargo doc --workspace --all-features --no-deps --open
```

Run the full repository verification script from the repository root:

```sh
scripts/check.sh
```

`scripts/check.sh` verifies dependency pins against `Cargo.toml` and `Cargo.lock`, then runs formatting, Clippy (default and all features), unit/integration tests and doctests, documentation with `-D warnings`, and `x86_64-unknown-none` bare-metal `no_std` builds and lints.

## License

Software and code examples are licensed under either [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option. Explanatory documentation is licensed under [CC BY 4.0](LICENSE-CC-BY). Contributors retain copyright in their contributions. The HPACK static table and examples carry the [IETF notice for RFC 7541](crates/kosuzu_hpack/LICENSE-RFC7541). Project names and logos are not licensed as trademarks by these licenses.
