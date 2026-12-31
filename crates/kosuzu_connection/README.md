# kosuzu_connection

Multiplexed HTTP/2 connection driver and independent request stream ends over a single duplex `nitori_io` byte stream ([RFC 9113](https://www.rfc-editor.org/rfc/rfc9113.html)), with opt-in Extended CONNECT ([RFC 8441](https://www.rfc-editor.org/rfc/rfc8441.html)) and legacy `h2c` upgrade handoff ([RFC 7540 §3.2](https://www.rfc-editor.org/rfc/rfc7540#section-3.2)). Builds in `no_std` with `alloc`, forbids `unsafe` code, and requires no executor or timer.

> **Early preview (`0.1.0-alpha.1`):** Experimental preview release. Public APIs may change before stability. Nightly Rust is required (`impl_trait_in_assoc_type`).

Also re-exported as `kosuzu::connection` from the [`kosuzu`](https://docs.rs/kosuzu) umbrella crate.

## Feature flags

- `std` *(opt-in)*: enables `nitori_driver/std` and `nitori_sync/std` for a `Send` connection driver backed by `Arc<Mutex<_>>`. Without `std`, share `ConnectionDriver` in an `Rc<RefCell<_>>`.

## Installation

Default (`no_std + alloc`):

```toml
[dependencies]
kosuzu_connection = "0.1.0-alpha.1"
```

With `std` enabled:

```toml
[dependencies]
kosuzu_connection = { version = "0.1.0-alpha.1", features = ["std"] }
```

## Overview

- **`ConnectionDriver`, `SharedConnectionDriver`, & `ConnectionHandle`**: drive one duplex `nitori_io` stream with independent `ReceiveEnd` / `SendEnd` stream halves (`BidirectionalStream`).
- **Extensions & upgrades**: `extended_connect::Part` enables RFC 8441 Extended CONNECT; `h2c` validates `HTTP2-Settings` and hands off stream 1 after an HTTP/1.1 `101 Switching Protocols` exchange.
- **Bounded work**: server push is disabled, with built-in stream, header, flow-control, control-queue, and burst limits.

## Quick start

### Multiplexed HTTP/2 server over `kasen_record`

**Integration excerpt** — requires `kosuzu_connection = "0.1.0-alpha.1"`, `kosuzu_hpack = "0.1.0-alpha.1"`, `kosuzu_wire = "0.1.0-alpha.1"`, `iku_semantics = "0.1.0-alpha.1"`, `bytes = "1.12.1"`, and `tokio`, inside an async function with an accepted `kasen_record::TlsStream` (`tls`) that negotiated ALPN `h2`.

Share a `ConnectionDriver` in an `Rc<RefCell<_>>` (or `Arc<Mutex<_>>` with the `std` feature) and poll `SharedConnectionDriver` concurrently with tasks holding cloned `ConnectionHandle`s (`tokio::try_join!`). Passing `&mut tls` lets you call `tls.shutdown().await?` once the driver and all handles drop. Note that `send_headers` expects owned `Field<Bytes>`, `req.method()` requires importing `iku_semantics::head::RequestControl`, and trailing headers arrive as `Event::Headers` with `Control::Trailers`:

```rust,ignore
use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use iku_semantics::{field::FieldIndexing, head::RequestControl as _};
use kosuzu_connection::{
    AcceptRequestError, ConnectionDriver, ConnectionHandle, Control, Event, SharedConnectionDriver,
};
use kosuzu_hpack::Field;
use kosuzu_wire::Role;

{
    let shared = Rc::new(RefCell::new(ConnectionDriver::new(Role::Server, &mut tls)));
    let driver = SharedConnectionDriver::new(shared.clone())?;
    let handle = ConnectionHandle::new(shared);

    let drive = async move { Ok::<_, Box<dyn std::error::Error>>(driver.await?) };
    let serve = async move {
        let status: [Field<Bytes>; 1] = [Field {
            name: Bytes::from_static(b":status"),
            value: Bytes::from_static(b"200"),
            indexing: FieldIndexing::Allow,
        }];
        loop {
            let mut stream = match handle.accept_request().await {
                Ok(stream) => stream,
                Err(AcceptRequestError::Draining) | Err(AcceptRequestError::Wait { .. }) => break,
                Err(err) => return Err(err.into()),
            };
            while let Some(event) = stream.receive.receive().await? {
                match event {
                    Event::Headers(headers) => match headers.control {
                        Control::Request(req) => {
                            let _method = req.method();
                        }
                        Control::Trailers => {
                            // Inspect trailing `headers.fields` here.
                        }
                        _ => {}
                    },
                    Event::Data(_chunk) => {}
                }
            }
            stream.send.send_headers(&status, false).await?;
            stream.send.send_data(b"hello over h2", true).await?;
        }
        Ok::<(), Box<dyn std::error::Error>>(())
    };

    let (_end, ()) = tokio::try_join!(drive, serve)?;
}

tls.shutdown().await?;
```

See `crates/kosuzu_connection/tests/https2/exchange.rs` in the repository for full runnable client/server multiplexing, dynamic HPACK reuse, Extended CONNECT tunnels, and graceful `GOAWAY` + TLS `close_notify` shutdown.

## Links

- Documentation: [docs.rs/kosuzu_connection](https://docs.rs/kosuzu_connection)
- Umbrella crate: [docs.rs/kosuzu](https://docs.rs/kosuzu)
- Repository: [opengensokyonet/kosuzu](https://github.com/opengensokyonet/kosuzu)

## License

Licensed under either [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option. Explanatory documentation is licensed under [CC BY 4.0](LICENSE-CC-BY).
