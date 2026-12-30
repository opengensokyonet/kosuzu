# kosuzu

HTTP/2 connections, framing and header compression for the Open Gensokyo
Network. All three crates use `no_std` with `alloc`, forbid unsafe Rust and
are unpublished.

## Driving a connection

[`kosuzu_connection`](crates/kosuzu_connection/src/lib.rs) accepts one
duplex `nitori_io` stream. Share `ConnectionDriver::new(role, io)` in an
`Rc<RefCell<_>>` or, with the `std` feature, an `Arc<Mutex<_>>`. Poll a
single `SharedConnectionDriver` alongside tasks using `ConnectionHandle`.
The client calls `open_request()`, the server calls `accept_request()`.
Each returns independent receive and send ends. A write commits to a
two-item queue. Bound each application chunk to limit local send memory.

The default connection omits RFC 8441. Select
`ConnectionDriver::with_part(role, io, extended_connect::Part::default())`
at both ends and wait for `peer_settings()` on the client before sending
a protocol-bearing CONNECT. Only a server advertises support.
`extended_connect::Part::disabled()` disables the extension locally even
when the peer advertises it. CONNECT requests cannot carry trailers.
Successful CONNECT responses switch the stream to bidirectional DATA.

A clean read EOF stops new requests and allows pending responses to
flush. If DATA still needs credit that can no longer arrive, the driver
reports `DriveError::CreditAtEof` with the affected stream ID.

### TLS and legacy upgrades

After TLS negotiates ALPN `h2`, pass the TLS stream directly to the
driver. To send TLS `close_notify`, pass `&mut stream`, finish the driver
and release its handles, then call `stream.shutdown().await` on the TLS
stream. HTTP/2 drain can finish before a reciprocal GOAWAY arrives.
The [TLS loopback tests](crates/kosuzu_connection/tests/https2/exchange.rs)
show both shutdown orders and an authenticated Extended CONNECT tunnel.

For peers using the legacy [HTTP/1.1 upgrade](https://www.rfc-editor.org/rfc/rfc7540#section-3.2),
use [`h2c`](crates/kosuzu_connection/src/h2c.rs). The HTTP/1.1 layer
finishes the request and the 101 exchange, preserving any read-ahead.
Use `h2c::client_settings()` for the client's HTTP2-Settings payload.
Check the non-CONNECT method with `h2c::UpgradeMethod::try_from(&method)`.
Before sending 101, the server must validate the single base64url-decoded
field with `h2c::ServerSettings::decode(bytes, part)`. On rejection the
server retains the IO and can continue with HTTP/1.1. After 101, call
`h2c::server(io, method, settings)` or `h2c::client(io, method, part)`. Claim
stream 1 with `handle.take_upgrade_stream()` for the response. The
first new request uses stream 3.

## Reading and writing frames

The codec covers the connection preface, frame format, stream identifiers,
ten standard frames, six settings and error codes of
[RFC 9113](https://www.rfc-editor.org/rfc/rfc9113.html)
(§§3.4, 4, 5.1.1, 6 and 7).

1. On the server, feed the client's 24-byte prefix to `Preface::feed`.
   It stops at the first mismatch or the end of the prefix. Call `finish`
   on EOF. In both directions, use `FrameHeader::check_initial_settings`
   on the first frame and validate its payload.
2. Construct a `Codec` with the **sender's role**. Set the maximum payload
   to the limit advertised by the receiver. The initial limit is 16,384
   octets and the largest legal limit is 16,777,215.
3. Use `Codec::decode` to borrow one frame from a slice. For a byte stream,
   use the [`nitori_io` operations](crates/kosuzu_wire/src/io.rs).
   Read the header first when checking frame order. After HEADERS or
   PUSH_PROMISE without END_HEADERS, only CONTINUATION on that same stream
   is legal until END_HEADERS. Check this before skipping any unknown frame.
4. For output, `Codec::prepare` checks the complete wire-format payload and
   derives its length. Use `Outgoing::encode` with a writable buffer or
   `write_frame` with an asynchronous sink. Flush explicitly. Output clears
   unused standard flags, reserved bits and padding. Extension writers
   define their own flags.

The codec ignores deprecated priority signals after checking the layout
and rejecting self-dependencies. It maintains no priority tree. DATA exposes
the application bytes separately from the full flow-controlled length in
the header. Field block fragments stay compressed.

## Compressing field blocks

[`kosuzu_hpack`](crates/kosuzu_hpack/src/lib.rs) implements
[RFC 7541](https://www.rfc-editor.org/rfc/rfc7541.html) with prefixed
integers and Huffman coding from `iku_field_coding`. Keep one
`Encoder::new(4096)` and one `Decoder::new(4096, max_header_list_size)`
per HTTP/2 connection. Process blocks in wire order across all streams.

- Give `Decoder::decode` one complete block as a possibly segmented
  `bytes::Buf`. Consume the iterator to completion. It yields raw name
  and value bytes in order for subsequent HTTP validation. Charge each
  occurrence its decoded name and value lengths plus 32 octets.
  `set_max_field_size` adds a per-field limit. A hard limit violation,
  malformed block or unread suffix invalidates the context. Close the
  connection if decoding cannot finish.
- Pass borrowed fields with `iku_semantics::field::FieldIndexing` to
  `Encoder::encode`. Preserve `Never` when forwarding. `NoInsert` permits
  reuse of an existing entry. Huffman coding defaults to shorter payloads
  only. An undersized `bytes::BufMut` leaves both output and encoder
  unchanged, so the whole block can be retried.
- Apply `SETTINGS_HEADER_TABLE_SIZE` using `set_max_protocol_table_size`
  on the encoder when acknowledging peer settings and on the decoder
  when receiving the acknowledgement of local settings. Use
  `Encoder::set_max_table_size` to select a capacity within the limit.
  The next block carries any required minimum and final sizes.

## Settings and extensions

Apply `Settings::iter` in wire order, including repeated parameters.
Unclaimed settings are skipped. Unknown error codes keep their numeric value.
Unknown frames retain their header and are discarded in bounded chunks.

`Codec::new(Role::Server).with(ExtendedConnect)` claims
[SETTINGS_ENABLE_CONNECT_PROTOCOL](https://www.rfc-editor.org/rfc/rfc8441.html#section-3)
(identifier 8) and validates values 0 and 1. Support starts disabled.
Selecting the part sends nothing. Use `ExtendedConnect::setting(true)` to
advertise support explicitly. A client can use Extended CONNECT only after
the server advertises 1. A server ignores the client's advertisement.
The encoder rejects withdrawal within a frame. The connection must prevent
a later frame from withdrawing support.

## Safety boundaries

- Length checks precede payload reads. Known frames use caller-provided
  storage. On a capacity error, retry `read_payload` with the returned
  header and enough space. SETTINGS iteration needs no per-entry allocation.
- `Ok(None)` means EOF before any header byte. Truncation, transport
  failure and cancellation can leave a committed prefix. Discard the
  connection if the boundary is lost. A rejected complete payload carries
  its error code and connection or stream scope. Even after a stream reset,
  process compressed field blocks to keep compression state synchronized.
- The connection layer owns stream state, ID allocation, acknowledgements,
  window accounting and scheduling. It must bound aggregate buffering,
  field block bytes and consecutive CONTINUATION frames, and rate-limit
  rapid resets, empty frames and control traffic. A per-frame size limit
  alone cannot bound connection resource use. Treat GOAWAY diagnostics
  as untrusted data.

## Development

Install rustup, Bash, Python 3.11 or later and curl with TLS 1.3 and
HTTP/2 support. The HTTPS test binds a TCP listener on IPv4 loopback.
Its certificates and keys are public test fixtures only.
From the repository root run

```sh
./scripts/check.sh
```

The pinned nightly includes rustfmt, Clippy and the `x86_64-unknown-none`
target. Checks cover Git revisions in both Cargo metadata and the lockfile,
formatting, tests, documentation, lints and bare-metal builds.

## License

Software and code examples are available under [Apache-2.0](LICENSE-APACHE)
or [MIT](LICENSE-MIT), at your option. Explanatory documentation is licensed
under [CC BY 4.0](LICENSE-CC-BY). Contributors retain copyright in their
contributions. The HPACK static table and examples carry the
[RFC 7541 notice](crates/kosuzu_hpack/LICENSE-RFC7541). These licenses grant
no trademark rights to project names or logos.
