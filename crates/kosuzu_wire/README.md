# kosuzu_wire

HTTP/2 framing, settings, error codes, and connection preface codecs ([RFC 9113](https://www.rfc-editor.org/rfc/rfc9113.html)) with opt-in `SETTINGS` extensions ([RFC 8441](https://www.rfc-editor.org/rfc/rfc8441.html)) and incremental preface matching. Builds in `no_std` with `alloc` and forbids `unsafe` code.

> **Early preview (`0.1.0-alpha.1`):** Experimental preview release. Public APIs may change before stability.

Also re-exported as `kosuzu::wire` from the [`kosuzu`](https://docs.rs/kosuzu) umbrella crate.

## Installation

```toml
[dependencies]
kosuzu_wire = "0.1.0-alpha.1"
```

## Example

**Runnable example** (requires only `kosuzu_wire = "0.1.0-alpha.1"`):

```rust
use kosuzu_wire::{Codec, FrameType, Payload, Role, StreamId, flags};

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

For incremental input, decode the envelope once with `FrameHeader::decode`.
Check the frame type and stream against connection state before calling
`codec.parse(header, &mut input)` on the payload cursor. A short payload
leaves that cursor untouched. A complete rejected payload advances it to
the next frame. Use `Codec::decode` when the header is still in the input.

## Links

- Documentation: [docs.rs/kosuzu_wire](https://docs.rs/kosuzu_wire)
- Umbrella crate: [docs.rs/kosuzu](https://docs.rs/kosuzu)
- Repository: [opengensokyonet/kosuzu](https://github.com/opengensokyonet/kosuzu)

## License

Licensed under either [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option. Explanatory documentation is licensed under [CC BY 4.0](LICENSE-CC-BY).
