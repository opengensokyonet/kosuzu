//! Frame decoder cursor behavior for incomplete, unknown, and invalid frames.

use kosuzu_wire::{
    Codec, ErrorCode, FrameHeader, FrameType, MaxFrameSize, Payload, Role, Scope, StreamId,
    frame::DecodeError, header::DecodeHeaderError,
};

const PING: &[u8] = b"\0\0\x08\x06\0\0\0\0\0abcdefgh";

#[test]
fn every_cut_preserves_the_incomplete_cursor() {
    let codec = Codec::new(Role::Server);
    assert!(codec.decode(&mut &[][..]).unwrap().is_none());
    for cut in 1..PING.len() {
        let mut source = &PING[..cut];
        let error = codec.decode(&mut source).unwrap_err();
        assert_eq!(source, &PING[..cut]);
        if cut < FrameHeader::LEN {
            assert!(
                matches!(error, DecodeError::Header { source: DecodeHeaderError::Truncated { available } } if available == cut)
            );
        } else {
            let header = FrameHeader::decode(&mut source, codec.max_frame_size()).unwrap();
            for failure in [error, codec.parse(header, &mut source).unwrap_err()] {
                assert!(
                    matches!(failure, DecodeError::Truncated { available, .. } if available == cut - FrameHeader::LEN)
                );
            }
            assert_eq!(source, &PING[FrameHeader::LEN..cut]);
        }
    }
}

#[test]
fn unknown_frames_consume_exactly_their_declared_length() {
    let codec = Codec::new(Role::Server);
    for n in [0usize, 1, 511, 512, 513, 16384] {
        let mut bytes = vec![0, (n >> 8) as u8, n as u8, 0xaa, 0xfe, 128, 0, 0, 7];
        bytes.resize(9 + n, 0x42);
        bytes.extend(PING);
        let mut source = bytes.as_slice();
        let header = FrameHeader::decode(&mut source, codec.max_frame_size()).unwrap();
        let skipped = codec.parse(header, &mut source).unwrap();
        assert_eq!(skipped.header.kind(), FrameType(0xaa));
        assert_eq!(skipped.header.stream_id().get(), 7);
        assert_eq!(skipped.header.flags(), 0xfe);
        assert_eq!(skipped.header.length(), n);
        assert!(matches!(skipped.payload, Payload::Unknown));
        assert_eq!(source, PING);
        let mut input = bytes.as_slice();
        let frame = codec.decode(&mut input).unwrap().unwrap();
        assert_eq!(frame.header, skipped.header);
        assert_eq!(input, PING);
    }
}

#[test]
fn stricter_codec_rechecks_the_limit_before_reading_payload() {
    let codec = Codec::new(Role::Client);
    let header =
        FrameHeader::new(16385, FrameType(0xee), 0, StreamId::ZERO, MaxFrameSize::MAX).unwrap();
    let mut source = PING;
    let DecodeError::Header {
        source: DecodeHeaderError::Size { source: size },
    } = codec.parse(header, &mut source).unwrap_err()
    else {
        panic!()
    };
    assert_eq!(size.length(), header.length());
    assert_eq!(size.limit(), codec.max_frame_size());
    assert_eq!(source, PING);
}

#[test]
fn rejected_payloads_leave_the_next_frame_intact() {
    let codec = Codec::new(Role::Client);
    for (bytes, scope, code) in [
        (
            vec![0, 0, 4, 8, 0, 0, 0, 0, 3, 128, 0, 0, 0],
            Scope::Stream(StreamId::new(3).unwrap()),
            ErrorCode::PROTOCOL_ERROR,
        ),
        (
            vec![0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 4, 128, 0, 0, 0],
            Scope::Connection,
            ErrorCode::FLOW_CONTROL_ERROR,
        ),
    ] {
        let bytes = [bytes.as_slice(), PING].concat();
        let mut input = bytes.as_slice();
        let mut whole = input;
        let header = FrameHeader::decode(&mut input, codec.max_frame_size()).unwrap();
        for error in [
            codec.decode(&mut whole).unwrap_err(),
            codec.parse(header, &mut input).unwrap_err(),
        ] {
            let DecodeError::Payload { source } = error else {
                panic!()
            };
            assert_eq!(source.scope(), scope);
            assert_eq!(source.error_code(), code);
        }
        assert_eq!(whole, PING);
        assert_eq!(input, PING);
    }
}
