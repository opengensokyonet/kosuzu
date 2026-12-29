#![forbid(unsafe_code)]
use kosuzu_wire::{
    Codec, ErrorCode, FrameHeader, FrameType, MaxFrameSize, Payload, Role, Scope, StreamId,
    frame::DecodeError, io::*,
};
use std::error::Error;

const PING: &[u8] = b"\0\0\x08\x06\0\0\0\0\0abcdefgh";

fn assert_classification<E>(
    error: &ReadFrameError<E>,
    code: Option<ErrorCode>,
    scope: Option<Scope>,
) {
    assert_eq!(error.error_code(), code);
    assert_eq!(error.scope(), scope);
    match error {
        ReadFrameError::Header { source } => {
            assert_eq!(source.error_code(), code);
            assert_eq!(source.scope(), scope);
        }
        ReadFrameError::Payload { source } => {
            assert_eq!(source.error_code(), code);
            assert_eq!(source.scope(), scope);
        }
    }
}

#[test]
fn every_cut_distinguishes_eof_from_truncation() {
    let codec = Codec::new(Role::Server);
    let mut scratch = [0; 8];
    assert!(
        (&[][..])
            .sync_read_header_unpin(MaxFrameSize::MIN)
            .unwrap()
            .is_none()
    );
    assert!(
        (&[][..])
            .sync_read_frame_unpin(&codec, &mut scratch)
            .unwrap()
            .is_none()
    );
    assert!(codec.decode(&mut &[][..]).unwrap().is_none());
    for cut in 1..PING.len() {
        let mut source = &PING[..cut];
        let failure = codec.decode(&mut source).unwrap_err();
        assert_eq!(source, &PING[..cut]);
        let error = source
            .sync_read_frame_unpin(&codec, &mut scratch)
            .unwrap_err();
        assert_classification(&error, None, None);
        assert!(source.is_empty());
        if cut < 9 {
            assert!(matches!(failure, DecodeError::Header { .. }));
            let ReadFrameError::Header {
                source: ReadHeaderError::Truncated { source },
            } = error
            else {
                panic!()
            };
            assert_eq!(source.completed(), cut);
        } else {
            assert!(matches!(failure,DecodeError::Truncated{available,..} if available==cut-9));
            let ReadFrameError::Payload {
                source:
                    ReadPayloadError::Transfer {
                        source: TransferError::Truncated { header, completed },
                    },
            } = error
            else {
                panic!()
            };
            assert_eq!(completed, cut - 9);
            assert_eq!(header.length(), 8);
        }
    }
}

#[test]
fn unknown_frames_skip_exact_lengths_without_payload_storage() {
    let codec = Codec::new(Role::Server);
    for n in [0usize, 1, 511, 512, 513, 16384] {
        let mut bytes = vec![0, (n >> 8) as u8, n as u8, 0xaa, 0xfe, 128, 0, 0, 7];
        bytes.resize(9 + n, 0x42);
        bytes.extend(PING);
        let mut source = bytes.as_slice();
        let skipped = source
            .sync_read_frame_unpin(&codec, &mut [])
            .unwrap()
            .unwrap();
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
        if n != 0 {
            let mut short = &bytes[..8 + n];
            let header = short
                .sync_read_header_unpin(MaxFrameSize::MIN)
                .unwrap()
                .unwrap();
            assert!(
                matches!(short.sync_skip_payload_unpin(header),Err(TransferError::Truncated{completed,..}) if completed==n-1)
            );
            assert!(short.is_empty());
        }
    }
}

#[test]
fn header_io_and_capacity_recovery() {
    let codec = Codec::new(Role::Server);
    let mut source = PING;
    let e = source
        .sync_read_frame_unpin(&codec, &mut [0; 7])
        .unwrap_err();
    assert_classification(&e, None, None);
    let ReadFrameError::Payload {
        source: ReadPayloadError::Capacity {
            available: 7,
            header,
        },
    } = e
    else {
        panic!()
    };
    assert_eq!(source, &PING[9..]);
    let mut header_bytes = [0; 9];
    header_bytes
        .as_mut_slice()
        .sync_write_header_unpin(header)
        .unwrap();
    assert_eq!(header_bytes, &PING[..9]);
    let mut scratch = [0; 12];
    let frame = source
        .sync_read_payload_unpin(&codec, header, &mut scratch)
        .unwrap();
    assert!(matches!(frame.payload,Payload::Ping(p) if &p==b"abcdefgh"));
    assert_eq!(&scratch[8..], [0; 4]);
    assert!(source.is_empty());
    let mut sink = [0; 5];
    let err = sink
        .as_mut_slice()
        .sync_write_header_unpin(header)
        .unwrap_err();
    assert_eq!(err.completed(), 5);
    assert_eq!(sink, &PING[..5]);
}

#[test]
fn oversize_does_not_consume_a_single_payload_byte() {
    let mut source = &[0, 64, 1, 0xee, 0, 0, 0, 0, 0, 1, 2][..];
    let codec = Codec::new(Role::Client);
    let error = source.sync_read_frame_unpin(&codec, &mut []).unwrap_err();
    assert_classification(
        &error,
        Some(ErrorCode::FRAME_SIZE_ERROR),
        Some(Scope::Connection),
    );
    assert_eq!(source, [1, 2]);
    assert_eq!(error.to_string(), "cannot read frame header");
    assert!(error.source().is_some());
    assert!(
        matches!(error,ReadFrameError::Header{source:ReadHeaderError::Size{source}} if source.error_code()==ErrorCode::FRAME_SIZE_ERROR && source.length==16385)
    );
    let header =
        FrameHeader::new(16385, FrameType(0xee), 0, StreamId::ZERO, MaxFrameSize::MAX).unwrap();
    let error = source
        .sync_read_payload_unpin(&codec, header, &mut [])
        .unwrap_err();
    assert_eq!(error.error_code(), Some(ErrorCode::FRAME_SIZE_ERROR));
    assert_eq!(error.scope(), Some(Scope::Connection));
    assert!(matches!(error, ReadPayloadError::Size { .. }));
    assert_eq!(source, [1, 2]);
}

#[test]
fn stream_error_leaves_next_frame_intact() {
    let mut bytes = vec![0, 0, 4, 8, 0, 0, 0, 0, 3, 128, 0, 0, 0];
    bytes.extend(PING);
    let mut input = bytes.as_slice();
    let codec = Codec::new(Role::Server);
    let mut scratch = [0; 8];
    let e = input
        .sync_read_frame_unpin(&codec, &mut scratch)
        .unwrap_err();
    assert_classification(
        &e,
        Some(ErrorCode::PROTOCOL_ERROR),
        Some(Scope::Stream(StreamId::new(3).unwrap())),
    );
    let ReadFrameError::Payload {
        source: ReadPayloadError::Rejected { source },
    } = e
    else {
        panic!()
    };
    assert_eq!(source.scope(), Scope::Stream(StreamId::new(3).unwrap()));
    assert_eq!(source.error_code(), ErrorCode::PROTOCOL_ERROR);
    assert_eq!(input, PING);
    assert!(matches!(
        input
            .sync_read_frame_unpin(&codec, &mut scratch)
            .unwrap()
            .unwrap()
            .payload,
        Payload::Ping(_)
    ));
}

#[test]
fn incomplete_settings_has_a_protocol_code() {
    let codec = Codec::new(Role::Client);
    for (kind, code) in [(4, Some(ErrorCode::PROTOCOL_ERROR)), (0xff, None)] {
        let bytes = [0, 0, 6, kind, 0, 0, 0, 0, 0, 0, 1];
        let e = bytes
            .as_slice()
            .sync_read_frame_unpin(&codec, &mut [0; 6])
            .unwrap_err();
        assert_classification(&e, code, code.map(|_| Scope::Connection));
        assert!(matches!(
            e,
            ReadFrameError::Payload {
                source: ReadPayloadError::Transfer {
                    source: TransferError::Truncated { completed: 2, .. }
                }
            }
        ));
    }
}

#[test]
fn split_read_reports_invalid_window_setting_at_connection_scope() {
    let codec = Codec::new(Role::Client);
    let mut input = &[0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 4, 128, 0, 0, 0][..];
    let header = input
        .sync_read_header_unpin(codec.max_frame_size())
        .unwrap()
        .unwrap();
    let error = input
        .sync_read_payload_unpin(&codec, header, &mut [0; 6])
        .unwrap_err();
    assert!(input.is_empty());
    assert!(matches!(error, ReadPayloadError::Rejected { .. }));
    assert_classification(
        &ReadFrameError::Payload { source: error },
        Some(ErrorCode::FLOW_CONTROL_ERROR),
        Some(Scope::Connection),
    );
}
