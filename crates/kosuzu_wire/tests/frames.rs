#![forbid(unsafe_code)]
use kosuzu_wire::{
    Codec, ErrorCode as Code, FrameHeader, FrameType as T, MaxFrameSize, Payload, Role, Scope,
    StreamId,
    flags::*,
    frame::{DecodeError, PayloadError, PrepareError, ViolationError},
    header::{DecodeHeaderError, InitialSettingsError},
    io::{ReadFrameHostExt as _, WriteFrameHostExt as _},
};
use std::error::Error;

fn id(n: u32) -> StreamId {
    StreamId::new(n).unwrap()
}
fn wire(kind: T, flags: u8, stream: u32, body: &[u8]) -> Vec<u8> {
    let mut bytes = (body.len() as u32).to_be_bytes()[1..].to_vec();
    bytes.extend([kind.0, flags]);
    bytes.extend(stream.to_be_bytes());
    bytes.extend(body);
    bytes
}
#[test]
fn lengths_reserved_bit_and_atomic_capacity() {
    assert_eq!(MaxFrameSize::default().get(), 16384);
    for bad in [0, 16383, 16777216, u32::MAX] {
        assert_eq!(MaxFrameSize::new(bad).unwrap_err().value, bad);
    }
    for length in [0, 1, 16384, 16385, 65535, 65536, 16777215] {
        let limit = MaxFrameSize::new((length as u32).max(16384)).unwrap();
        let header = FrameHeader::new(length, T::DATA, 0xff, StreamId::MAX, limit).unwrap();
        let mut bytes = [0; 10];
        header.encode(&mut bytes.as_mut_slice()).unwrap();
        assert_eq!(&bytes[..3], &(length as u32).to_be_bytes()[1..]);
        assert_eq!(
            &bytes[3..],
            &[0, END_STREAM | PADDED, 0x7f, 255, 255, 255, 0]
        );
        bytes[5] |= 128;
        bytes[4] = 0xff;
        let mut input = bytes.as_slice();
        assert_eq!(FrameHeader::decode(&mut input, limit).unwrap(), header);
        assert_eq!(input, &[0]);
        for count in 0..9 {
            let mut input = &bytes[..count];
            assert!(
                matches!(FrameHeader::decode(&mut input,limit),Err(DecodeHeaderError::Truncated{available}) if available==count)
            );
            assert_eq!(input.len(), count);
            let mut out = [1; 9];
            assert_eq!(
                header.encode(&mut &mut out[..count]).unwrap_err().required,
                9
            );
            assert_eq!(out, [1; 9]);
        }
    }
    for length in [16385, 16777216, usize::MAX] {
        let limit = if length == 16385 {
            MaxFrameSize::MIN
        } else {
            MaxFrameSize::MAX
        };
        let error = FrameHeader::new(length, T::PING, 0, id(0), limit).unwrap_err();
        assert_eq!(error.error_code(), Code::FRAME_SIZE_ERROR);
        assert_eq!(error.length, length);
    }
    let mut bytes = &[0, 64, 1, 0xef, 0, 0, 0, 0, 0, 42][..];
    assert!(
        matches!(FrameHeader::decode(&mut bytes,MaxFrameSize::MIN),Err(DecodeHeaderError::Size{source}) if source.length==16385)
    );
    assert_eq!(bytes, [42]);
}
#[test]
fn both_prefaces_need_initial_settings() {
    let check = |kind, flags| {
        FrameHeader::new(0, kind, flags, id(0), MaxFrameSize::MIN)
            .unwrap()
            .check_initial_settings()
    };
    check(T::SETTINGS, 0x80).unwrap();
    assert!(matches!(
        check(T::SETTINGS, ACK),
        Err(InitialSettingsError::Acknowledgement)
    ));
    for kind in [T::PING, T(0xfe)] {
        let error = check(kind, 0).unwrap_err();
        assert_eq!(error.error_code(), Code::PROTOCOL_ERROR);
        assert!(matches!(error,InitialSettingsError::UnexpectedFrame{kind:k} if kind==k));
    }
}

#[test]
fn all_frame_types_match_independent_vectors() {
    let codec = Codec::new(Role::Server);
    for (kind, flags, stream, body) in [
        (T::DATA, END_STREAM | PADDED, 1, &[2, 42, 0, 0][..]),
        (
            T::HEADERS,
            END_STREAM | END_HEADERS | PADDED | PRIORITY,
            3,
            &[1, 128, 0, 0, 1, 255, 7, 8, 0],
        ),
        (T::PRIORITY, 0, 1, &[128, 0, 0, 0, 255]),
        (T::RST_STREAM, 0, 1, &[255, 0, 0, 5]),
        (T::SETTINGS, ACK, 0, &[]),
        (
            T::PUSH_PROMISE,
            END_HEADERS | PADDED,
            1,
            &[1, 0, 0, 0, 2, 42, 0],
        ),
        (T::PING, ACK, 0, b"12345678"),
        (T::GOAWAY, 0, 0, &[127, 255, 255, 255, 0, 0, 0, 8, 3, 4]),
        (T::WINDOW_UPDATE, 0, 0, &[127, 255, 255, 255]),
        (T::CONTINUATION, END_HEADERS, 1, b"more"),
    ] {
        let expected = wire(kind, flags, stream, body);
        let outgoing = codec.prepare(kind, flags | 0x80, id(stream), body).unwrap();
        let mut short = vec![0xaa; expected.len() - 1];
        assert_eq!(
            outgoing
                .encode(&mut short.as_mut_slice())
                .unwrap_err()
                .required,
            expected.len()
        );
        assert!(short.iter().all(|b| *b == 0xaa));
        let mut encoded = Vec::new();
        outgoing.encode(&mut encoded).unwrap();
        assert_eq!(encoded, expected);
        let mut sink = Vec::new();
        sink.sync_write_frame_unpin(&outgoing).unwrap();
        assert_eq!(sink, expected);
        let mut input = wire(kind, flags | 0x80, stream | 0x8000_0000, body);
        input.extend(b"next");
        let mut cursor = input.as_slice();
        let frame = codec.decode(&mut cursor).unwrap().unwrap();
        assert_eq!(cursor, b"next");
        assert_eq!(frame.header, outgoing.header());
        let mut scratch = [0; 12];
        let mut source = input.as_slice();
        let received = source
            .sync_read_frame_unpin(&codec, &mut scratch)
            .unwrap()
            .unwrap();
        assert_eq!(source, b"next");
        for parsed in [frame, received] {
            assert_eq!(parsed.header.kind(), kind);
            assert_eq!(parsed.header.length(), body.len());
            assert_eq!(parsed.header.flags(), flags);
            match (kind, parsed.payload) {
                (T::DATA, Payload::Data(&[42]))
                | (T::HEADERS, Payload::Headers(&[7, 8]))
                | (T::PRIORITY, Payload::Priority)
                | (T::CONTINUATION, Payload::Continuation(b"more")) => {}
                (T::RST_STREAM, Payload::RstStream(c)) => assert_eq!(c.get(), 0xff00_0005),
                (T::SETTINGS, Payload::Settings(s)) => assert_eq!(s.iter().count(), 0),
                (
                    T::PUSH_PROMISE,
                    Payload::PushPromise {
                        promised_stream_id,
                        fragment: &[42],
                    },
                ) => assert_eq!(promised_stream_id, id(2)),
                (T::PING, Payload::Ping(data)) => assert_eq!(&data, b"12345678"),
                (
                    T::GOAWAY,
                    Payload::Goaway {
                        last_stream_id,
                        error_code: Code::CANCEL,
                        debug_data: &[3, 4],
                    },
                ) => assert_eq!(last_stream_id, StreamId::MAX),
                (T::WINDOW_UPDATE, Payload::WindowUpdate(n)) => assert_eq!(n.get(), 0x7fff_ffff),
                _ => panic!("unexpected {parsed:?}"),
            }
        }
    }
}
fn reject(
    kind: T,
    flags: u8,
    stream: u32,
    body: &[u8],
    code: Code,
    scope: Scope,
) -> ViolationError {
    let codec = Codec::new(Role::Server);
    let bytes = wire(kind, flags, stream, body);
    let mut input = bytes.as_slice();
    let DecodeError::Payload { source: read } = codec.decode(&mut input).unwrap_err() else {
        panic!()
    };
    assert!(input.is_empty());
    let PrepareError::Payload { source: write } =
        codec.prepare(kind, flags, id(stream), body).unwrap_err()
    else {
        panic!()
    };
    for e in [&read, &write] {
        assert_eq!(e.error_code(), code);
        assert_eq!(e.scope(), scope);
        assert_eq!(e.header.length(), body.len());
        assert_eq!(e.header.kind(), kind);
        assert!(e.source().unwrap().is::<ViolationError>());
    }
    assert_eq!(
        std::mem::discriminant(&read.source),
        std::mem::discriminant(&write.source)
    );
    read.source
}
#[test]
fn wrong_stream_and_length_rules() {
    let protocol = Code::PROTOCOL_ERROR;
    let size = Code::FRAME_SIZE_ERROR;
    let conn = Scope::Connection;
    for kind in [
        T::DATA,
        T::HEADERS,
        T::PRIORITY,
        T::RST_STREAM,
        T::PUSH_PROMISE,
        T::CONTINUATION,
    ] {
        assert!(matches!(
            reject(kind, 0, 0, &[], protocol, conn),
            ViolationError::MissingStream
        ));
    }
    for kind in [T::SETTINGS, T::PING, T::GOAWAY] {
        assert!(matches!(
            reject(kind, 0, 7, &[], protocol, conn),
            ViolationError::UnexpectedStream
        ));
    }
    for (kind, stream, required) in [
        (T::PRIORITY, 1, 5),
        (T::PING, 0, 8),
        (T::RST_STREAM, 1, 4),
        (T::WINDOW_UPDATE, 3, 4),
    ] {
        let scope = if kind == T::PRIORITY {
            Scope::Stream(id(1))
        } else {
            conn
        };
        for length in [0, required - 1, required + 1] {
            assert!(
                matches!(reject(kind,0,stream,&[0;9][..length],size,scope),ViolationError::FixedLength{expected} if expected==required)
            );
        }
    }
    for (kind, flags, stream, required) in [
        (T::DATA, PADDED, 1, 1),
        (T::HEADERS, PRIORITY, 1, 5),
        (T::HEADERS, PADDED | PRIORITY, 1, 6),
        (T::PUSH_PROMISE, 0, 1, 4),
        (T::PUSH_PROMISE, PADDED, 1, 5),
        (T::GOAWAY, 0, 0, 8),
    ] {
        for length in 0..required {
            assert!(
                matches!(reject(kind,flags,stream,&[0;8][..length],size,conn),ViolationError::MissingField{minimum} if minimum==required)
            );
        }
    }
    for length in 1..=12 {
        assert!(matches!(
            reject(T::SETTINGS, ACK, 0, &[0; 12][..length], size, conn),
            ViolationError::AckPayload
        ));
        if length % 6 != 0 {
            assert!(matches!(
                reject(T::SETTINGS, 0, 0, &[0; 12][..length], size, conn),
                ViolationError::PartialSetting
            ));
        }
    }
}
#[test]
fn padding_and_dependencies() {
    let codec = Codec::new(Role::Server);
    for (kind, flag, fields) in [
        (T::DATA, 0, &[][..]),
        (T::HEADERS, 0, &[]),
        (T::HEADERS, PRIORITY, &[128, 0, 0, 0, 0]),
        (T::PUSH_PROMISE, 0, &[0, 0, 0, 2]),
    ] {
        for n in 0..=255u8 {
            let mut body = vec![n];
            body.extend(fields);
            body.resize(body.len() + usize::from(n), 0xff);
            let outgoing = codec.prepare(kind, PADDED | flag, id(1), &body).unwrap();
            let mut encoded = vec![];
            outgoing.encode(&mut encoded).unwrap();
            assert!(encoded[10 + fields.len()..].iter().all(|b| *b == 0));
            let frame = codec.decode(&mut encoded.as_slice()).unwrap().unwrap();
            assert!(matches!(
                frame.payload,
                Payload::Data(&[])
                    | Payload::Headers(&[])
                    | Payload::PushPromise { fragment: &[], .. }
            ));
            if n > 0 {
                body.pop();
                assert!(
                    matches!(reject(kind,PADDED|flag,1,&body,Code::PROTOCOL_ERROR,Scope::Connection),ViolationError::Padding{length} if length==n)
                );
            }
        }
    }
    for (kind, flags) in [(T::HEADERS, PRIORITY), (T::PRIORITY, 0)] {
        assert!(matches!(
            reject(
                kind,
                flags,
                3,
                &[128, 0, 0, 3, 0],
                Code::PROTOCOL_ERROR,
                Scope::Stream(id(3))
            ),
            ViolationError::SelfDependency { .. }
        ));
    }
}
#[test]
fn embedded_identifiers_and_increment() {
    let codec = Codec::new(Role::Server);
    for stream in [0, 1] {
        let scope = if stream == 0 {
            Scope::Connection
        } else {
            Scope::Stream(id(stream))
        };
        for value in [0u32, 0x8000_0000] {
            assert!(matches!(
                reject(
                    T::WINDOW_UPDATE,
                    0,
                    stream,
                    &value.to_be_bytes(),
                    Code::PROTOCOL_ERROR,
                    scope
                ),
                ViolationError::ZeroIncrement
            ));
        }
    }
    for value in [0u32, 1, 0x8000_0003] {
        assert!(
            matches!(reject(T::PUSH_PROMISE,0,1,&value.to_be_bytes(),Code::PROTOCOL_ERROR,Scope::Connection),ViolationError::PromisedStream{id} if id.get()==value&0x7fff_ffff)
        );
    }
    assert!(matches!(
        Codec::new(Role::Client).prepare(T::PUSH_PROMISE, 0, id(1), &[0, 0, 0, 2]),
        Err(PrepareError::Payload {
            source: PayloadError {
                source: ViolationError::ClientPush,
                ..
            }
        })
    ));
    for (kind, flags, stream, body, index) in [
        (T::WINDOW_UPDATE, 0, 1, &[128, 0, 0, 1][..], 0),
        (T::GOAWAY, 0, 0, &[128, 0, 0, 3, 255, 0, 0, 0], 0),
        (T::PUSH_PROMISE, PADDED, 1, &[0, 128, 0, 0, 2], 1),
    ] {
        let mut encoded = vec![];
        codec
            .prepare(kind, flags, id(stream), body)
            .unwrap()
            .encode(&mut encoded)
            .unwrap();
        let mut expected = wire(kind, flags, stream, body);
        expected[9 + index] = 0;
        assert_eq!(encoded, expected);
    }
}
#[test]
fn pushes_must_refer_to_client_requests() {
    assert!(matches!(
        reject(
            T::PUSH_PROMISE,
            0,
            2,
            &[0, 0, 0, 4],
            Code::PROTOCOL_ERROR,
            Scope::Connection
        ),
        ViolationError::PushOnServerStream
    ));
}

#[test]
fn self_dependency_retains_the_field_block_for_compression_state() {
    let body = &[2, 0, 0, 0, 1, 7, 0x82, 0x83, 0, 0];
    let violation = reject(
        T::HEADERS,
        PADDED | PRIORITY,
        1,
        body,
        Code::PROTOCOL_ERROR,
        Scope::Stream(id(1)),
    );
    let ViolationError::SelfDependency {
        fragment: Some(range),
    } = violation
    else {
        panic!()
    };
    assert_eq!(body[range], [0x82, 0x83]);
}
