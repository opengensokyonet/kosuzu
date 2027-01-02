//! Protocol handling and flow control with scripted peer frames.

use super::super::*;
use kosuzu_hpack::Encoder;
use kosuzu_wire::settings::{Setting, SettingId};
fn frame(t: T, flags: u8, id: u32, body: &[u8]) -> Vec<u8> {
    let mut v = Vec::new();
    Codec::new(Role::Client)
        .prepare(t, flags, StreamId::new(id).unwrap(), body)
        .unwrap()
        .encode(&mut v)
        .unwrap();
    v
}
fn block(lines: &[Field]) -> Vec<u8> {
    let mut b = Vec::new();
    Encoder::new(4096)
        .encode(
            &lines.iter().map(Field::as_borrowed).collect::<Vec<_>>(),
            &mut b,
        )
        .unwrap();
    b
}
fn server() -> Side {
    let mut s = Side::new(Role::Server, (), Link::default(), Link::default());
    s.feed(kosuzu_wire::CLIENT_CONNECTION_PREFACE);
    s.feed(&frame(T::SETTINGS, 0, 0, &[]));
    s.drain();
    let bytes = s.bytes();
    let mut src = bytes.as_slice();
    let codec = Codec::new(Role::Server).with(kosuzu_wire::ExtendedConnect);
    let Payload::Settings(settings) = codec.decode(&mut src).unwrap().unwrap().payload else {
        panic!()
    };
    assert!(
        settings
            .iter()
            .all(|s| s.id != SettingId::ENABLE_CONNECT_PROTOCOL)
    );
    assert_eq!(codec.decode(&mut src).unwrap().unwrap().header.flags(), ACK);
    s
}
fn failure(mut s: Side, code: Code) -> ProtocolError {
    let w = s.signal.clone().into();
    for _ in 0..2000 {
        assert!(
            s.signal.0.swap(false, Ordering::SeqCst),
            "missing driver wake"
        );
        if let Poll::Ready(result) = Pin::new(&mut s.driver).poll(&mut Context::from_waker(&w)) {
            let Err(DriveError::Protocol { source }) = result else {
                panic!("wrong end: {result:?}")
            };
            assert_eq!(s.handle.end(), Some(ConnectionEnd::Failed(code)));
            assert_eq!(source.code(), code);
            let out = s.bytes();
            let mut src = out.as_slice();
            let mut last = None;
            while let Some(f) = Codec::new(Role::Server).decode(&mut src).unwrap() {
                last = Some(f.payload)
            }
            assert!(matches!(last,Some(Payload::Goaway{error_code,..}) if error_code==code));
            return source;
        }
    }
    panic!("no GOAWAY")
}
#[test]
fn continuation_bounds_and_no_interleaving() {
    let s = server();
    s.feed(&frame(T::HEADERS, 0, 1, &[]));
    for _ in 0..17 {
        s.feed(&frame(T::CONTINUATION, 0, 1, &[]))
    }
    assert!(matches!(
        failure(s, Code::ENHANCE_YOUR_CALM),
        ProtocolError::Continuations
    ));
    let s = server();
    s.feed(&frame(T::HEADERS, 0, 1, &[1]));
    for _ in 0..4 {
        s.feed(&frame(T::CONTINUATION, 0, 1, &[0; 16384]))
    }
    assert!(matches!(
        failure(s, Code::ENHANCE_YOUR_CALM),
        ProtocolError::BlockSize
    ));
    for other in [
        frame(T(99), 0, 0, &[0; 500]),
        frame(T::PING, 0, 0, &[0; 8]),
        frame(T::CONTINUATION, END_HEADERS, 3, &[]),
    ] {
        let s = server();
        s.feed(&frame(T::HEADERS, 0, 1, &[]));
        s.feed(&other);
        assert!(matches!(
            failure(s, Code::PROTOCOL_ERROR),
            ProtocolError::Interleaved
        ))
    }
}
#[test]
fn compression_errors_are_distinct() {
    let s = server();
    s.feed(&frame(T::HEADERS, END_HEADERS, 1, &[0x80]));
    assert!(matches!(
        failure(s, Code::COMPRESSION_ERROR),
        ProtocolError::Compression {
            source: kosuzu_hpack::DecodeError::ZeroIndex
        }
    ));
    let s = server();
    s.feed(&frame(T::HEADERS, END_HEADERS, 1, &[0x82; 2000]));
    assert!(matches!(
        failure(s, Code::COMPRESSION_ERROR),
        ProtocolError::Compression {
            source: kosuzu_hpack::DecodeError::HeaderListTooLarge { .. }
        }
    ));
}
#[test]
fn rapid_reset_and_empty_data_limits() {
    let q = block(&request("POST"));
    let s = server();
    for i in 0..129 {
        s.feed(&frame(T::HEADERS, END_HEADERS, 1 + 2 * i, &q));
        s.feed(&frame(
            T::RST_STREAM,
            0,
            1 + 2 * i,
            &Code::CANCEL.get().to_be_bytes(),
        ));
    }
    assert!(matches!(
        failure(s, Code::ENHANCE_YOUR_CALM),
        ProtocolError::RapidReset
    ));
    let s = server();
    s.feed(&frame(T::HEADERS, END_HEADERS, 1, &q));
    for _ in 0..129 {
        s.feed(&frame(T::DATA, 0, 1, &[]))
    }
    assert!(matches!(
        failure(s, Code::ENHANCE_YOUR_CALM),
        ProtocolError::EmptyFlood
    ));
}
#[test]
fn ping_flood_and_connection_window_overflow() {
    let s = server();
    for _ in 0..1025 {
        s.feed(&frame(T::PING, 0, 0, &[0; 8]))
    }
    assert!(matches!(
        failure(s, Code::ENHANCE_YOUR_CALM),
        ProtocolError::ControlFlood
    ));
    let s = server();
    s.feed(&frame(T::WINDOW_UPDATE, 0, 0, &i32::MAX.to_be_bytes()));
    assert!(matches!(
        failure(s, Code::FLOW_CONTROL_ERROR),
        ProtocolError::SendWindow
    ))
}
fn initial(n: u32) -> Vec<u8> {
    let mut body = Vec::new();
    Setting {
        id: SettingId::INITIAL_WINDOW_SIZE,
        value: n,
    }
    .encode(&mut body)
    .unwrap();
    frame(T::SETTINGS, 0, 0, &body)
}
#[test]
fn negative_window_must_be_repaid_and_stream_overflow_is_local() {
    let mut s = server();
    s.feed(&frame(
        T::HEADERS,
        END_HEADERS | END_STREAM,
        1,
        &block(&request("GET")),
    ));
    s.drain();
    let mut r = run(s.handle.accept_request()).unwrap();
    run(r.send.send_headers(&status("200"), false)).unwrap();
    run(r.send.send_data(b"12345678", false)).unwrap();
    s.drain();
    s.bytes();
    s.feed(&initial(2));
    s.drain();
    assert_eq!(s.bytes(), frame(T::SETTINGS, ACK, 0, &[]));
    run(r.send.send_data(b"ab", false)).unwrap();
    s.drain();
    assert!(s.bytes().is_empty());
    for delta in [5u32, 1] {
        s.feed(&frame(T::WINDOW_UPDATE, 0, 1, &delta.to_be_bytes()));
        s.drain();
        assert!(s.bytes().is_empty())
    }
    s.feed(&initial(4));
    s.drain();
    assert_eq!(
        s.bytes(),
        [frame(T::SETTINGS, ACK, 0, &[]), frame(T::DATA, 0, 1, b"ab")].concat()
    );
    s.feed(&frame(T::WINDOW_UPDATE, 0, 1, &i32::MAX.to_be_bytes()));
    s.drain();
    s.feed(&frame(T::WINDOW_UPDATE, 0, 1, &1u32.to_be_bytes()));
    s.drain();
    assert_eq!(
        s.bytes(),
        frame(
            T::RST_STREAM,
            0,
            1,
            &Code::FLOW_CONTROL_ERROR.get().to_be_bytes()
        )
    );
    assert_eq!(s.handle.end(), None);
}
#[test]
fn unknown_frames_and_bad_messages_do_not_poison_other_streams() {
    let mut s = server();
    let mut late = request("GET");
    late.extend([field("x", "1"), field(":path", "/")]);
    let mut wrong = request("GET");
    wrong.push(field("content-length", "7"));
    let mut upper = request("GET");
    upper.push(field("Cookie", "v"));
    let mut conflict = request("GET");
    conflict.push(field("host", "wrong"));
    let mut missing = request("GET");
    missing.pop();
    for (index, q) in [extended(), late, wrong, upper, conflict, missing]
        .iter()
        .enumerate()
    {
        let id = 1 + 2 * index as u32;
        s.feed(&frame(T::HEADERS, END_HEADERS | END_STREAM, id, &block(q)));
        s.drain();
        assert_eq!(
            s.bytes(),
            frame(
                T::RST_STREAM,
                0,
                id,
                &Code::PROTOCOL_ERROR.get().to_be_bytes()
            )
        )
    }
    s.feed(&frame(T(0xef), 0, 0, &[1; 16384]));
    s.feed(&frame(
        T::HEADERS,
        END_HEADERS,
        13,
        &block(&request("POST")),
    ));
    s.drain();
    let mut r = run(s.handle.accept_request()).unwrap();
    assert_eq!(r.receive.id().get(), 13);
    s.feed(&frame(
        T::HEADERS,
        END_HEADERS | END_STREAM,
        13,
        &block(&status("200")),
    ));
    s.drain();
    assert!(matches!(
        run(r.receive.receive()),
        Err(ReceiveError::Stream {
            source: StreamError::Reset {
                code: Code::PROTOCOL_ERROR
            }
        })
    ))
}
#[test]
fn padding_consumes_credit_but_not_content_length() {
    let mut s = server();
    let mut q = request("POST");
    q.push(field("content-length", "1"));
    s.feed(&frame(T::HEADERS, END_HEADERS, 1, &block(&q)));
    s.feed(&frame(T::DATA, PADDED | END_STREAM, 1, &[2, 42, 0, 0]));
    s.drain();
    let mut r = run(s.handle.accept_request()).unwrap();
    headers(&mut r.receive);
    assert_eq!(data(&mut r.receive), [42]);
    assert!(run(r.receive.receive()).unwrap().is_none())
}

#[test]
fn completed_response_survives_no_error_reset_and_eof() {
    let mut c = Side::new(Role::Client, (), Link::default(), Link::default());
    c.feed(&frame(T::SETTINGS, 0, 0, &[]));
    let mut r = run(c.handle.open_request()).unwrap();
    run(r.send.send_headers(&request("POST"), false)).unwrap();
    c.drain();
    c.bytes();
    c.feed(&frame(T::HEADERS, END_HEADERS, 1, &block(&status("200"))));
    c.feed(&frame(T::DATA, END_STREAM, 1, b"ok"));
    c.feed(&frame(T::RST_STREAM, 0, 1, &0u32.to_be_bytes()));
    c.drain();
    assert!(matches!(
        run(r.send.send_data(b"late", true)),
        Err(SendDataError::Stream {
            source: StreamError::Reset {
                code: Code::NO_ERROR
            }
        })
    ));
    c.input.lock().unwrap().eof = true;
    c.feed(&[]);
    assert_eq!(run(&mut c.driver).unwrap(), ConnectionEnd::Eof);
    headers(&mut r.receive);
    assert_eq!(data(&mut r.receive), b"ok");
    assert!(run(r.receive.receive()).unwrap().is_none());
}
#[test]
fn eof_after_a_header_still_requires_the_payload() {
    let mut s = server();
    let ping = frame(T::PING, 0, 0, b"12345678");
    s.feed(&ping[..kosuzu_wire::FrameHeader::LEN]);
    s.input.lock().unwrap().eof = true;
    assert!(matches!(
        run(&mut s.driver),
        Err(DriveError::Protocol {
            source: ProtocolError::Truncated
        })
    ));
}

#[test]
fn eof_between_frames_is_not_a_complete_message() {
    let mut s = server();
    s.feed(&frame(T::HEADERS, END_HEADERS, 1, &block(&request("POST"))));
    s.input.lock().unwrap().eof = true;
    assert!(matches!(
        run(&mut s.driver),
        Err(DriveError::Protocol {
            source: ProtocolError::Truncated
        })
    ))
}
#[test]
fn closed_streams_only_update_compression_and_connection_credit() {
    let mut s = server();
    s.feed(&frame(T::HEADERS, END_HEADERS, 1, &block(&request("POST"))));
    s.feed(&frame(
        T::RST_STREAM,
        0,
        1,
        &Code::CANCEL.get().to_be_bytes(),
    ));
    s.feed(&frame(T::DATA, 0, 1, b"late"));
    s.feed(&frame(
        T::HEADERS,
        END_HEADERS,
        1,
        &block(&[field("x", "v")]),
    ));
    s.drain();
    assert!(s.bytes().is_empty());
    let mut zero = frame(T::WINDOW_UPDATE, 0, 3, &1u32.to_be_bytes());
    *zero.last_mut().unwrap() = 0;
    s.feed(&zero);
    assert!(matches!(failure(s,Code::PROTOCOL_ERROR),ProtocolError::Idle{id} if id.get()==3));
}
#[test]
fn blocked_write_rechecks_peer_window_and_prioritizes_control() {
    let mut s = server();
    s.feed(&frame(
        T::HEADERS,
        END_HEADERS | END_STREAM,
        1,
        &block(&request("GET")),
    ));
    s.drain();
    let mut r = run(s.handle.accept_request()).unwrap();
    run(r.send.send_headers(&status("200"), false)).unwrap();
    s.drain();
    s.bytes();
    s.output.lock().unwrap().blocked = true;
    run(r.send.send_data(b"bytes", true)).unwrap();
    s.drain();
    s.feed(&initial(0));
    s.drain();
    let w = {
        let mut p = s.output.lock().unwrap();
        p.blocked = false;
        p.writer.take().unwrap()
    };
    w.wake();
    s.drain();
    assert_eq!(s.bytes(), frame(T::SETTINGS, ACK, 0, &[]));
    s.feed(&initial(5));
    s.drain();
    assert_eq!(
        s.bytes(),
        [
            frame(T::SETTINGS, ACK, 0, &[]),
            frame(T::DATA, END_STREAM, 1, b"bytes")
        ]
        .concat()
    );
}
#[test]
fn long_download_keeps_making_progress_across_control_bursts() {
    let mut s = server();
    s.feed(&initial(1));
    s.feed(&frame(
        T::HEADERS,
        END_HEADERS | END_STREAM,
        1,
        &block(&request("GET")),
    ));
    s.drain();
    let mut r = run(s.handle.accept_request()).unwrap();
    run(r.send.send_headers(&status("200"), false)).unwrap();
    run(r.send.send_data(&[7; 1100], true)).unwrap();
    s.drain();
    s.bytes();
    for _ in 1..1100 {
        s.feed(&frame(T::WINDOW_UPDATE, 0, 1, &1u32.to_be_bytes()));
        s.drain();
        assert_eq!(s.bytes().len(), 10);
    }
}
#[test]
fn settings_overflow_and_stream_quota_exhaustion() {
    let s = server();
    s.feed(&frame(T::HEADERS, END_HEADERS, 1, &block(&request("POST"))));
    s.feed(&frame(T::WINDOW_UPDATE, 0, 1, &1u32.to_be_bytes()));
    s.feed(&initial(i32::MAX as u32));
    assert!(matches!(
        failure(s, Code::FLOW_CONTROL_ERROR),
        ProtocolError::InitialWindow
    ));
    let mut s = server();
    s.feed(&frame(T::HEADERS, END_HEADERS, 1, &block(&request("POST"))));
    for _ in 0..4 {
        s.feed(&frame(T::DATA, 0, 1, &[1; 16384]));
        s.drain()
    }
    let bytes = s.bytes();
    let mut src = bytes.as_slice();
    let mut reset = false;
    while let Some(f) = Codec::new(Role::Server).decode(&mut src).unwrap() {
        if matches!(f.payload, Payload::RstStream(Code::FLOW_CONTROL_ERROR)) {
            reset = true
        }
    }
    assert!(reset);
    assert_eq!(s.handle.end(), None)
}

#[test]
fn total_budget_stops_data_and_releases_credit_after_consumption() {
    let mut s = server();
    let q = block(&request("POST"));
    let mut credit = 65535;
    for i in 0..17 {
        let id = 2 * i + 1;
        s.feed(&frame(T::HEADERS, END_HEADERS, id, &q));
        let mut left = if i == 16 { 16 } else { 65535 };
        while left > 0 {
            let n = left.min(16384).min(credit);
            assert_ne!(n, 0);
            s.feed(&frame(T::DATA, 0, id, &vec![3; n]));
            s.drain();
            left -= n;
            credit -= n;
            let bytes = s.bytes();
            let mut src = bytes.as_slice();
            while let Some(f) = Codec::new(Role::Server).decode(&mut src).unwrap() {
                assert!(f.header.stream_id().is_zero());
                let Payload::WindowUpdate(delta) = f.payload else {
                    panic!()
                };
                credit += delta.get() as usize;
            }
        }
    }
    assert_eq!(credit, 0);
    s.feed(&frame(T::PING, 0, 0, b"12345678"));
    s.drain();
    assert_eq!(s.bytes(), frame(T::PING, ACK, 0, b"12345678"));
    let mut r = run(s.handle.accept_request()).unwrap();
    headers(&mut r.receive);
    assert_eq!(data(&mut r.receive).len(), 65535);
    s.drain();
    assert_eq!(
        s.bytes(),
        [
            frame(T::WINDOW_UPDATE, 0, 0, &65535u32.to_be_bytes()),
            frame(T::WINDOW_UPDATE, 0, 1, &65535u32.to_be_bytes())
        ]
        .concat()
    );
}

#[test]
fn goaway_retains_refusal_of_unprocessed_requests() {
    let mut c = Side::new(Role::Client, (), Link::default(), Link::default());
    c.feed(&frame(T::SETTINGS, 0, 0, &[]));
    let mut r = run(c.handle.open_request()).unwrap();
    run(r.send.send_headers(&request("GET"), true)).unwrap();
    c.drain();
    c.bytes();
    c.feed(&frame(T::GOAWAY, 0, 0, &[0; 8]));
    c.drain();
    assert_eq!(c.handle.end(), Some(ConnectionEnd::Drained));
    assert!(matches!(
        run(r.receive.receive()),
        Err(ReceiveError::Stream {
            source: StreamError::Reset {
                code: Code::REFUSED_STREAM
            }
        })
    ));
}

#[test]
fn failing_to_negotiate_extension_leaves_stream_retryable() {
    let mut c = Side::new(
        Role::Client,
        extended_connect::Part::default(),
        Link::default(),
        Link::default(),
    );
    let mut r = run(c.handle.open_request()).unwrap();
    assert!(matches!(
        run(r.send.send_headers(&extended(), false)),
        Err(SendHeadersError::Message {
            source: MessageError::NotNegotiated
        })
    ));
    c.feed(&frame(T::SETTINGS, 0, 0, &[]));
    c.drain();
    assert!(run(r.send.send_headers(&extended(), false)).is_err());
    let mut q = request("GET");
    q.push(field("x", "ok"));
    run(r.send.send_headers(&q, true)).unwrap();
    c.drain();
    assert_eq!(r.send.id().get(), 1)
}

mod closure;
mod limits;
mod messages;
mod upgrade;
mod waiters;
