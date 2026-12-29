use super::*;

#[test]
fn malformed_headers_charge_resets_even_without_remote_rst() {
    let mut s = server();
    for i in 0..128 {
        s.feed(&frame(T::HEADERS, END_HEADERS, 2 * i + 1, &[]));
    }
    s.drain();
    let bytes = s.bytes();
    let mut input = bytes.as_slice();
    for id in (1..256).step_by(2) {
        let f = Codec::new(Role::Server)
            .decode(&mut input)
            .unwrap()
            .unwrap();
        assert_eq!(f.header.stream_id().get(), id);
        assert!(matches!(
            f.payload,
            Payload::RstStream(Code::PROTOCOL_ERROR)
        ));
    }
    assert!(input.is_empty());
    s.feed(&frame(T::HEADERS, END_HEADERS, 257, &[]));
    assert!(matches!(
        failure(s, Code::ENHANCE_YOUR_CALM),
        ProtocolError::RapidReset
    ));
}

#[test]
fn unknown_frames_are_counted_even_without_payload() {
    let s = server();
    for _ in 0..1025 {
        s.feed(&frame(T(0xfe), 0, 0, &[]))
    }
    assert!(matches!(
        failure(s, Code::ENHANCE_YOUR_CALM),
        ProtocolError::ControlFlood
    ));
}
#[test]
fn one_successful_response_does_not_erase_reset_debt() {
    let mut s = server();
    for i in 0..128 {
        s.feed(&frame(T::HEADERS, END_HEADERS, 2 * i + 1, &[]))
    }
    s.feed(&frame(
        T::HEADERS,
        END_HEADERS | END_STREAM,
        257,
        &block(&request("GET")),
    ));
    s.drain();
    let mut r = run(s.handle.accept_request()).unwrap();
    run(r.send.send_headers(&status("204"), true)).unwrap();
    s.drain();
    s.bytes();
    s.feed(&frame(T::HEADERS, END_HEADERS, 259, &[]));
    s.drain();
    s.feed(&frame(T::HEADERS, END_HEADERS, 261, &[]));
    assert!(matches!(
        failure(s, Code::ENHANCE_YOUR_CALM),
        ProtocolError::RapidReset
    ));
}

#[test]
fn one_valid_head_does_not_erase_control_debt() {
    let mut s = server();
    // The first valid request offsets the initial SETTINGS charge.
    s.feed(&frame(T::HEADERS, END_HEADERS, 1, &block(&request("POST"))));
    for _ in 0..1024 {
        s.feed(&frame(T::PING, ACK, 0, b"abcdefgh"))
    }
    s.drain();
    s.feed(&frame(T::HEADERS, END_HEADERS, 3, &block(&request("POST"))));
    s.feed(&frame(T(0xfe), 0, 0, &[]));
    s.drain();
    s.feed(&frame(T::PING, 0, 0, b"12345678"));
    assert!(matches!(
        failure(s, Code::ENHANCE_YOUR_CALM),
        ProtocolError::ControlFlood
    ));
}

#[test]
fn one_byte_does_not_erase_empty_frame_debt() {
    let mut s = server();
    s.feed(&frame(T::HEADERS, END_HEADERS, 1, &block(&request("POST"))));
    for _ in 0..128 {
        s.feed(&frame(T::DATA, 0, 1, &[]))
    }
    s.feed(&frame(T::DATA, 0, 1, b"x"));
    s.feed(&frame(T::DATA, 0, 1, &[]));
    s.drain();
    s.feed(&frame(T::DATA, 0, 1, &[]));
    assert!(matches!(
        failure(s, Code::ENHANCE_YOUR_CALM),
        ProtocolError::EmptyFlood
    ));
}

#[test]
fn refusal_and_peer_resets_draw_from_one_bucket() {
    let s = server();
    let q = block(&request("POST"));
    for i in 0..100 {
        s.feed(&frame(T::HEADERS, END_HEADERS, 1 + 2 * i, &q))
    }
    s.feed(&frame(T::HEADERS, END_HEADERS, 201, &q));
    for _ in 0..128 {
        s.feed(&frame(
            T::RST_STREAM,
            0,
            201,
            &Code::CANCEL.get().to_be_bytes(),
        ))
    }
    assert!(matches!(
        failure(s, Code::ENHANCE_YOUR_CALM),
        ProtocolError::RapidReset
    ));
}

#[test]
fn repeated_shutdown_and_discarded_stream_frames_have_a_control_budget() {
    for packet in [
        frame(T::GOAWAY, 0, 0, &[0; 8]),
        frame(T::DATA, END_STREAM, 1, &[]),
        frame(T::HEADERS, END_HEADERS, 1, &[]),
    ] {
        let s = server();
        s.feed(&frame(T::HEADERS, END_HEADERS, 1, &block(&request("GET"))));
        s.feed(&frame(
            T::RST_STREAM,
            0,
            1,
            &Code::CANCEL.get().to_be_bytes(),
        ));
        s.feed(&frame(T::HEADERS, END_HEADERS, 3, &block(&request("GET"))));
        for _ in 0..1025 {
            s.feed(&packet)
        }
        assert!(matches!(
            failure(s, Code::ENHANCE_YOUR_CALM),
            ProtocolError::ControlFlood
        ))
    }
}
