use super::*;

#[test]
fn eof_allows_a_later_response_and_waits_for_the_last_flush() {
    let mut s = server();
    s.feed(&frame(
        T::HEADERS,
        END_HEADERS | END_STREAM,
        1,
        &block(&request("GET")),
    ));
    s.feed(&frame(T::PING, 0, 0, b"12345678"));
    s.input.lock().unwrap().eof = true;
    s.drain();
    assert_eq!(s.handle.end(), None);
    assert_eq!(s.bytes(), frame(T::PING, ACK, 0, b"12345678"));
    let mut r = run(s.handle.accept_request()).unwrap();
    headers(&mut r.receive);
    let head = frame(T::HEADERS, END_HEADERS, 1, &block(&status("200")));
    let body = frame(T::DATA, END_STREAM, 1, b"after EOF");
    let expected = [head, body].concat();
    s.output.lock().unwrap().flush_at = Some(expected.len());
    run(r.send.send_headers(&status("200"), false)).unwrap();
    run(r.send.send_data(b"after EOF", true)).unwrap();
    s.drain();
    assert_eq!(s.handle.end(), None);
    let w = {
        let mut out = s.output.lock().unwrap();
        assert!(out.flushed < expected.len());
        out.flush_at = None;
        out.flusher.take().unwrap()
    };
    w.wake();
    assert!(s.signal.0.swap(false, Ordering::SeqCst));
    assert_eq!(run(&mut s.driver).unwrap(), ConnectionEnd::Eof);
    assert_eq!(s.output.lock().unwrap().flushed, expected.len());
    assert_eq!(s.bytes(), expected);
    assert_eq!(s.input.lock().unwrap().eof_reads, 1);
}

#[test]
fn eof_during_an_output_frame_preserves_the_unsent_suffix() {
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
    run(r.send.send_data(&[3; 2048], true)).unwrap();
    assert!(s.step());
    assert!((1..2048).contains(&s.output.lock().unwrap().bytes.len()));
    s.input.lock().unwrap().eof = true;
    s.feed(&[]);
    let w = s.signal.clone().into();
    for _ in 0..32 {
        assert!(s.signal.0.swap(false, Ordering::SeqCst));
        if let Poll::Ready(end) = Pin::new(&mut s.driver).poll(&mut Context::from_waker(&w)) {
            assert_eq!(end.unwrap(), ConnectionEnd::Eof);
            assert_eq!(
                s.bytes(),
                [
                    frame(T::HEADERS, END_HEADERS, 1, &block(&status("200"))),
                    frame(T::DATA, END_STREAM, 1, &[3; 2048])
                ]
                .concat()
            );
            return;
        }
    }
    panic!("missing EOF after complete response")
}

fn client() -> Side {
    let mut c = Side::new(Role::Client, (), Link::default(), Link::default());
    c.feed(&frame(T::SETTINGS, 0, 0, &[]));
    c.drain();
    c.bytes();
    c
}
#[test]
fn half_closed_local_has_no_live_send_window() {
    let mut c = client();
    let mut r = run(c.handle.open_request()).unwrap();
    run(r.send.send_headers(&request("GET"), true)).unwrap();
    c.drain();
    c.bytes();
    c.feed(&frame(T::WINDOW_UPDATE, 0, 1, &1u32.to_be_bytes()));
    c.feed(&initial(i32::MAX as u32));
    c.feed(&frame(
        T::WINDOW_UPDATE,
        0,
        1,
        &(i32::MAX as u32).to_be_bytes(),
    ));
    c.feed(&frame(
        T::HEADERS,
        END_HEADERS | END_STREAM,
        1,
        &block(&status("204")),
    ));
    c.drain();
    assert_eq!(c.bytes(), frame(T::SETTINGS, ACK, 0, &[]));
    assert!(matches!(headers(&mut r.receive).control,Control::Response(s) if s.value.get()==204));
    assert_eq!(c.handle.end(), None)
}

#[test]
fn queued_end_stream_still_obeys_settings_until_sent() {
    let mut s = server();
    s.feed(&initial(0));
    s.feed(&frame(
        T::HEADERS,
        END_HEADERS | END_STREAM,
        1,
        &block(&request("GET")),
    ));
    s.drain();
    s.bytes();
    let mut r = run(s.handle.accept_request()).unwrap();
    run(r.send.send_headers(&status("200"), false)).unwrap();
    run(r.send.send_data(b"a", true)).unwrap();
    s.drain();
    s.bytes();
    s.feed(&initial(1));
    s.drain();
    assert_eq!(
        s.bytes(),
        [
            frame(T::SETTINGS, ACK, 0, &[]),
            frame(T::DATA, END_STREAM, 1, b"a")
        ]
        .concat()
    )
}

#[test]
fn late_stream_error_and_reduced_goaway_preserve_complete_responses() {
    let mut c = client();
    let mut a = run(c.handle.open_request()).unwrap();
    let mut b = run(c.handle.open_request()).unwrap();
    for stream in [&mut a, &mut b] {
        run(stream.send.send_headers(&request("GET"), true)).unwrap()
    }
    c.drain();
    c.bytes();
    for id in [1, 3] {
        c.feed(&frame(T::HEADERS, END_HEADERS, id, &block(&status("200"))));
        c.feed(&frame(T::DATA, END_STREAM, id, b"complete"));
    }
    let mut invalid = frame(T::WINDOW_UPDATE, 0, 1, &1u32.to_be_bytes());
    *invalid.last_mut().unwrap() = 0;
    c.feed(&invalid);
    for last in [3u32, 1] {
        let mut goaway = [0; 8];
        goaway[..4].copy_from_slice(&last.to_be_bytes());
        c.feed(&frame(T::GOAWAY, 0, 0, &goaway));
    }
    c.drain();
    assert_eq!(c.handle.peer_goaway().unwrap().last_stream_id.get(), 1);
    for stream in [&mut a, &mut b] {
        headers(&mut stream.receive);
        assert_eq!(data(&mut stream.receive), b"complete");
        assert!(run(stream.receive.receive()).unwrap().is_none());
    }
    c.drain();
    assert_eq!(c.handle.end(), Some(ConnectionEnd::Drained))
}

#[test]
fn eof_with_insufficient_credit_reports_the_unsendable_stream() {
    let mut s = server();
    s.feed(&initial(0));
    s.feed(&frame(
        T::HEADERS,
        END_HEADERS | END_STREAM,
        1,
        &block(&request("GET")),
    ));
    s.input.lock().unwrap().eof = true;
    s.drain();
    let mut r = run(s.handle.accept_request()).unwrap();
    run(r.send.send_headers(&status("200"), false)).unwrap();
    run(r.send.send_data(b"pending", true)).unwrap();
    assert!(matches!(run(&mut s.driver),Err(DriveError::CreditAtEof{id}) if id==r.send.id()));
    assert_eq!(s.handle.end(), Some(ConnectionEnd::Transport));
    headers(&mut r.receive);
}

fn unblock(s: &Side) {
    let w = {
        let mut p = s.output.lock().unwrap();
        p.blocked = false;
        p.writer.take().unwrap()
    };
    w.wake();
}

#[test]
fn goaway_cancels_unwritten_request_headers_even_when_last_id_is_max() {
    let mut c = client();
    let mut r = run(c.handle.open_request()).unwrap();
    c.output.lock().unwrap().blocked = true;
    run(r.send.send_headers(&request("GET"), true)).unwrap();
    c.drain();
    let mut goaway = [0; 8];
    goaway[..4].copy_from_slice(&i32::MAX.to_be_bytes());
    c.feed(&frame(T::GOAWAY, 0, 0, &goaway));
    c.drain();
    unblock(&c);
    c.drain();
    assert_eq!(c.bytes(), frame(T::GOAWAY, 0, 0, &[0; 8]));
    assert!(matches!(
        run(r.receive.receive()),
        Err(ReceiveError::Stream {
            source: StreamError::Reset {
                code: Code::REFUSED_STREAM
            }
        })
    ))
}

#[test]
fn reset_before_first_write_discards_pending_hpack_changes() {
    let mut s = server();
    for id in [1, 3] {
        s.feed(&frame(
            T::HEADERS,
            END_HEADERS | END_STREAM,
            id,
            &block(&request("GET")),
        ))
    }
    s.drain();
    let mut a = run(s.handle.accept_request()).unwrap();
    let mut b = run(s.handle.accept_request()).unwrap();
    let response = [field(":status", "200"), field("x-test", "shared")];
    s.output.lock().unwrap().blocked = true;
    run(a.send.send_headers(&response, true)).unwrap();
    s.drain();
    s.feed(&frame(
        T::RST_STREAM,
        0,
        1,
        &Code::CANCEL.get().to_be_bytes(),
    ));
    s.drain();
    run(b.send.send_headers(&response, true)).unwrap();
    unblock(&s);
    s.drain();
    assert_eq!(
        s.bytes(),
        frame(T::HEADERS, END_HEADERS | END_STREAM, 3, &block(&response))
    );
}

#[test]
fn a_late_frame_error_stops_an_upload_without_erasing_the_complete_response() {
    let mut c = client();
    let mut r = run(c.handle.open_request()).unwrap();
    run(r.send.send_headers(&request("POST"), false)).unwrap();
    c.drain();
    c.bytes();
    c.feed(&frame(
        T::HEADERS,
        END_HEADERS | END_STREAM,
        1,
        &block(&status("200")),
    ));
    let mut zero = frame(T::WINDOW_UPDATE, 0, 1, &1u32.to_be_bytes());
    *zero.last_mut().unwrap() = 0;
    c.feed(&zero);
    c.drain();
    headers(&mut r.receive);
    assert!(run(r.receive.receive()).unwrap().is_none());
    assert!(matches!(
        run(r.send.send_data(b"x", true)),
        Err(SendDataError::Stream {
            source: StreamError::Reset {
                code: Code::PROTOCOL_ERROR
            }
        })
    ));
}
