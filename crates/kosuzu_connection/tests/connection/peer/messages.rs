use super::*;
use iku_pseudo_headers::ReadPseudoHeaderError;
use iku_semantics::{
    head::IntoPlain,
    token::{Token, TokenError},
};
use nitori_driver::nitori_hetero::sum;
use std::error::Error;

fn connect() -> Vec<Field> {
    vec![
        field(":method", "CONNECT"),
        field(":authority", "example.org:443"),
    ]
}
#[test]
fn connect_forms_allow_data_but_never_request_trailers() {
    let (mut c, mut s) = pair(extended_connect::Part::default());
    for q in [connect(), extended()] {
        let mut r = run(c.handle.open_request()).unwrap();
        run(r.send.send_headers(&q, false)).unwrap();
        for trailers in [&[][..], &[field("x-check", "ok")][..]] {
            assert!(matches!(
                run(r.send.send_headers(trailers, true)),
                Err(SendHeadersError::Message {
                    source: MessageError::TunnelHeaders
                })
            ));
        }
        run(r.send.send_data(b"early", false)).unwrap();
        pump(&mut c, &mut s);
        let mut peer = run(s.handle.accept_request()).unwrap();
        headers(&mut peer.receive);
        assert_eq!(data(&mut peer.receive), b"early");
        run(peer.send.send_headers(&status("200"), false)).unwrap();
        pump(&mut c, &mut s);
        headers(&mut r.receive);
        assert!(matches!(
            run(r.send.send_headers(&[], true)),
            Err(SendHeadersError::Message {
                source: MessageError::TunnelHeaders
            })
        ));
        run(r.send.send_data(b"end", true)).unwrap();
        pump(&mut c, &mut s);
        assert_eq!(data(&mut peer.receive), b"end")
    }
}
#[test]
fn extended_connect_rejects_invalid_tokens_before_committing_headers() {
    let (mut c, mut s) = pair(extended_connect::Part::default());
    let mut stream = run(c.handle.open_request()).unwrap();
    for protocol in ["websocket/13", ""] {
        let q = extended_with_protocol(protocol);
        let error = run(stream.send.send_headers(&q, false)).unwrap_err();
        let SendHeadersError::Message {
            source: MessageError::ExtendedPseudo { source: pseudo },
        } = error
        else {
            panic!("unexpected error for {protocol:?}: {error:?}")
        };
        let ReadPseudoHeaderError::InvalidValue {
            line: 4,
            name: b":protocol",
            source,
        } = pseudo
        else {
            panic!("unexpected pseudo-header error for {protocol:?}: {pseudo:?}")
        };
        let token = sum::get::<TokenError, _, _>(source.as_sum()).unwrap();
        match (protocol, token) {
            ("websocket/13", TokenError::InvalidCharacter { source }) => {
                assert_eq!(source.byte(), b'/');
                assert_eq!(source.index(), 9);
            }
            ("", TokenError::Empty) => {}
            _ => panic!("unexpected token error for {protocol:?}: {token:?}"),
        }
    }
    let q = extended_with_protocol("ogn-relay");
    run(stream.send.send_headers(&q, false)).unwrap();
    pump(&mut c, &mut s);
    let mut peer = run(s.handle.accept_request()).unwrap();
    let Control::Extended(connect) = headers(&mut peer.receive).control else {
        panic!("missing extended CONNECT")
    };
    assert_eq!(
        connect.into_plain().protocol,
        Token::from_static("ogn-relay").unwrap()
    );
}

fn extended_server() -> Side<extended_connect::Part> {
    let mut s = Side::new(
        Role::Server,
        extended_connect::Part::default(),
        Link::default(),
        Link::default(),
    );
    s.feed(kosuzu_wire::CLIENT_CONNECTION_PREFACE);
    s.feed(&frame(T::SETTINGS, 0, 0, &[]));
    s.drain();
    s.bytes();
    s
}

#[test]
fn incoming_versioned_protocol_resets_only_its_stream() {
    let mut s = extended_server();
    let invalid = extended_with_protocol("websocket/13");
    s.feed(&frame(T::HEADERS, END_HEADERS, 1, &block(&invalid)));
    s.drain();
    assert_eq!(
        s.bytes(),
        frame(
            T::RST_STREAM,
            0,
            1,
            &Code::PROTOCOL_ERROR.get().to_be_bytes()
        )
    );
    s.feed(&frame(T::HEADERS, END_HEADERS, 3, &block(&extended())));
    s.drain();
    let mut stream = run(s.handle.accept_request()).unwrap();
    assert_eq!(stream.receive.id().get(), 3);
    assert!(matches!(
        headers(&mut stream.receive).control,
        Control::Extended(_)
    ));
}

#[test]
fn incoming_connect_trailers_are_stream_errors_before_a_response() {
    let mut s = extended_server();
    for (id, q) in [(1, connect()), (3, extended())] {
        s.feed(&frame(T::HEADERS, END_HEADERS, id, &block(&q)));
        s.drain();
        let mut stream = run(s.handle.accept_request()).unwrap();
        headers(&mut stream.receive);
        s.feed(&frame(
            T::HEADERS,
            END_HEADERS | END_STREAM,
            id,
            &block(&[field("x-check", "ok")]),
        ));
        s.drain();
        assert_eq!(
            s.bytes(),
            frame(
                T::RST_STREAM,
                0,
                id,
                &Code::PROTOCOL_ERROR.get().to_be_bytes()
            )
        );
    }
}
#[test]
fn disabled_client_rejects_even_an_advertised_protocol() {
    let up = Link::default();
    let down = Link::default();
    let mut c = Side::new(
        Role::Client,
        extended_connect::Part::disabled(),
        down.clone(),
        up.clone(),
    );
    let mut s = Side::new(Role::Server, extended_connect::Part::default(), up, down);
    pump(&mut c, &mut s);
    assert!(c.handle.settings().unwrap().enable_connect_protocol);
    let mut r = run(c.handle.open_request()).unwrap();
    assert!(matches!(
        run(r.send.send_headers(&extended(), false)),
        Err(SendHeadersError::Message {
            source: MessageError::NotNegotiated
        })
    ));
    run(r.send.send_headers(&connect(), false)).unwrap();
    pump(&mut c, &mut s);
    let mut peer = run(s.handle.accept_request()).unwrap();
    assert!(matches!(
        headers(&mut peer.receive).control,
        Control::Request(_)
    ));
}
#[test]
fn no_content_length_rules_are_symmetric() {
    let (mut c, mut s) = pair(());
    for (method, code) in [
        ("GET", "204"),
        ("HEAD", "204"),
        ("GET", "304"),
        ("HEAD", "200"),
    ] {
        let mut r = run(c.handle.open_request()).unwrap();
        run(r.send.send_headers(&request(method), true)).unwrap();
        pump(&mut c, &mut s);
        let mut peer = run(s.handle.accept_request()).unwrap();
        let with_length = [field(":status", code), field("content-length", "123")];
        if code == "204" {
            for value in ["0", "123"] {
                assert!(matches!(
                    run(peer.send.send_headers(
                        &[field(":status", "204"), field("content-length", value)],
                        true
                    )),
                    Err(SendHeadersError::Message {
                        source: MessageError::ForbiddenLength
                    })
                ));
            }
            run(peer.send.send_headers(&status("204"), true)).unwrap();
        } else {
            run(peer.send.send_headers(&with_length, true)).unwrap()
        }
        pump(&mut c, &mut s);
        headers(&mut r.receive);
        assert!(run(r.receive.receive()).unwrap().is_none())
    }
    let mut r = run(c.handle.open_request()).unwrap();
    run(r.send.send_headers(&request("GET"), true)).unwrap();
    c.drain();
    let id = r.receive.id().get();
    c.feed(&frame(
        T::HEADERS,
        END_HEADERS | END_STREAM,
        id,
        &block(&[field(":status", "204"), field("content-length", "0")]),
    ));
    c.drain();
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
fn te_uses_iku_member_semantics() {
    let (c, _s) = pair(());
    let mut r = run(c.handle.open_request()).unwrap();
    for member in ["gzip", "trailers;q=1", "trailers, deflate"] {
        let mut q = request("GET");
        q.extend([field("te", "trailers"), field("te", member)]);
        assert!(matches!(
            run(r.send.send_headers(&q, true)),
            Err(SendHeadersError::Message {
                source: MessageError::Te
            })
        ));
    }
    let mut q = request("GET");
    q.extend([field("te", ""), field("te", "Trailers, trailers")]);
    run(r.send.send_headers(&q, true)).unwrap()
}

#[test]
fn data_length_diagnostics_distinguish_short_and_excess_and_are_retryable() {
    let (mut c, mut s) = pair(());
    let mut r = run(c.handle.open_request()).unwrap();
    assert!(matches!(
        run(r.send.send_data(&[], true)),
        Err(SendDataError::Body {
            source: DataError::BeforeHeaders
        })
    ));
    let mut q = request("POST");
    q.push(field("content-length", "4"));
    let head = run(r.send.send_headers(&q, true)).unwrap_err();
    assert!(matches!(
        head,
        SendHeadersError::Message {
            source: MessageError::Incomplete {
                source: IncompleteBodyError { remaining: 4 }
            }
        }
    ));
    run(r.send.send_headers(&q, false)).unwrap();
    let short = run(r.send.send_data(b"x", true)).unwrap_err();
    let excess = run(r.send.send_data(b"12345", true)).unwrap_err();
    assert_eq!(
        short.to_string(),
        "cannot send DATA (invalid body transition)"
    );
    let source = short.source().unwrap();
    assert!(matches!(
        source.downcast_ref::<DataError>(),
        Some(DataError::Incomplete { .. })
    ));
    assert_eq!(
        source.source().unwrap().to_string(),
        "END_STREAM with 3 body bytes missing"
    );
    let source = excess.source().unwrap();
    assert!(matches!(
        source.downcast_ref::<DataError>(),
        Some(DataError::Excess {
            received: 5,
            remaining: 4
        })
    ));
    assert_eq!(
        source.to_string(),
        "DATA of 5 bytes exceeds remaining Content-Length of 4"
    );
    assert!(source.source().is_none());
    run(r.send.send_data(b"1234", true)).unwrap();
    pump(&mut c, &mut s);
    assert!(matches!(
        run(r.send.send_data(b"", true)),
        Err(SendDataError::Body {
            source: DataError::AfterEnd
        })
    ));
    assert!(matches!(
        run(r.send.send_headers(&[], true)),
        Err(SendHeadersError::Message {
            source: MessageError::HeadersAfterEnd
        })
    ));
}

#[test]
fn trailer_and_field_errors_preserve_typed_sources() {
    let (c, _s) = pair(());
    let mut r = run(c.handle.open_request()).unwrap();
    let mut q = request("POST");
    q.push(field("Upper", "v"));
    let error = run(r.send.send_headers(&q, true)).unwrap_err();
    assert_eq!(
        error.to_string(),
        "cannot send HEADERS (invalid field section)"
    );
    let source = error.source().unwrap();
    assert_eq!(source.to_string(), "invalid HTTP/2 field name");
    assert!(
        source
            .source()
            .unwrap()
            .is::<iku_semantics::field::LowercaseFieldNameError>()
    );
    run(r.send.send_headers(&request("POST"), false)).unwrap();
    let pseudo = run(r.send.send_headers(&status("200"), true)).unwrap_err();
    assert!(matches!(
        pseudo,
        SendHeadersError::Message {
            source: MessageError::TrailerPseudo
        }
    ));
    for name in ["host", "content-length", "trailer"] {
        let e = run(r.send.send_headers(&[field(name, "x")], true)).unwrap_err();
        assert!(
            matches!(e,SendHeadersError::Message{source:MessageError::TrailerField{name:ref n}} if n.as_bytes()==name.as_bytes())
        );
        assert_ne!(
            e.source().unwrap().to_string(),
            pseudo.source().unwrap().to_string()
        )
    }
    run(r.send.send_headers(&[field("x", "ok")], true)).unwrap()
}

#[test]
fn transport_and_connection_errors_preserve_context() {
    type Failure = DriveError<std::io::Error, std::io::Error, std::io::Error>;
    let read = Failure::Read {
        source: std::io::Error::from(std::io::ErrorKind::Interrupted),
    };
    let flush = Failure::Flush {
        source: std::io::Error::from(std::io::ErrorKind::BrokenPipe),
    };
    assert_ne!(read.to_string(), flush.to_string());
    assert_eq!(
        flush
            .source()
            .unwrap()
            .downcast_ref::<std::io::Error>()
            .unwrap()
            .kind(),
        std::io::ErrorKind::BrokenPipe
    );
    let protocol = Failure::Protocol {
        source: ProtocolError::Idle {
            id: StreamId::new(3).unwrap(),
        },
    };
    assert!(protocol.source().unwrap().to_string().contains('3'));
    assert!(
        matches!(protocol.source().unwrap().downcast_ref::<ProtocolError>(),Some(ProtocolError::Idle{id}) if id.get()==3)
    );
}

#[test]
fn host_fallback_applies_only_to_received_requests() {
    let mut q = request("GET");
    q.retain(|f| f.name != b":authority"[..]);
    q.push(field("host", "example.org"));
    let (c, _s) = pair(());
    let mut r = run(c.handle.open_request()).unwrap();
    assert!(matches!(
        run(r.send.send_headers(&q, true)),
        Err(SendHeadersError::Message {
            source: MessageError::MissingAuthority
        })
    ));
    let mut s = server();
    s.feed(&frame(T::HEADERS, END_HEADERS | END_STREAM, 1, &block(&q)));
    s.drain();
    let mut peer = run(s.handle.accept_request()).unwrap();
    assert!(matches!(
        headers(&mut peer.receive).control,
        Control::Request(_)
    ));
}
