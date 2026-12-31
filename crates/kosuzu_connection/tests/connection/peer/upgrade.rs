use super::*;
use h2c::{ServerSettings, SettingsError, UpgradeMethod};
use iku_semantics::method::Method;
use kosuzu_wire::{CLIENT_CONNECTION_PREFACE, MaxFrameSize, header::InitialSettingsError};
use nitori_io::prelude::*;

fn upgraded(role: Role, method: &Method, settings: &[u8], input: Link, output: Link) -> Side {
    with_part(role, method, settings, input, output, ())
}

fn with_part<P: Part>(
    role: Role,
    method: &Method,
    settings: &[u8],
    input: Link,
    output: Link,
    part: P,
) -> Side<P> {
    let method = UpgradeMethod::try_from(method).unwrap();
    let io = Memory {
        input: input.clone(),
        output: output.clone(),
        panic: false,
    };
    let driver = match role {
        Role::Server => {
            let validated = ServerSettings::decode(settings, part).unwrap();
            h2c::server(io, method, validated)
        }
        Role::Client => h2c::client(io, method, part),
    };
    Side::attach(driver, input, output)
}

#[test]
fn pre_read_prefaces_half_closed_first_stream_and_next_request() {
    let (a, b) = (Link::default(), Link::default());
    let settings = h2c::client_settings();
    let mut c = upgraded(Role::Client, &Method::POST, &settings, a.clone(), b.clone());
    let mut first = c.handle.take_upgrade_stream().unwrap();
    assert!(c.handle.clone().take_upgrade_stream().is_none());
    assert_eq!(first.receive.id().get(), 1);
    assert!(matches!(
        run(first.send.send_data(b"x", true)),
        Err(SendDataError::Body {
            source: DataError::AfterEnd
        })
    ));
    c.drain();
    let bytes = c.bytes();
    let mut rest = bytes
        .strip_prefix(CLIENT_CONNECTION_PREFACE.as_slice())
        .unwrap();
    let frame = Codec::new(Role::Client).decode(&mut rest).unwrap().unwrap();
    assert!(matches!(frame.payload, Payload::Settings(_)));
    assert!(rest.is_empty());
    assert_eq!(
        &bytes[CLIENT_CONNECTION_PREFACE.len() + kosuzu_wire::FrameHeader::LEN..],
        settings.as_ref()
    );
    // All these bytes may have arrived with the end of the HTTP/1.1 message.
    b.lock().unwrap().bytes.extend(bytes);
    let mut s = upgraded(Role::Server, &Method::POST, &settings, b, a);
    let mut response = s.handle.take_upgrade_stream().unwrap();
    assert!(s.handle.take_upgrade_stream().is_none());
    assert_eq!(response.send.id().get(), 1);
    assert!(run(response.receive.receive()).unwrap().is_none());
    run(response.send.send_headers(&status("200"), false)).unwrap();
    run(response.send.send_data(b"upgraded", true)).unwrap();
    let mut later = run(c.handle.open_request()).unwrap();
    assert_eq!(later.send.id().get(), 3);
    run(later.send.send_headers(&request("GET"), true)).unwrap();
    pump(&mut c, &mut s);
    assert!(
        matches!(headers(&mut first.receive).control, Control::Response(h) if h.value.get() == 200)
    );
    assert_eq!(data(&mut first.receive), b"upgraded");
    assert!(run(first.receive.receive()).unwrap().is_none());
    let mut third = run(s.handle.accept_request()).unwrap();
    assert_eq!(third.receive.id().get(), 3);
    headers(&mut third.receive);
    run(third.send.send_headers(&status("204"), true)).unwrap();
    s.handle.send_goaway().unwrap();
    pump(&mut c, &mut s);
    assert!(
        matches!(headers(&mut later.receive).control, Control::Response(h) if h.value.get() == 204)
    );
    assert_eq!(c.handle.peer_goaway().unwrap().last_stream_id.get(), 3);
}

#[test]
fn implicit_ack_and_head_semantics() {
    let mut settings = vec![];
    Setting {
        id: SettingId::INITIAL_WINDOW_SIZE,
        value: 0,
    }
    .encode(&mut settings)
    .unwrap();
    let mut s = upgraded(
        Role::Server,
        &Method::HEAD,
        &settings,
        Link::default(),
        Link::default(),
    );
    assert_eq!(s.handle.settings().unwrap().initial_window_size, 0);
    let mut stream = s.handle.take_upgrade_stream().unwrap();
    run(stream.send.send_headers(&status("200"), false)).unwrap();
    assert!(matches!(
        run(stream.send.send_data(b"forbidden", true)),
        Err(SendDataError::Body {
            source: DataError::NoContent
        })
    ));
    run(stream.send.send_data(b"", true)).unwrap();
    s.feed(CLIENT_CONNECTION_PREFACE);
    s.feed(&initial(7));
    s.drain();
    assert_eq!(s.handle.settings().unwrap().initial_window_size, 7);
    let bytes = s.bytes();
    let mut rest = bytes.as_slice();
    let codec = Codec::new(Role::Server);
    assert!(matches!(
        codec.decode(&mut rest).unwrap().unwrap().payload,
        Payload::Settings(_)
    ));
    let mut acks = 0;
    while let Some(f) = codec.decode(&mut rest).unwrap() {
        if f.header.kind() == T::SETTINGS {
            assert_eq!(f.header.flags(), ACK);
            acks += 1;
        }
    }
    assert_eq!(acks, 1);
}

#[test]
fn field_settings_do_not_replace_initial_wire_settings() {
    let s = upgraded(
        Role::Server,
        &Method::GET,
        &h2c::client_settings(),
        Link::default(),
        Link::default(),
    );
    s.feed(CLIENT_CONNECTION_PREFACE);
    s.feed(&frame(T::PING, 0, 0, &[0; 8]));
    assert!(matches!(
        failure(s, Code::PROTOCOL_ERROR),
        ProtocolError::Initial { .. }
    ));
}

#[test]
fn malformed_settings_are_rejected_before_switching() {
    assert!(matches!(
        ServerSettings::decode(&[0], ()),
        Err(SettingsError::PartialSetting { length: 1 })
    ));
    assert!(matches!(
        ServerSettings::decode(&[0, 4, 128, 0, 0, 0], ()),
        Err(SettingsError::InitialWindowSize { value: 0x8000_0000 })
    ));
    assert!(matches!(
        ServerSettings::decode(&[0, 2, 0, 0, 0, 2], ()),
        Err(SettingsError::EnablePush { value: 2 })
    ));
    let error = ServerSettings::decode(&[0, 5, 0, 0, 0, 1], ()).unwrap_err();
    assert!(matches!(error, SettingsError::MaxFrameSize { ref source } if source.value() == 1));
    assert_eq!(
        error.to_string(),
        "maximum frame size 1 outside 16384..=16777215"
    );
}

fn decline<P: Part>(settings: &[u8], part: P) -> SettingsError {
    // The same IO remains available for an ordinary HTTP/1.1 response.
    let mut io = Memory::default();
    let error = ServerSettings::decode(settings, part).unwrap_err();
    let response = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
    run(Pin::new(&mut io).write_all(response.as_slice(), ())).unwrap();
    assert_eq!(io.output.lock().unwrap().bytes.make_contiguous(), response);
    error
}

#[test]
fn field_limit_precedes_entry_validation_and_preserves_io() {
    let bytes = vec![0; 16_386];
    ServerSettings::decode(&bytes[..16_380], ()).unwrap();
    assert!(matches!(
        decline(&bytes[..16_384], ()),
        SettingsError::PartialSetting { length: 16_384 }
    ));
    for length in [16_385, 16_386] {
        let error = decline(&bytes[..length], ());
        assert!(
            matches!(error, SettingsError::TooLarge { length: n, limit: MaxFrameSize::MIN } if n == length)
        );
        assert_eq!(
            error.to_string(),
            format!("HTTP2-Settings length {length} exceeds 16384 bytes")
        );
    }
}

#[test]
fn connect_is_not_an_upgrade_method() {
    assert!(matches!(
        UpgradeMethod::try_from(&Method::CONNECT),
        Err(h2c::UpgradeMethodError)
    ));
}

#[test]
fn extended_connect_checks_withdrawal_before_and_after_switching() {
    let part = extended_connect::Part::default();
    let mut withdrawal = Vec::new();
    for value in [true, false] {
        kosuzu_wire::ExtendedConnect::setting(value)
            .encode(&mut withdrawal)
            .unwrap();
    }
    assert!(matches!(
        decline(&withdrawal, part),
        SettingsError::Withdrawn
    ));
    assert!(matches!(
        decline(&[0, 8, 0, 0, 0, 2], part),
        SettingsError::Extension {
            setting: Setting {
                id: SettingId::ENABLE_CONNECT_PROTOCOL,
                value: 2
            }
        }
    ));
    // An unselected extension is unknown and must be ignored.
    ServerSettings::decode(&withdrawal, ()).unwrap();

    // A valid field takes effect across the 101 boundary. A later wire
    // SETTINGS frame cannot withdraw support either.
    let mut s = with_part(
        Role::Server,
        &Method::GET,
        &withdrawal[..6],
        Link::default(),
        Link::default(),
        part,
    );
    assert!(s.handle.settings().unwrap().enable_connect_protocol);
    let mut wire = vec![];
    Codec::new(Role::Client)
        .with(kosuzu_wire::ExtendedConnect)
        .prepare(T::SETTINGS, 0, StreamId::ZERO, &withdrawal[6..])
        .unwrap()
        .encode(&mut wire)
        .unwrap();
    s.feed(CLIENT_CONNECTION_PREFACE);
    s.feed(&wire);
    assert!(matches!(
        run(&mut s.driver),
        Err(DriveError::Protocol {
            source: ProtocolError::Withdrawn
        })
    ));
    assert_eq!(
        s.handle.end(),
        Some(ConnectionEnd::Failed(Code::PROTOCOL_ERROR))
    );
}

#[test]
fn extended_connect_negotiates_on_stream_three() {
    let part = extended_connect::Part::default();
    let (a, b) = (Link::default(), Link::default());
    let settings = h2c::client_settings();
    let mut c = with_part(
        Role::Client,
        &Method::GET,
        &settings,
        a.clone(),
        b.clone(),
        part,
    );
    let mut s = with_part(Role::Server, &Method::GET, &settings, b, a, part);
    let mut first = c.handle.take_upgrade_stream().unwrap();
    let mut response = s.handle.take_upgrade_stream().unwrap();
    run(response.send.send_headers(&status("204"), true)).unwrap();
    pump(&mut c, &mut s);
    assert!(
        run(c.handle.peer_settings())
            .unwrap()
            .enable_connect_protocol
    );
    assert!(
        matches!(headers(&mut first.receive).control, Control::Response(h) if h.value.get() == 204)
    );
    let mut tunnel = run(c.handle.open_request()).unwrap();
    assert_eq!(tunnel.send.id().get(), 3);
    run(tunnel.send.send_headers(&extended(), false)).unwrap();
    pump(&mut c, &mut s);
    let mut accepted = run(s.handle.accept_request()).unwrap();
    assert_eq!(accepted.receive.id(), tunnel.send.id());
    assert!(matches!(
        headers(&mut accepted.receive).control,
        Control::Extended(_)
    ));
    run(accepted.send.send_headers(&status("200"), false)).unwrap();
    pump(&mut c, &mut s);
    assert!(
        matches!(headers(&mut tunnel.receive).control, Control::Response(h) if h.value.get()==200)
    );
    run(tunnel.send.send_data(b"request", true)).unwrap();
    run(accepted.send.send_data(b"reply", true)).unwrap();
    pump(&mut c, &mut s);
    assert_eq!(data(&mut accepted.receive), b"request");
    assert_eq!(data(&mut tunnel.receive), b"reply");
}

fn client_before_settings(method: &Method) -> Side {
    let mut c = upgraded(Role::Client, method, &[], Link::default(), Link::default());
    c.drain();
    assert!(c.bytes().starts_with(CLIENT_CONNECTION_PREFACE));
    c
}

#[test]
fn upgraded_client_requires_server_settings() {
    let mut c = client_before_settings(&Method::GET);
    c.input.lock().unwrap().eof = true;
    c.feed(&[]);
    assert!(matches!(
        run(&mut c.driver),
        Err(DriveError::Protocol {
            source: ProtocolError::Truncated
        })
    ));
    assert_eq!(
        c.handle.end(),
        Some(ConnectionEnd::Failed(Code::PROTOCOL_ERROR))
    );

    let c = client_before_settings(&Method::GET);
    c.feed(&frame(T::PING, 0, 0, b"12345678"));
    assert!(matches!(
        failure(c, Code::PROTOCOL_ERROR),
        ProtocolError::Initial {
            source: InitialSettingsError::UnexpectedFrame { kind: T::PING }
        }
    ));
}

#[test]
fn upgraded_head_response_rejects_nonempty_data_on_stream_one() {
    let mut c = client_before_settings(&Method::HEAD);
    let mut first = c.handle.take_upgrade_stream().unwrap();
    c.feed(&frame(T::SETTINGS, 0, 0, &[]));
    c.feed(&frame(T::HEADERS, END_HEADERS, 1, &block(&status("200"))));
    c.drain();
    assert_eq!(c.bytes(), frame(T::SETTINGS, ACK, 0, &[]));
    assert!(
        matches!(headers(&mut first.receive).control, Control::Response(h) if h.value.get() == 200)
    );
    c.feed(&frame(T::DATA, END_STREAM, 1, b"x"));
    c.drain();
    assert_eq!(
        c.bytes(),
        frame(
            T::RST_STREAM,
            0,
            1,
            &Code::PROTOCOL_ERROR.get().to_be_bytes()
        )
    );
    assert!(matches!(
        run(first.receive.receive()),
        Err(ReceiveError::Stream {
            source: StreamError::Reset {
                code: Code::PROTOCOL_ERROR
            }
        })
    ));
    assert_eq!(run(c.handle.open_request()).unwrap().send.id().get(), 3);
}

#[test]
fn early_response_and_goaway_still_validate_and_ack_the_client_preface() {
    let settings = h2c::client_settings();
    let mut s = upgraded(
        Role::Server,
        &Method::GET,
        &settings,
        Link::default(),
        Link::default(),
    );
    let mut stream = s.handle.take_upgrade_stream().unwrap();
    run(stream.send.send_headers(&status("200"), true)).unwrap();
    s.handle.send_goaway().unwrap();
    let preface = frame(T::SETTINGS, 0, 0, &settings);
    s.feed(CLIENT_CONNECTION_PREFACE);
    s.feed(&preface[..preface.len() - 1]);
    s.drain();
    assert_eq!(s.handle.end(), None);
    let bytes = s.bytes();
    let mut rest = bytes.as_slice();
    let codec = Codec::new(Role::Server);
    for kind in [T::SETTINGS, T::GOAWAY, T::HEADERS] {
        let f = codec.decode(&mut rest).unwrap().unwrap();
        assert_eq!(f.header.kind(), kind);
        if let Payload::Goaway { last_stream_id, .. } = f.payload {
            assert_eq!(last_stream_id, stream.send.id());
        }
    }
    assert!(rest.is_empty());
    s.feed(&preface[preface.len() - 1..]);
    s.drain();
    assert_eq!(s.handle.end(), Some(ConnectionEnd::Drained));
    assert_eq!(s.bytes(), frame(T::SETTINGS, ACK, 0, &[]));
}

#[test]
fn field_window_blocks_stream_one_until_wire_settings_raise_it() {
    let mut settings = Vec::new();
    Setting {
        id: SettingId::INITIAL_WINDOW_SIZE,
        value: 0,
    }
    .encode(&mut settings)
    .unwrap();
    let mut s = upgraded(
        Role::Server,
        &Method::GET,
        &settings,
        Link::default(),
        Link::default(),
    );
    let mut stream = s.handle.take_upgrade_stream().unwrap();
    run(stream.send.send_headers(&status("200"), false)).unwrap();
    run(stream.send.send_data(b"first", true)).unwrap();
    s.drain();
    let before = s.bytes();
    let mut rest = before.as_slice();
    let codec = Codec::new(Role::Server);
    for kind in [T::SETTINGS, T::HEADERS] {
        assert_eq!(
            codec.decode(&mut rest).unwrap().unwrap().header.kind(),
            kind
        );
    }
    assert!(rest.is_empty());
    s.feed(CLIENT_CONNECTION_PREFACE);
    s.feed(&initial(5));
    s.drain();
    let after = s.bytes();
    let mut rest = after.as_slice();
    let ack = codec.decode(&mut rest).unwrap().unwrap();
    assert_eq!(ack.header.kind(), T::SETTINGS);
    assert_eq!(ack.header.flags(), ACK);
    let data = codec.decode(&mut rest).unwrap().unwrap();
    assert_eq!(data.header.stream_id(), stream.send.id());
    assert_eq!(data.header.flags(), END_STREAM);
    assert!(matches!(data.payload, Payload::Data(b"first")));
    assert!(rest.is_empty());
}
