use super::{field, join, memory::Pipe, pair, run, tls};
use iku_semantics::{head::RequestControl, method::Method, protocol::Protocol};
use kosuzu_connection::*;
use kosuzu_hpack::Field;
use kosuzu_wire::{Codec, ErrorCode, Payload, Role, StreamId};
use nitori_io::prelude::*;
use std::{cell::RefCell, pin::Pin, rc::Rc};

type Handle<I, P> = ConnectionHandle<Rc<RefCell<ConnectionDriver<I, P>>>>;

// Borrow TLS until HTTP/2 finishes. GOAWAY during an upload leaves
// time to process both shutdown frames. After the last stream closes,
// the reciprocal GOAWAY can arrive after the server driver has drained.
fn loopback<P: Part>(
    (a, b): (Pipe, Pipe),
    auth: tls::Auth,
    part: P,
    client_end: ConnectionEnd,
    client: impl AsyncFnOnce(Handle<&mut tls::Client<Pipe>, P>),
    server: impl AsyncFnOnce(Handle<&mut tls::Server<Pipe>, P>),
) {
    run(join(
        async {
            let mut io = tls::connect(a, auth).await;
            let cell = Rc::new(RefCell::new(ConnectionDriver::with_part(
                Role::Client,
                &mut io,
                part,
            )));
            let driver = SharedConnectionDriver::new(cell.clone()).unwrap();
            let handle = ConnectionHandle::new(cell);
            let (end, ()) = join(driver, client(handle.clone())).await;
            assert_eq!(end.unwrap(), client_end);
            let goaway = handle.peer_goaway().unwrap();
            assert_eq!(goaway.error_code, ErrorCode::NO_ERROR);
            drop(handle);
            let mut buf = [0; 1];
            assert!(
                Pin::new(&mut io)
                    .read(&mut buf.as_mut_slice())
                    .await
                    .unwrap()
                    .is_none()
            );
            io.shutdown().await.unwrap();
        },
        async {
            let mut io = tls::accept(b, auth).await;
            let cell = Rc::new(RefCell::new(ConnectionDriver::with_part(
                Role::Server,
                &mut io,
                part,
            )));
            let driver = SharedConnectionDriver::new(cell.clone()).unwrap();
            let (end, ()) = join(driver, server(ConnectionHandle::new(cell))).await;
            assert_eq!(end.unwrap(), ConnectionEnd::Drained);
            io.shutdown().await.unwrap();
            // The peer may still be flushing its reciprocal GOAWAY. Only
            // close_notify can terminate TLS reads successfully.
            let mut tail = Vec::new();
            while Pin::new(&mut io).read(&mut tail).await.unwrap().is_some() {
                assert!(tail.len() <= kosuzu_wire::FrameHeader::LEN + 8);
            }
            let mut rest = tail.as_slice();
            if client_end == ConnectionEnd::Drained {
                let frame = Codec::new(Role::Client).decode(&mut rest).unwrap().unwrap();
                assert!(matches!(
                    frame.payload,
                    Payload::Goaway {
                        last_stream_id: StreamId::ZERO,
                        error_code: ErrorCode::NO_ERROR,
                        ..
                    }
                ));
            }
            assert!(rest.is_empty());
        },
    ));
}

fn request(method: &'static str) -> [Field; 4] {
    [
        field(":method", method),
        field(":scheme", "https"),
        field(":authority", "localhost"),
        field(":path", "/"),
    ]
}

async fn head<S: SharedConnection>(rx: &mut ReceiveEnd<S>) -> Box<Headers> {
    let Some(Event::Headers(head)) = rx.receive().await.unwrap() else {
        panic!("expected HEADERS")
    };
    head
}

async fn ok<S: SharedConnection>(rx: &mut ReceiveEnd<S>) {
    assert!(matches!(head(rx).await.control,Control::Response(s) if s.value.get()==200));
}

async fn body<S: SharedConnection>(rx: &mut ReceiveEnd<S>, expected: &[u8]) {
    let mut rest = expected;
    while let Some(event) = rx.receive().await.unwrap() {
        let Event::Data(data) = event else {
            panic!("unexpected field section")
        };
        rest = rest.strip_prefix(data.as_slice()).expect("unexpected DATA");
    }
    assert!(rest.is_empty(), "missing {} octets", rest.len());
}

const REPEATED: &str = "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

fn multiplex(chunk: usize) {
    let pipes = pair(chunk);
    let sent = pipes.0.counter();
    loopback(
        pipes,
        tls::Auth::Server,
        (),
        ConnectionEnd::Eof,
        async move |c| {
            assert!(!c.peer_settings().await.unwrap().enable_connect_protocol);
            // Fence off preface traffic. Both subsequent requests have the
            // same TLS framing and a non-static field eligible for indexing.
            c.send_ping(*b"settings").unwrap();
            c.ping_ack(*b"settings").await.unwrap();
            let mut fields = request("GET").to_vec();
            fields.push(field("x-repeat", REPEATED));
            let mut sizes = [0; 2];
            for size in &mut sizes {
                let before = sent();
                let mut get = c.open_request().await.unwrap();
                get.send.send_headers(&fields, true).await.unwrap();
                ok(&mut get.receive).await;
                body(&mut get.receive, b"").await;
                *size = sent() - before;
            }
            assert!(
                sizes[1] + 32 < sizes[0],
                "no dynamic HPACK reuse: {sizes:?}"
            );
            let mut slow = c.open_request().await.unwrap();
            slow.send
                .send_headers(&request("POST"), false)
                .await
                .unwrap();
            slow.send.send_data(&vec![3; 100_000], true).await.unwrap();
            let mut fast = c.open_request().await.unwrap();
            fast.send
                .send_headers(&request("POST"), false)
                .await
                .unwrap();
            fast.send.send_data(&vec![4; 90_000], true).await.unwrap();
            ok(&mut fast.receive).await;
            body(&mut fast.receive, &vec![5; 90_000]).await;
            // Confirm the entire fast response arrived before releasing the slow reader.
            let mut done = c.open_request().await.unwrap();
            done.send.send_headers(&request("GET"), true).await.unwrap();
            ok(&mut done.receive).await;
            body(&mut done.receive, b"").await;
            assert_eq!(c.peer_goaway().unwrap().last_stream_id, done.receive.id());
            assert!(matches!(
                c.open_request().await,
                Err(OpenRequestError::Draining)
            ));
            ok(&mut slow.receive).await;
            body(&mut slow.receive, b"drained").await;
        },
        async |s| {
            let status = [field(":status", "200")];
            for _ in 0..2 {
                let mut req = s.accept_request().await.unwrap();
                let h = head(&mut req.receive).await;
                assert!(matches!(h.control,Control::Request(c) if c.method()==&Method::GET));
                let line = h.fields.iter().next().unwrap();
                assert_eq!(line.name.as_bytes(), b"x-repeat");
                assert_eq!(line.value.as_bytes(), REPEATED.as_bytes());
                body(&mut req.receive, b"").await;
                req.send.send_headers(&status, true).await.unwrap();
            }
            let mut slow = s.accept_request().await.unwrap();
            let mut fast = s.accept_request().await.unwrap();
            for req in [&mut slow, &mut fast] {
                assert!(
                    matches!(head(&mut req.receive).await.control,Control::Request(c) if c.method()==&Method::POST)
                );
            }
            body(&mut fast.receive, &vec![4; 90_000]).await;
            fast.send.send_headers(&status, false).await.unwrap();
            fast.send.send_data(&vec![5; 90_000], true).await.unwrap();
            let mut done = s.accept_request().await.unwrap();
            assert!(
                matches!(head(&mut done.receive).await.control,Control::Request(c) if c.method()==&Method::GET)
            );
            s.send_goaway().unwrap();
            done.send.send_headers(&status, true).await.unwrap();
            let Some(Event::Data(first)) = slow.receive.receive().await.unwrap() else {
                panic!("missing upload")
            };
            assert_eq!(first, vec![3; 65535]);
            body(&mut slow.receive, &vec![3; 100_000 - 65535]).await;
            slow.send.send_headers(&status, false).await.unwrap();
            slow.send.send_data(b"drained", true).await.unwrap();
        },
    );
}

#[test]
fn multiplexed_tls13() {
    multiplex(16384);
}
#[test]
fn single_byte_tls13() {
    multiplex(1);
}

// Each direction crosses the stream window and the two-item send queue.
// Check byte order independently of DATA frame boundaries.
async fn relay<S: SharedConnection>(
    mut tunnel: BidirectionalStream<ReceiveEnd<S>, SendEnd<S>>,
    outgoing: u8,
    incoming: u8,
) {
    let send = async {
        for index in 0..12 {
            tunnel
                .send
                .send_data(&[outgoing + index; 8192], index == 11)
                .await
                .unwrap();
        }
    };
    let receive = async {
        let expected = (0..12)
            .flat_map(|i| std::iter::repeat_n(incoming + i, 8192))
            .collect::<Vec<_>>();
        body(&mut tunnel.receive, &expected).await;
    };
    join(send, receive).await;
}

#[test]
fn authenticated_duplex_tunnel_and_get() {
    loopback(
        pair(37),
        tls::Auth::Mutual,
        extended_connect::Part::default(),
        ConnectionEnd::Drained,
        async |c| {
            assert!(c.peer_settings().await.unwrap().enable_connect_protocol);
            let mut tunnel = c.open_request().await.unwrap();
            let mut connect = request("CONNECT").to_vec();
            connect.push(field(":protocol", "webtransport"));
            tunnel.send.send_headers(&connect, false).await.unwrap();
            ok(&mut tunnel.receive).await;
            let get = async {
                let mut get = c.open_request().await.unwrap();
                get.send.send_headers(&request("GET"), true).await.unwrap();
                ok(&mut get.receive).await;
                body(&mut get.receive, b"parallel").await;
            };
            join(relay(tunnel, 10, 30), get).await;
        },
        async |s| {
            assert!(!s.peer_settings().await.unwrap().enable_connect_protocol);
            let mut tunnel = s.accept_request().await.unwrap();
            let Control::Extended(connect) = head(&mut tunnel.receive).await.control else {
                panic!("missing extended CONNECT")
            };
            assert_eq!(
                connect.protocol.value,
                Protocol::from_static("webtransport").unwrap()
            );
            let status = [field(":status", "200")];
            tunnel.send.send_headers(&status, false).await.unwrap();
            let get = async {
                let mut get = s.accept_request().await.unwrap();
                assert!(
                    matches!(head(&mut get.receive).await.control, Control::Request(c) if c.method() == &Method::GET)
                );
                body(&mut get.receive, b"").await;
                get.send.send_headers(&status, false).await.unwrap();
                get.send.send_data(b"parallel", true).await.unwrap();
            };
            join(relay(tunnel, 30, 10), get).await;
            s.send_goaway().unwrap();
        },
    );
}

#[test]
fn abrupt_eof_preserves_tls_error() {
    let (a, b) = pair(31);
    let (client, server) = run(join(
        tls::connect(a, tls::Auth::Server),
        tls::accept(b, tls::Auth::Server),
    ));
    drop(client);
    let cell = Rc::new(RefCell::new(ConnectionDriver::new(Role::Server, server)));
    let driver = SharedConnectionDriver::new(cell.clone()).unwrap();
    assert!(matches!(
        run(driver),
        Err(DriveError::Read {
            source: kasen_record::TlsError::Truncated
        })
    ));
    assert_eq!(
        ConnectionHandle::new(cell).end(),
        Some(ConnectionEnd::Transport)
    );
}
