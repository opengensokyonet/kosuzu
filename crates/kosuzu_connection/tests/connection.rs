//! HTTP/2 connection and stream behavior across client and server endpoints.

use bytes::{Buf, BufMut, Bytes};
use iku_semantics::field::FieldIndexing;
use kosuzu_connection::*;
use kosuzu_hpack::Field;
use kosuzu_wire::{Codec, ErrorCode as Code, FrameType as T, Payload, Role, StreamId, flags::*};
use nitori_io::{Flush, Read, ReadSegment, Write, WriteSegment};
use std::{
    cell::RefCell,
    collections::VecDeque,
    num::NonZeroUsize,
    pin::{Pin, pin},
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

mod connection {
    pub mod curl;
    pub mod lifecycle;
    pub mod peer;
}
#[derive(Default)]
struct Signal(AtomicBool);
impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst)
    }
}
fn run<T>(f: impl Future<Output = T>) -> T {
    let Poll::Ready(r) = pin!(f).poll(&mut Context::from_waker(Waker::noop())) else {
        panic!("operation unexpectedly pending")
    };
    r
}
fn field(name: &'static str, value: &'static str) -> Field {
    Field {
        name: Bytes::from_static(name.as_bytes()),
        value: Bytes::from_static(value.as_bytes()),
        indexing: FieldIndexing::Allow,
    }
}
fn request(method: &'static str) -> Vec<Field> {
    vec![
        field(":method", method),
        field(":scheme", "https"),
        field(":authority", "example.org"),
        field(":path", "/"),
    ]
}
fn status(code: &'static str) -> [Field; 1] {
    [field(":status", code)]
}
fn extended() -> Vec<Field> {
    extended_with_protocol("websocket")
}
fn extended_with_protocol(protocol: &'static str) -> Vec<Field> {
    let mut q = request("CONNECT");
    q.push(field(":protocol", protocol));
    q
}
#[derive(Default)]
struct Pipe {
    bytes: VecDeque<u8>,
    reader: Option<Waker>,
    eof: bool,
    eof_reads: usize,
    flush_at: Option<usize>,
    flusher: Option<Waker>,
    flushed: usize,
    blocked: bool,
    writer: Option<Waker>,
}
type Link = Arc<Mutex<Pipe>>;
#[derive(Default)]
struct Memory {
    input: Link,
    output: Link,
    panic: bool,
}
nitori_call::family_receiver!(impl [] for Memory);
impl Read for Memory {
    type Error = ();
    type Metadata = ();
    fn poll_read<'v, B: BufMut + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        out: &mut B,
    ) -> Poll<Result<Option<ReadSegment<()>>, ()>>
    where
        Self: 'v,
    {
        let m = host.get_pin_mut().get_mut();
        assert!(!m.panic, "IO unwind");
        let mut p = m.input.lock().unwrap();
        let Some(b) = p.bytes.pop_front() else {
            if p.eof {
                p.eof_reads += 1;
                return Poll::Ready(Ok(None));
            }
            let old = p.reader.replace(cx.waker().clone());
            drop(p);
            drop(old);
            return Poll::Pending;
        };
        out.put_u8(b);
        Poll::Ready(Ok(Some(ReadSegment {
            count: NonZeroUsize::MIN,
            metadata: (),
        })))
    }
}
impl Write<()> for Memory {
    type Error = ();
    type Report = ();
    fn poll_write<'v, B: Buf + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        bytes: &mut B,
        _: &(),
    ) -> Poll<Result<Option<WriteSegment<()>>, ()>>
    where
        Self: 'v,
    {
        let mut p = host.get_pin_mut().get_mut().output.lock().unwrap();
        if p.blocked {
            p.writer = Some(cx.waker().clone());
            return Poll::Pending;
        }
        p.bytes.push_back(bytes.get_u8());
        let reader = p.reader.take();
        drop(p);
        if let Some(w) = reader {
            w.wake()
        }
        Poll::Ready(Ok(Some(WriteSegment {
            count: NonZeroUsize::MIN,
            report: (),
        })))
    }
}
impl Flush for Memory {
    type Error = ();
    fn poll_flush<'v>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), ()>>
    where
        Self: 'v,
    {
        let mut p = host.get_pin_mut().get_mut().output.lock().unwrap();
        if p.flush_at.is_some_and(|n| p.bytes.len() >= n) {
            p.flusher = Some(cx.waker().clone());
            return Poll::Pending;
        }
        p.flushed = p.bytes.len();
        Poll::Ready(Ok(()))
    }
}
type Cell<P = ()> = Rc<RefCell<Connection<Memory, P>>>;
type Driver<P = ()> = ConnectionDriver<Cell<P>>;
struct Side<P: Part = ()> {
    driver: Driver<P>,
    handle: ConnectionHandle<Cell<P>>,
    signal: Arc<Signal>,
    input: Link,
    output: Link,
}
impl<P: Part> Side<P> {
    fn new(role: Role, part: P, input: Link, output: Link) -> Self {
        let io = Memory {
            input: input.clone(),
            output: output.clone(),
            panic: false,
        };
        Self::attach(Connection::with_part(role, io, part), input, output)
    }
    fn attach(driver: Connection<Memory, P>, input: Link, output: Link) -> Self {
        let cell = Rc::new(RefCell::new(driver));
        Self {
            driver: ConnectionDriver::new(cell.clone()).unwrap(),
            handle: ConnectionHandle::new(cell).unwrap(),
            signal: Arc::new(Signal(AtomicBool::new(true))),
            input,
            output,
        }
    }
    fn step(&mut self) -> bool {
        if !self.signal.0.swap(false, Ordering::SeqCst) {
            return false;
        }
        let w = self.signal.clone().into();
        if let Poll::Ready(r) = Pin::new(&mut self.driver).poll(&mut Context::from_waker(&w)) {
            assert_eq!(r.unwrap(), ConnectionEnd::Drained);
            self.signal.0.store(false, Ordering::SeqCst)
        }
        true
    }
    fn drain(&mut self) {
        for _ in 0..10000 {
            if !self.step() {
                return;
            }
        }
        panic!("driver did not suspend")
    }
    fn bytes(&self) -> Vec<u8> {
        self.output.lock().unwrap().bytes.drain(..).collect()
    }
    fn feed(&self, b: &[u8]) {
        let mut input = self.input.lock().unwrap();
        input.bytes.extend(b);
        let reader = input.reader.take();
        drop(input);
        if let Some(w) = reader {
            w.wake()
        }
    }
}
fn pair<P: Part>(part: P) -> (Side<P>, Side<P>) {
    let a = Link::default();
    let b = Link::default();
    let mut c = Side::new(Role::Client, part, a.clone(), b.clone());
    let mut s = Side::new(Role::Server, part, b, a);
    pump(&mut c, &mut s);
    (c, s)
}
fn pump<P: Part>(c: &mut Side<P>, s: &mut Side<P>) {
    for _ in 0..10000 {
        if !(c.step() | s.step()) {
            return;
        }
    }
    panic!("drivers failed to suspend")
}
fn next<S: SharedConnection>(r: &mut ReceiveEnd<S>) -> Event {
    run(r.receive()).unwrap().unwrap()
}
fn headers<S: SharedConnection>(r: &mut ReceiveEnd<S>) -> Headers {
    let Event::Headers(h) = next(r) else {
        panic!("expected headers")
    };
    *h
}
fn data<S: SharedConnection>(r: &mut ReceiveEnd<S>) -> Vec<u8> {
    let Event::Data(d) = next(r) else {
        panic!("expected data")
    };
    d
}
#[test]
fn fair_rounds_slow_stream_and_control_priority() {
    let (mut c, mut s) = pair(());
    let mut slow = run(c.handle.open_request()).unwrap();
    let mut fast = run(c.handle.open_request()).unwrap();
    for stream in [&mut slow, &mut fast] {
        run(stream.send.send_headers(&request("POST"), false)).unwrap()
    }
    run(slow.send.send_data(&vec![3; 80000], true)).unwrap();
    run(fast.send.send_data(b"short", true)).unwrap();
    c.handle.send_ping(*b"12345678").unwrap();
    c.drain();
    let bytes = c.bytes();
    let mut src = bytes.as_slice();
    let mut order = vec![];
    while let Some(f) = Codec::new(Role::Client).decode(&mut src).unwrap() {
        order.push((
            f.header.kind(),
            f.header.stream_id().get(),
            f.header.length(),
        ))
    }
    assert_eq!(order[0].0, T::PING);
    assert_eq!(
        order
            .iter()
            .copied()
            .filter(|e| e.0 == T::DATA)
            .take(2)
            .collect::<Vec<_>>(),
        [(T::DATA, 1, 16384), (T::DATA, 3, 5)]
    );
    s.feed(&bytes);
    pump(&mut c, &mut s);
    run(c.handle.ping_ack(*b"12345678")).unwrap();
    let mut a = run(s.handle.accept_request()).unwrap();
    let mut b = run(s.handle.accept_request()).unwrap();
    headers(&mut b.receive);
    assert_eq!(data(&mut b.receive), b"short");
    run(b.send.send_headers(&status("200"), true)).unwrap();
    let mut later = run(c.handle.open_request()).unwrap();
    run(later.send.send_headers(&request("POST"), false)).unwrap();
    run(later.send.send_data(b"after", true)).unwrap();
    pump(&mut c, &mut s);
    headers(&mut fast.receive);
    let mut third = run(s.handle.accept_request()).unwrap();
    headers(&mut third.receive);
    assert_eq!(data(&mut third.receive), b"after");
    headers(&mut a.receive);
    assert_eq!(data(&mut a.receive).len(), 65535);
    pump(&mut c, &mut s);
    assert_eq!(data(&mut a.receive).len(), 80000 - 65535);
    assert!(run(a.receive.receive()).unwrap().is_none())
}
#[test]
fn fragmented_never_indexed_informational_and_trailers() {
    let (mut c, mut s) = pair(());
    let mut stream = run(c.handle.open_request()).unwrap();
    let mut q = request("GET");
    q.push(Field {
        name: Bytes::from_static(b"x-large"),
        value: Bytes::from(vec![b'X'; 30000]),
        indexing: FieldIndexing::Never,
    });
    run(stream.send.send_headers(&q, true)).unwrap();
    pump(&mut c, &mut s);
    let mut peer = run(s.handle.accept_request()).unwrap();
    let head = headers(&mut peer.receive);
    let f = head.fields.iter().next().unwrap();
    assert_eq!(f.indexing, FieldIndexing::Never);
    assert_eq!(f.value.as_bytes().len(), 30000);
    run(peer.send.send_headers(&status("103"), false)).unwrap();
    run(peer.send.send_headers(
        &[field(":status", "200"), field("content-length", "3")],
        false,
    ))
    .unwrap();
    pump(&mut c, &mut s);
    run(peer.send.send_data(b"xyz", false)).unwrap();
    run(peer.send.send_headers(&[field("x-check", "ok")], true)).unwrap();
    pump(&mut c, &mut s);
    for code in [103, 200] {
        assert!(
            matches!(headers(&mut stream.receive).control,Control::Response(s) if s.value.get()==code)
        )
    }
    assert_eq!(data(&mut stream.receive), b"xyz");
    assert!(matches!(
        headers(&mut stream.receive).control,
        Control::Trailers
    ));
    assert!(run(stream.receive.receive()).unwrap().is_none());
}
#[test]
fn extended_tunnel_is_negotiated_and_duplex() {
    let (mut c, mut s) = pair(extended_connect::Part::default());
    assert!(
        run(c.handle.peer_settings())
            .unwrap()
            .enable_connect_protocol
    );
    assert!(!s.handle.settings().unwrap().enable_connect_protocol);
    let mut stream = run(c.handle.open_request()).unwrap();
    run(stream.send.send_headers(&extended(), false)).unwrap();
    pump(&mut c, &mut s);
    let mut peer = run(s.handle.accept_request()).unwrap();
    let Control::Extended(connect) = headers(&mut peer.receive).control else {
        panic!("missing extended CONNECT")
    };
    assert_eq!(connect.protocol.value.as_bytes(), b"websocket");
    run(peer.send.send_headers(&status("200"), false)).unwrap();
    pump(&mut c, &mut s);
    headers(&mut stream.receive);
    run(stream.send.send_data(b"up", true)).unwrap();
    run(peer.send.send_data(b"down", false)).unwrap();
    assert!(run(peer.send.send_headers(&[], true)).is_err());
    pump(&mut c, &mut s);
    assert_eq!(data(&mut stream.receive), b"down");
    assert_eq!(data(&mut peer.receive), b"up");
    run(peer.send.send_data(b"more", true)).unwrap();
    pump(&mut c, &mut s);
    assert_eq!(data(&mut stream.receive), b"more");
}
#[test]
fn default_and_unadvertised_forbid_protocol() {
    fn check<P: Part>(part: P) {
        let (c, _s) = pair(part);
        assert!(!c.handle.settings().unwrap().enable_connect_protocol);
        let mut stream = run(c.handle.open_request()).unwrap();
        assert!(matches!(
            run(stream.send.send_headers(&extended(), false)),
            Err(SendHeadersError::Message {
                source: MessageError::NotNegotiated
            })
        ));
        run(stream.send.send_headers(&request("GET"), true)).unwrap();
    }
    check(());
    check(extended_connect::Part::disabled());
}
#[test]
fn validate_before_commit_and_no_content_responses() {
    let (mut c, mut s) = pair(());
    for (method, code) in [("HEAD", "200"), ("GET", "204"), ("GET", "304")] {
        let mut stream = run(c.handle.open_request()).unwrap();
        for (name, value) in [
            ("connection", "close"),
            ("keep-alive", "yes"),
            ("transfer-encoding", "chunked"),
            ("upgrade", "x"),
            ("te", "gzip"),
            ("X", "x"),
            ("host", "wrong.org"),
            ("content-length", "1"),
        ] {
            let mut q = request(method);
            q.push(field(name, value));
            assert!(run(stream.send.send_headers(&q, true)).is_err())
        }
        let mut q = request(method);
        q.extend([field("host", "EXAMPLE.org:443"), field("te", "Trailers")]);
        run(stream.send.send_headers(&q, true)).unwrap();
        pump(&mut c, &mut s);
        let mut peer = run(s.handle.accept_request()).unwrap();
        assert!(run(peer.send.send_headers(&status("101"), false)).is_err());
        run(peer.send.send_headers(&status(code), false)).unwrap();
        assert!(run(peer.send.send_data(b"x", true)).is_err());
        run(peer.send.send_data(b"", true)).unwrap();
        pump(&mut c, &mut s);
        headers(&mut stream.receive);
        assert!(run(stream.receive.receive()).unwrap().is_none());
    }
}
#[test]
fn reset_then_drain_in_flight() {
    let (mut c, mut s) = pair(());
    let mut a = run(c.handle.open_request()).unwrap();
    let mut b = run(c.handle.open_request()).unwrap();
    for stream in [&mut a, &mut b] {
        run(stream.send.send_headers(&request("GET"), true)).unwrap()
    }
    pump(&mut c, &mut s);
    let mut first = run(s.handle.accept_request()).unwrap();
    let mut second = run(s.handle.accept_request()).unwrap();
    first.send.reset(Code::CANCEL).unwrap();
    s.handle.send_goaway().unwrap();
    pump(&mut c, &mut s);
    assert!(matches!(
        run(a.receive.receive()),
        Err(ReceiveError::Stream {
            source: StreamError::Reset { code: Code::CANCEL }
        })
    ));
    assert_eq!(c.handle.peer_goaway().unwrap().last_stream_id.get(), 3);
    assert!(matches!(
        run(c.handle.open_request()),
        Err(OpenRequestError::Draining)
    ));
    headers(&mut second.receive);
    run(second.send.send_headers(&status("200"), true)).unwrap();
    pump(&mut c, &mut s);
    headers(&mut b.receive);
    pump(&mut c, &mut s);
    assert!(run(b.receive.receive()).unwrap().is_none());
    assert_eq!(c.handle.end(), Some(ConnectionEnd::Drained));
}

#[test]
fn cancelling_idle_reservation_releases_later_headers() {
    let (mut c, mut s) = pair(());
    let mut a = run(c.handle.open_request()).unwrap();
    let mut b = run(c.handle.open_request()).unwrap();
    run(b.send.send_headers(&request("GET"), true)).unwrap();
    pump(&mut c, &mut s);
    assert!(c.bytes().is_empty());
    a.send.reset(Code::CANCEL).unwrap();
    pump(&mut c, &mut s);
    assert_eq!(
        run(s.handle.accept_request()).unwrap().receive.id().get(),
        3
    )
}
