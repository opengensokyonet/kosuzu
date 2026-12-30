use super::{field, join, tls};
use bytes::{Buf, BufMut};
use iku_semantics::{head::RequestControl, method::Method};
use kosuzu_connection::{
    ConnectionDriver, ConnectionEnd, ConnectionHandle, Control, Event, SharedConnectionDriver,
};
use kosuzu_wire::Role;
use nitori_io::{Flush, Read, ReadResult, ReadSegment, Write, WriteResult, WriteSegment};
use std::{
    cell::RefCell,
    io::{self, Read as _, Write as _},
    net::TcpListener,
    num::NonZeroUsize,
    pin::{Pin, pin},
    process::{Command, Stdio},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker, ready},
    thread,
    time::{Duration, Instant},
};

struct TcpStream(std::net::TcpStream);
nitori_call::family_receiver!(impl [] for TcpStream);

// The loopback socket has no reactor. Schedule another attempt only when
// the nonblocking syscall asks for one, without blocking the other direction.
fn poll_io<T>(cx: &mut Context<'_>, result: io::Result<T>) -> Poll<io::Result<T>> {
    match result {
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
            ) =>
        {
            cx.waker().wake_by_ref();
            Poll::Pending
        }
        result => Poll::Ready(result),
    }
}

impl Read for TcpStream {
    type Error = io::Error;
    type Metadata = ();
    fn poll_read<'v, B: BufMut + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        out: &mut B,
    ) -> Poll<ReadResult<Self>>
    where
        Self: 'v,
    {
        let mut buf = [0; 4096];
        let limit = out.remaining_mut().min(buf.len());
        let socket = &mut host.get_pin_mut().get_mut().0;
        let n = ready!(poll_io(cx, socket.read(&mut buf[..limit])))?;
        out.put_slice(&buf[..n]);
        Poll::Ready(Ok(NonZeroUsize::new(n).map(|count| ReadSegment {
            count,
            metadata: (),
        })))
    }
}

impl Write<()> for TcpStream {
    type Error = io::Error;
    type Report = ();
    fn poll_write<'v, B: Buf + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        input: &mut B,
        _: &(),
    ) -> Poll<WriteResult<Self, ()>>
    where
        Self: 'v,
    {
        let socket = &mut host.get_pin_mut().get_mut().0;
        let n = ready!(poll_io(cx, socket.write(input.chunk())))?;
        input.advance(n);
        Poll::Ready(Ok(
            NonZeroUsize::new(n).map(|count| WriteSegment { count, report: () })
        ))
    }
}

impl Flush for TcpStream {
    type Error = io::Error;
    fn poll_flush<'v>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>>
    where
        Self: 'v,
    {
        poll_io(cx, host.get_pin_mut().get_mut().0.flush())
    }
}

struct Ready(AtomicBool);
impl Wake for Ready {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

fn drive<T>(deadline: Instant, stage: &str, op: impl Future<Output = T>) -> T {
    let signal = Arc::new(Ready(AtomicBool::new(false)));
    let waker = Waker::from(signal.clone());
    let mut op = pin!(op);
    loop {
        assert!(Instant::now() < deadline, "curl timed out during {stage}");
        if let Poll::Ready(value) = op.as_mut().poll(&mut Context::from_waker(&waker)) {
            return value;
        }
        // All server futures and the socket adapter run on this thread.
        assert!(
            signal.0.swap(false, Ordering::Acquire),
            "stalled during {stage}"
        );
        thread::yield_now();
    }
}

#[test]
fn tls13_negotiates_h2() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("TCP loopback required");
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut command = Command::new("curl");
    command
        .args([
            "-q",
            "--silent",
            "--show-error",
            "--noproxy",
            "*",
            "--max-time",
            "6",
            "--tlsv1.3",
            "--http2",
            "--cacert",
            tls::CA_PEM,
            "--write-out",
            "\n%{http_version} %{response_code} %{ssl_verify_result}",
            "--resolve",
        ])
        .arg(format!("localhost:{port}:127.0.0.1"))
        .arg(format!("https://localhost:{port}/"))
        .stderr(Stdio::inherit());

    thread::scope(|scope| {
        let deadline = Instant::now() + Duration::from_secs(8);
        let client = scope.spawn(move || command.output().expect("curl required"));
        let socket = loop {
            assert!(Instant::now() < deadline, "curl did not connect");
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    assert!(!client.is_finished(), "curl exited before connecting");
                    thread::yield_now();
                }
                Err(e) => panic!("TCP accept failed: {e}"),
            }
        };
        socket.set_nonblocking(true).unwrap();
        socket.set_nodelay(true).unwrap();
        let mut stream = drive(
            deadline,
            "TLS handshake",
            tls::accept(TcpStream(socket), tls::Auth::Server),
        );
        assert_eq!(stream.alpn(), Some(b"h2".as_slice()));
        drive(deadline, "HTTP/2 exchange", async {
            let cell = Rc::new(RefCell::new(ConnectionDriver::new(
                Role::Server,
                &mut stream,
            )));
            let driver = SharedConnectionDriver::new(cell.clone()).unwrap();
            let handle = ConnectionHandle::new(cell);
            let respond = async {
                let mut request = handle.accept_request().await.unwrap();
                let Some(Event::Headers(head)) = request.receive.receive().await.unwrap() else {
                    panic!("expected request headers")
                };
                assert!(matches!(head.control, Control::Request(c) if c.method() == &Method::GET));
                assert!(request.receive.receive().await.unwrap().is_none());
                request
                    .send
                    .send_headers(&[field(":status", "200")], false)
                    .await
                    .unwrap();
                request.send.send_data(b"kosuzu", true).await.unwrap();
                handle.send_goaway().unwrap();
            };
            let (end, ()) = join(driver, respond).await;
            assert_eq!(end.unwrap(), ConnectionEnd::Drained);
        });
        drive(deadline, "TLS shutdown", stream.shutdown()).unwrap();
        let output = client.join().unwrap();
        assert!(
            output.status.success(),
            "curl failed with {}",
            output.status
        );
        assert_eq!(output.stdout, b"kosuzu\n2 200 0");
    });
}
