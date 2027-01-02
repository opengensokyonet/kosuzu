//! Cleartext HTTP/2 interoperability with curl using prior knowledge.

use super::super::*;
use std::{
    io::{self, Read as _, Write as _},
    net::TcpListener,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

fn exchange(mut command: Command, accept: impl Fn() -> io::Result<std::net::TcpStream>) {
    let child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(8);
    let mut socket = loop {
        assert!(Instant::now() < deadline, "curl did not connect");
        match accept() {
            Ok(stream) => break stream,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => std::thread::yield_now(),
            Err(e) => panic!("{e}"),
        }
    };
    socket.set_nonblocking(false).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(4)))
        .unwrap();
    let mut server = Side::new(Role::Server, (), Link::default(), Link::default());
    let handle = server.handle.clone();
    let mut accept = pin!(handle.accept_request());
    let mut buffer = [0; 4096];
    let mut stream = loop {
        assert!(Instant::now() < deadline, "curl did not send HEADERS");
        let count = socket.read(&mut buffer).unwrap();
        assert_ne!(count, 0);
        server.feed(&buffer[..count]);
        server.drain();
        socket.write_all(&server.bytes()).unwrap();
        if let Poll::Ready(result) = accept
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            break result.unwrap();
        }
    };
    assert!(matches!(
        headers(&mut stream.receive).control,
        Control::Request(_)
    ));
    run(stream.send.send_headers(&status("200"), false)).unwrap();
    run(stream.send.send_data(b"kosuzu", true)).unwrap();
    server.drain();
    socket.write_all(&server.bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, b"kosuzu");
}
#[test]
fn prior_knowledge() {
    let Ok(version) = Command::new("curl").arg("--version").output() else {
        return;
    };
    if !String::from_utf8_lossy(&version.stdout)
        .split_whitespace()
        .any(|v| v == "HTTP2")
    {
        return;
    }
    let mut command = Command::new("curl");
    command.args([
        "-q",
        "--silent",
        "--show-error",
        "--noproxy",
        "*",
        "--max-time",
        "6",
        "--http2-prior-knowledge",
    ]);
    match TcpListener::bind(("127.0.0.1", 0)) {
        Ok(listener) => {
            listener.set_nonblocking(true).unwrap();
            command.arg(format!("http://{}/", listener.local_addr().unwrap()));
            exchange(command, || listener.accept().map(|(s, _)| s));
        }
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
            eprintln!("skipping curl TCP loopback: {e}");
        }
        Err(e) => panic!("{e}"),
    }
}
