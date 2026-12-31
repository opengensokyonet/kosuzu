use super::*;
fn pending<T>(f: Pin<&mut impl Future<Output = T>>) -> Arc<Signal> {
    let signal = Arc::new(Signal::default());
    assert!(
        f.poll(&mut Context::from_waker(&signal.clone().into()))
            .is_pending()
    );
    assert!(!signal.0.load(Ordering::SeqCst));
    signal
}

// Only the FIFO head runs when one opportunity appears. Cancel the
// first task without polling it again and consume with the other alone.
#[test]
fn cancelling_the_first_notified_accept_keeps_the_request() {
    let mut s = server();
    let h = s.handle.clone();
    let mut a = Box::pin(h.accept_request());
    let mut b = Box::pin(h.accept_request());
    let first = pending(a.as_mut());
    let second = pending(b.as_mut());
    s.feed(&frame(T::HEADERS, END_HEADERS, 1, &block(&request("POST"))));
    s.drain();
    assert!(first.0.load(Ordering::SeqCst));
    assert!(!second.0.load(Ordering::SeqCst));
    drop(a);
    assert!(second.0.load(Ordering::SeqCst));
    let r = run(b).unwrap();
    assert_eq!(r.receive.id().get(), 1);
    pending(pin!(h.accept_request()));
}
#[test]
fn cancelling_the_first_notified_open_keeps_the_slot_and_id() {
    let mut c = Side::new(Role::Client, (), Link::default(), Link::default());
    let limit = |value| {
        let mut bytes = Vec::new();
        Setting {
            id: SettingId::MAX_CONCURRENT_STREAMS,
            value,
        }
        .encode(&mut bytes)
        .unwrap();
        frame(T::SETTINGS, 0, 0, &bytes)
    };
    c.feed(&limit(0));
    c.drain();
    let h = c.handle.clone();
    let mut a = Box::pin(h.open_request());
    let mut b = Box::pin(h.open_request());
    let first = pending(a.as_mut());
    let second = pending(b.as_mut());
    c.feed(&limit(1));
    c.drain();
    assert!(first.0.load(Ordering::SeqCst));
    assert!(!second.0.load(Ordering::SeqCst));
    drop(a);
    assert!(second.0.load(Ordering::SeqCst));
    let r = run(b).unwrap();
    assert_eq!(r.send.id().get(), 1);
    pending(pin!(h.open_request()));
}

#[test]
fn unrelated_settings_and_ping_do_not_wake_an_accept() {
    let mut s = server();
    let h = s.handle.clone();
    let mut accept = pin!(h.accept_request());
    let waiting = pending(accept.as_mut());
    h.send_ping(*b"pingtest").unwrap();
    let mut ack = pin!(h.ping_ack(*b"pingtest"));
    let acknowledged = pending(ack.as_mut());
    s.feed(&frame(T::SETTINGS, 0, 0, &[]));
    s.feed(&frame(T::PING, ACK, 0, b"pingtest"));
    s.drain();
    assert!(acknowledged.0.load(Ordering::SeqCst));
    assert!(!waiting.0.load(Ordering::SeqCst));
    run(ack).unwrap();
}

#[test]
fn data_only_wakes_its_stream_reader() {
    let mut s = server();
    for id in [1, 3] {
        s.feed(&frame(
            T::HEADERS,
            END_HEADERS,
            id,
            &block(&request("POST")),
        ));
    }
    s.drain();
    let mut first = run(s.handle.accept_request()).unwrap();
    let mut second = run(s.handle.accept_request()).unwrap();
    headers(&mut first.receive);
    headers(&mut second.receive);
    let mut a = pin!(first.receive.receive());
    let mut b = pin!(second.receive.receive());
    let one = pending(a.as_mut());
    let three = pending(b.as_mut());
    s.feed(&frame(T::DATA, END_STREAM, 3, b"ok"));
    s.drain();
    assert!(!one.0.load(Ordering::SeqCst));
    assert!(three.0.load(Ordering::SeqCst));
    assert!(matches!(run(b), Ok(Some(Event::Data(data))) if data.as_slice() == b"ok"));
}
