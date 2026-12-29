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

// Both waiters must be runnable when one opportunity appears. Cancel the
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
    drop(a);
    assert!(second.0.load(Ordering::SeqCst));
    let r = run(b).unwrap();
    assert_eq!(r.send.id().get(), 1);
    pending(pin!(h.open_request()));
}
