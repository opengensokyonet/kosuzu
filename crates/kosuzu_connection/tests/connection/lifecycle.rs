//! Driver ownership, cancellation, and cleanup.

use super::super::*;
use std::{
    cell::Cell as Counter,
    panic::{AssertUnwindSafe, catch_unwind},
};

#[cfg(feature = "std")]
fn assert_send<T: Send>(_: T) {}
#[cfg(feature = "std")]
#[test]
fn threaded_driver_and_all_operations_are_send() {
    let shared = Arc::new(Mutex::new(Connection::with_part(
        Role::Client,
        Memory::default(),
        extended_connect::Part::default(),
    )));
    let driver = ConnectionDriver::new(shared.clone()).unwrap();
    let h = ConnectionHandle::new(shared).unwrap();
    assert_send(h.open_request());
    assert_send(h.accept_request());
    assert_send(h.peer_settings());
    assert_send(h.ping_ack([0; 8]));
    let mut stream = run(h.open_request()).unwrap();
    assert_send(stream.receive.receive());
    assert_send(stream.send.send_headers(&[], false));
    assert_send(stream.send.send_data(&[], true));
    assert_send(driver);
}
thread_local! {
    static CURRENT:RefCell<Option<Cell>>=const {RefCell::new(None)};
    static WAKES:Counter<usize>=const {Counter::new(0)};
    static DROPS:Counter<usize>=const {Counter::new(0)};
}
struct Probe;
fn reenter() {
    CURRENT.with_borrow(|slot| {
        if let Some(s) = slot {
            assert!(s.try_borrow_mut().is_ok(), "outer borrow still held")
        }
    })
}
impl Wake for Probe {
    fn wake(self: Arc<Self>) {
        reenter();
        WAKES.set(WAKES.get() + 1)
    }
}
impl Drop for Probe {
    fn drop(&mut self) {
        reenter();
        DROPS.set(DROPS.get() + 1)
    }
}
fn probe() -> Waker {
    Arc::new(Probe).into()
}
#[test]
fn cancelled_registration_replacement_and_driver_drop_are_deferred() {
    let shared = Rc::new(RefCell::new(Connection::new(
        Role::Server,
        Memory::default(),
    )));
    CURRENT.set(Some(shared.clone()));
    let mut driver = ConnectionDriver::new(shared.clone()).unwrap();
    let h = ConnectionHandle::new(shared).unwrap();
    let mut a = Box::pin(h.peer_settings());
    let mut b = Box::pin(h.accept_request());
    let w = probe();
    let mut cx = Context::from_waker(&w);
    assert!(a.as_mut().poll(&mut cx).is_pending());
    assert!(b.as_mut().poll(&mut cx).is_pending());
    drop(w);
    drop(a);
    assert_eq!(DROPS.get(), 0);
    assert!(
        b.as_mut()
            .poll(&mut Context::from_waker(&probe()))
            .is_pending()
    );
    assert_eq!(DROPS.get(), 1);
    for _ in 0..2 {
        assert!(
            Pin::new(&mut driver)
                .poll(&mut Context::from_waker(&probe()))
                .is_pending()
        )
    }
    let before = WAKES.get();
    h.send_ping([1; 8]).unwrap();
    assert!(WAKES.get() > before);
    let before = WAKES.get();
    drop(driver);
    assert!(WAKES.get() > before);
    assert_eq!(h.end(), Some(ConnectionEnd::DriverDropped));
    assert!(matches!(
        run(b),
        Err(AcceptRequestError::Wait {
            source: WaitError::Ended {
                source: ConnectionEndedError {
                    end: ConnectionEnd::DriverDropped
                }
            }
        })
    ));
    CURRENT.set(None)
}
#[test]
fn io_panic_tears_down_and_wakes_waiters() {
    let shared = Rc::new(RefCell::new(Connection::new(
        Role::Server,
        Memory {
            panic: true,
            ..Memory::default()
        },
    )));
    let mut driver = ConnectionDriver::new(shared.clone()).unwrap();
    let h = ConnectionHandle::new(shared).unwrap();
    let mut wait = pin!(h.peer_settings());
    let signal = Arc::new(Signal::default());
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(&signal.clone().into()))
            .is_pending()
    );
    assert!(
        catch_unwind(AssertUnwindSafe(
            || Pin::new(&mut driver).poll(&mut Context::from_waker(Waker::noop()))
        ))
        .is_err()
    );
    assert!(signal.0.load(Ordering::SeqCst));
    assert_eq!(h.end(), Some(ConnectionEnd::Panicked));
    assert!(matches!(
        run(wait),
        Err(WaitError::Ended {
            source: ConnectionEndedError {
                end: ConnectionEnd::Panicked
            }
        })
    ))
}

#[test]
fn claim_precedes_handles_and_survives_driver_drop() {
    let cell = RefCell::new(Connection::new(Role::Server, Memory::default()));
    assert!(matches!(
        ConnectionHandle::new(&cell),
        Err(DriverUnclaimedError)
    ));
    let driver = ConnectionDriver::new(&cell).unwrap();
    assert!(matches!(
        ConnectionDriver::new(&cell),
        Err(DriverClaimedError)
    ));
    let handle = ConnectionHandle::new(&cell).unwrap();
    drop(driver);
    assert_eq!(handle.end(), Some(ConnectionEnd::DriverDropped));
    assert!(matches!(
        ConnectionDriver::new(&cell),
        Err(DriverClaimedError)
    ));
}

#[test]
fn exclusive_driver_does_not_reschedule_itself_for_peer_settings() {
    let memory = Memory::default();
    memory
        .input
        .lock()
        .unwrap()
        .bytes
        .extend([0, 0, 0, 4, 0, 0, 0, 0, 0]);
    let connection = Connection::new(Role::Client, memory);
    let mut driver = ConnectionDriver::new(nitori_sync::Exclusive::new(connection)).unwrap();
    let signal = Arc::new(Signal::default());
    assert!(
        Pin::new(&mut driver)
            .poll(&mut Context::from_waker(&signal.clone().into()))
            .is_pending()
    );
    assert!(!signal.0.load(Ordering::SeqCst));
}
