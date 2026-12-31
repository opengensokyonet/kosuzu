use super::*;
use crate::ConnectionHandle;
use alloc::{rc::Rc, sync::Arc, task::Wake};
use core::panic::AssertUnwindSafe;
use core::{
    cell::RefCell,
    pin::pin,
    task::{Context, Poll},
};
use std::panic::catch_unwind;

type Cell = Rc<RefCell<Connection<()>>>;
std::thread_local! {
    static HANDLE:RefCell<Option<ConnectionHandle<Cell>>>=const {RefCell::new(None)};
    static OBSERVED:RefCell<alloc::vec::Vec<(Option<ConnectionEnd>,bool)>>=const {RefCell::new(alloc::vec::Vec::new())};
}
struct Reenter;
impl Wake for Reenter {
    fn wake(self: Arc<Self>) {
        // Record failures instead of raising a second panic during unwind.
        let result = catch_unwind(AssertUnwindSafe(|| {
            HANDLE.with_borrow(|slot| {
                let h = slot.as_ref().unwrap();
                (
                    h.end(),
                    matches!(
                        h.send_goaway(),
                        Err(ConnectionEndedError {
                            end: ConnectionEnd::Panicked
                        })
                    ),
                )
            })
        }));
        OBSERVED.with_borrow_mut(|results| results.push(result.unwrap_or((None, false))));
    }
}

#[test]
fn unwind_publishes_end_before_deferred_reentry() {
    let s = Rc::new(RefCell::new(Connection::new(Role::Server, ())));
    let mut driver = ConnectionDriver::new(s.clone()).unwrap();
    let h = ConnectionHandle::new(s.clone()).unwrap();
    HANDLE.set(Some(h.clone()));
    let w = Waker::from(Arc::new(Reenter));
    assert_eq!(driver.access.register(w.clone()), None);
    let mut waiting = pin!(h.accept_request());
    let mut cx = Context::from_waker(&w);
    assert!(waiting.as_mut().poll(&mut cx).is_pending());
    let unwind = catch_unwind(AssertUnwindSafe(|| {
        DriverHost::transact(Access(&s), |tx| {
            access(tx, true, |state| {
                state.goaway();
                Ok(())
            })
            .unwrap();
            panic!("unwind after detaching waiters");
        });
    }));
    assert!(unwind.is_err());
    let observed = OBSERVED.take();
    assert!(
        observed.len() >= 2,
        "missing application or driver wake: {observed:?}"
    );
    assert!(
        observed
            .iter()
            .all(|o| *o == (Some(ConnectionEnd::Panicked), true))
    );
    assert!(s.borrow().host.unwound());
    assert!(matches!(
        waiting.as_mut().poll(&mut cx),
        Poll::Ready(Err(_))
    ));
    HANDLE.set(None);
}

#[test]
fn a_previous_driver_panic_is_a_terminal_result() {
    let s = Rc::new(RefCell::new(Connection::new(Role::Client, ())));
    let _driver = ConnectionDriver::new(s.clone()).unwrap();
    let h = ConnectionHandle::new(s.clone()).unwrap();
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            DriverHost::transact(Access(&s), |tx| {
                let _ = tx.operate(&KeyAddress::here(), |_| panic!("unwind inside driver"));
            });
        }))
        .is_err()
    );
    assert!(matches!(
        h.send_goaway(),
        Err(ConnectionEndedError {
            end: ConnectionEnd::Panicked
        })
    ));
    assert_eq!(h.end(), Some(ConnectionEnd::Panicked));
    assert!(s.borrow().host.unwound());
}

struct PanickingWake;
impl Wake for PanickingWake {
    fn wake(self: Arc<Self>) {
        panic!("task panicked")
    }
}
#[test]
fn a_task_panic_after_access_does_not_poison_the_connection() {
    let s = Rc::new(RefCell::new(Connection::new(Role::Server, ())));
    let _driver = ConnectionDriver::new(s.clone()).unwrap();
    let h = ConnectionHandle::new(s.clone()).unwrap();
    let mut waiting = pin!(h.accept_request());
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&Arc::new(PanickingWake).into()))
            .is_pending()
    );
    assert!(catch_unwind(AssertUnwindSafe(|| h.send_goaway())).is_err());
    assert_eq!(h.end(), None);
    assert!(h.send_goaway().is_ok());
}

struct CountingWake(core::sync::atomic::AtomicUsize);
impl Wake for CountingWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
    }
}

#[test]
fn a_panicking_waiter_does_not_starve_later_waiters_and_rethrows_first() {
    let s = Rc::new(RefCell::new(Connection::new(Role::Server, ())));
    let _driver = ConnectionDriver::new(s.clone()).unwrap();
    let h = ConnectionHandle::new(s.clone()).unwrap();
    let mut first = pin!(h.accept_request());
    let mut second = pin!(h.accept_request());
    let count = Arc::new(CountingWake(core::sync::atomic::AtomicUsize::new(0)));
    assert!(
        first
            .as_mut()
            .poll(&mut Context::from_waker(&Arc::new(PanickingWake).into()))
            .is_pending()
    );
    assert!(
        second
            .as_mut()
            .poll(&mut Context::from_waker(&count.clone().into()))
            .is_pending()
    );
    assert!(catch_unwind(AssertUnwindSafe(|| h.send_goaway())).is_err());
    assert_eq!(count.0.load(core::sync::atomic::Ordering::Relaxed), 1);
}

#[test]
fn panicking_waiter_during_unwind_does_not_abort_and_still_wakes_later_waiters() {
    let s = Rc::new(RefCell::new(Connection::new(Role::Server, ())));
    let _driver = ConnectionDriver::new(s.clone()).unwrap();
    let h = ConnectionHandle::new(s.clone()).unwrap();
    let mut first = pin!(h.accept_request());
    let mut second = pin!(h.accept_request());
    let count = Arc::new(CountingWake(core::sync::atomic::AtomicUsize::new(0)));
    assert!(
        first
            .as_mut()
            .poll(&mut Context::from_waker(&Arc::new(PanickingWake).into()))
            .is_pending()
    );
    assert!(
        second
            .as_mut()
            .poll(&mut Context::from_waker(&count.clone().into()))
            .is_pending()
    );
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        DriverHost::transact(Access(&s), |tx| {
            access(tx, true, |state| {
                state.goaway();
                Ok(())
            })
            .unwrap();
            panic!("unwind after detaching waiters");
        });
    }));
    assert!(outcome.is_err());
    assert_eq!(count.0.load(core::sync::atomic::Ordering::Relaxed), 1);
}

#[test]
fn driver_drop_suppresses_waiter_panic_and_finishes_broadcast() {
    let shared = Rc::new(RefCell::new(Connection::new(Role::Client, ())));
    let driver = ConnectionDriver::new(shared.clone()).unwrap();
    let handle = ConnectionHandle::new(shared).unwrap();
    let mut first = pin!(handle.peer_settings());
    let mut second = pin!(handle.peer_settings());
    let count = Arc::new(CountingWake(core::sync::atomic::AtomicUsize::new(0)));
    assert!(
        first
            .as_mut()
            .poll(&mut Context::from_waker(&Arc::new(PanickingWake).into()))
            .is_pending()
    );
    assert!(
        second
            .as_mut()
            .poll(&mut Context::from_waker(&count.clone().into()))
            .is_pending()
    );
    drop(driver);
    assert_eq!(count.0.load(core::sync::atomic::Ordering::Relaxed), 1);
    assert_eq!(handle.end(), Some(ConnectionEnd::DriverDropped));
}

#[test]
fn skipped_operation_releases_captures_outside_the_borrow() {
    struct Probe(Cell);
    impl Drop for Probe {
        fn drop(&mut self) {
            assert_eq!(
                self.0.borrow().summary().end,
                Some(ConnectionEnd::DriverDropped)
            );
        }
    }
    let shared = Rc::new(RefCell::new(Connection::new(Role::Client, ())));
    drop(ConnectionDriver::new(shared.clone()).unwrap());
    let probe = Probe(shared.clone());
    assert!(
        operate(&shared, move |_| {
            drop(probe);
            Ok(())
        })
        .is_err()
    );
}
