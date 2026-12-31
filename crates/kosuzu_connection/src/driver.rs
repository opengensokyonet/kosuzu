use crate::{
    ConnectionEnd, ConnectionEndedError, Part as Selection, WaitError,
    state::{State, Summary},
    transport::Transport,
};
use alloc::collections::BTreeMap;
use core::{
    future::{Pending, pending},
    mem,
    task::Waker,
    time::Duration,
};
use kosuzu_wire::Role;
use nitori_clock::MonotonicClock;
use nitori_driver::{
    component::{ArgsOf, Build, Component, Part, PartList},
    composition,
    driver::{Driver, OperateError, OuterWake, ViewField},
    export_needs,
    id::Numbered,
    need::{Pos, View},
    nitori_hetero::{List, list},
    part,
    structure::{KeyAddress, NodeKind},
};
use nitori_sync::SharedState;

// All budget and burst limits count work. This composition schedules no timers.
#[derive(Clone)]
struct StoppedClock;
impl MonotonicClock for StoppedClock {
    type Instant = Duration;
    type Sleep = Pending<()>;
    fn now(&self) -> Duration {
        Duration::ZERO
    }
    fn checked_add(&self, at: Duration, by: Duration) -> Option<Duration> {
        at.checked_add(by)
    }
    fn sleep_until(&self, _: Duration) -> Self::Sleep {
        pending()
    }
    fn timer_granularity(&self) -> Duration {
        Duration::ZERO
    }
}
#[derive(Numbered)]
struct Root;
impl NodeKind for Root {
    type Children = List![];
    type Start = Start;
}
struct Start(Option<State>);
#[derive(Numbered)]
struct Http;
part! {
    impl<L> Part<L> for Http {
        type Args=();
        components [Root: [Protocol]];
    }
}
#[derive(Numbered)]
struct Protocol(State);
#[export_needs]
impl<L: PartList<L>> Build<Http, L, Root> for Protocol {
    fn build<P: Pos>(
        start: &mut Start,
        _: &(),
        _: &ArgsOf<L>,
        _: View<'_, Self::BuildNeeds, P>,
    ) -> Self {
        Self(start.0.take().expect("one HTTP component per root"))
    }
}
#[export_needs]
impl<L: PartList<L>> Component<Http, L, Root> for Protocol {}
struct Http2;
composition! {
    impl for Http2: Root, StoppedClock, u8;
    parts [Http];
    views { RootView for Root; }
}

/// Host-selected shared cell. Clones must refer to the same driver.
pub trait SharedConnection:
    SharedState<State = ConnectionDriver<Self::Io, Self::Parts>> + Clone
{
    /// Single duplex transport.
    type Io;
    /// Static protocol selection.
    type Parts: Selection;
}
impl<S, I, P: Selection> SharedConnection for S
where
    S: SharedState<State = ConnectionDriver<I, P>> + Clone,
{
    type Io = I;
    type Parts = P;
}

/// Shared protocol tree. The IO is transferred once to the polling future.
pub struct ConnectionDriver<I, P: Selection = ()> {
    io: Option<I>,
    role: Role,
    part: P,
    tree: Option<Driver<Http2>>,
    pub(crate) summary: Summary,
    pub(crate) upgrade: Option<kosuzu_wire::StreamId>,
    waiters: Waiters,
    pub(crate) completed: crate::state::Completed,
}
impl<I> ConnectionDriver<I> {
    /// Construct a connection with only RFC 9113 enabled.
    pub fn new(role: Role, io: I) -> Self {
        Self::with_part(role, io, ())
    }
}
impl<I, P: Selection> ConnectionDriver<I, P> {
    /// Install a static protocol part before sending the preface.
    pub fn with_part(role: Role, io: I, part: P) -> Self {
        let enabled = P::EXTENDED && part.enabled();
        Self::from_state(io, part, State::new(role, enabled), None)
    }
    pub(crate) fn from_state(
        io: I,
        part: P,
        state: State,
        upgrade: Option<kosuzu_wire::StreamId>,
    ) -> Self {
        let role = if state.client() {
            Role::Client
        } else {
            Role::Server
        };
        let summary = state.summary;
        let tree = Driver::new(StoppedClock, Start(Some(state)), list![()], 0);
        Self {
            io: Some(io),
            role,
            part,
            tree: Some(tree),
            summary,
            upgrade,
            waiters: Waiters::default(),
            completed: BTreeMap::new(),
        }
    }
}
/// A second polling future was requested for one connection.
#[derive(Debug, snafu::Snafu)]
#[snafu(display("connection driver already claimed"))]
pub struct DriverClaimedError;

/// Poll this future for the lifetime of the connection. Cancellation tears
/// down the protocol tree and wakes all waiters. The transport is always
/// polled and dropped outside the shared cell.
pub struct SharedConnectionDriver<S: SharedConnection> {
    pub(crate) shared: S,
    pub(crate) transport: Option<Transport<S::Io>>,
}
impl<S: SharedConnection> SharedConnectionDriver<S> {
    /// Take the single IO owner from the cell.
    pub fn new(shared: S) -> Result<Self, DriverClaimedError> {
        let (io, role, part) = shared
            .with(|d| d.io.take().map(|io| (io, d.role, d.part)))
            .ok_or(DriverClaimedError)?;
        Ok(Self {
            shared,
            transport: Some(Transport::new(io, role, part)),
        })
    }
}
impl<S: SharedConnection> Drop for SharedConnectionDriver<S> {
    fn drop(&mut self) {
        if self.transport.is_some() {
            finish(&self.shared, ConnectionEnd::DriverDropped)
        }
    }
}
#[derive(Default)]
struct Waiters {
    last: u64,
    tasks: BTreeMap<u64, Waker>,
}
// All values in this packet outlive SharedState::with, including during unwind.
#[derive(Default)]
struct Released {
    outer: OuterWake,
    wake: BTreeMap<u64, Waker>,
    retired: Option<Waker>,
    tree: Option<Driver<Http2>>,
}
impl Drop for Released {
    fn drop(&mut self) {
        #[cfg(any(feature = "std", test))]
        {
            let unwinding = std::thread::panicking();
            let mut first: Option<alloc::boxed::Box<dyn core::any::Any + Send>> = None;
            let mut run = |step: &mut dyn FnMut()| {
                if let Err(payload) = std::panic::catch_unwind(core::panic::AssertUnwindSafe(step))
                {
                    if !unwinding && first.is_none() {
                        first = Some(payload);
                    } else if let Err(nested) =
                        std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| drop(payload)))
                    {
                        mem::forget(nested);
                    }
                }
            };
            for (_, w) in mem::take(&mut self.wake) {
                let mut w = Some(w);
                run(&mut || {
                    if let Some(w) = w.take() {
                        w.wake();
                    }
                });
            }
            if let Some(retired) = self.retired.take() {
                let mut retired = Some(retired);
                run(&mut || drop(retired.take()));
            }
            if let Some(tree) = self.tree.take() {
                let mut tree = Some(tree);
                run(&mut || drop(tree.take()));
            }
            let mut outer = Some(mem::take(&mut self.outer));
            run(&mut || drop(outer.take()));
            if let Some(payload) = first {
                std::panic::resume_unwind(payload);
            }
        }
        #[cfg(not(any(feature = "std", test)))]
        {
            for (_, w) in mem::take(&mut self.wake) {
                w.wake()
            }
        }
    }
}
pub(crate) fn finish<S: SharedConnection>(shared: &S, end: ConnectionEnd) {
    let mut out = Released::default();
    shared.with(|d| {
        if let Some(mut tree) = d.tree.take() {
            if matches!(
                end,
                ConnectionEnd::Eof
                    | ConnectionEnd::Drained
                    | ConnectionEnd::Failed(_)
                    | ConnectionEnd::Transport
            ) {
                let _ = tree.with_deferred_wake(&mut out.outer).operate(
                    &KeyAddress::here(),
                    |mut view| {
                        d.completed = ViewField::<Protocol>::field_mut(&mut view).0.completed();
                    },
                );
            }
            d.summary.end = Some(end);
            out.wake = mem::take(&mut d.waiters.tasks);
            out.tree = Some(tree);
        }
    });
    if let Some(tree) = &mut out.tree {
        tree.with_deferred_wake(&mut out.outer).end()
    }
}
struct PanicGuard<'a, S: SharedConnection>(pub Option<&'a S>);
impl<S: SharedConnection> Drop for PanicGuard<'_, S> {
    fn drop(&mut self) {
        if let Some(s) = self.0 {
            finish(s, ConnectionEnd::Panicked)
        }
    }
}
pub(crate) fn guarded<S: SharedConnection, T>(shared: &S, operation: impl FnOnce() -> T) -> T {
    let mut guard = PanicGuard(Some(shared));
    let result = operation();
    guard.0 = None;
    result
}
pub(crate) fn register_driver<S: SharedConnection>(s: &S, w: Waker) {
    let mut slot = OuterWake::new();
    let mut w = Some(w);
    guarded(s, || {
        s.with(|d| {
            if let Some(tree) = &mut d.tree {
                let _ = tree
                    .with_deferred_wake(&mut slot)
                    .poll(w.take().expect("single poll"));
            }
        })
    });
}
fn access<S: SharedConnection, T, E: From<ConnectionEndedError>>(
    s: &S,
    f: impl FnOnce(&mut State) -> Result<T, E>,
    after: impl FnOnce(&mut Waiters, &mut Released, &T) -> Result<(), E>,
) -> Result<T, E> {
    // On unwind publish the terminal summary before dispatching either
    // batch of notifications, including the deferred driver wake.
    let mut out = Released::default();
    let mut guard = PanicGuard(Some(s));
    let mut failed = false;
    let result = s.with(|d| {
        let Some(tree) = &mut d.tree else {
            return Err(ConnectionEndedError {
                end: d.summary.end.expect("retained end"),
            }
            .into());
        };
        let value = match tree.with_deferred_wake(&mut out.outer).operate(
            &KeyAddress::here(),
            |mut view| {
                let state = &mut ViewField::<Protocol>::field_mut(&mut view).0;
                let result = f(state);
                d.summary = state.summary;
                if mem::take(&mut state.changed) {
                    out.wake = mem::take(&mut d.waiters.tasks)
                }
                if mem::take(&mut state.drive) {
                    let w = ViewField::<Protocol>::waker(&view);
                    view.wakes.wake(&w, 0);
                }
                result
            },
        ) {
            Ok(Some(value)) => value?,
            Err(OperateError::Panicked | OperateError::Ended) | Ok(None) => {
                // A previous entry may have unwound before its outer
                // guard could take the tree. Finish outside this borrow.
                failed = true;
                return Err(ConnectionEndedError {
                    end: ConnectionEnd::Panicked,
                }
                .into());
            }
        };
        after(&mut d.waiters, &mut out, &value)?;
        Ok(value)
    });
    guard.0 = None;
    if failed {
        finish(s, ConnectionEnd::Panicked)
    }
    drop(out);
    result
}
pub(crate) fn operate<S: SharedConnection, T>(
    s: &S,
    f: impl FnOnce(&mut State) -> Result<T, ConnectionEndedError>,
) -> Result<T, ConnectionEndedError> {
    access(s, f, |_, _, _| Ok(()))
}
struct Registration<'a, S: SharedConnection> {
    shared: &'a S,
    key: Option<u64>,
}
impl<S: SharedConnection> Drop for Registration<'_, S> {
    fn drop(&mut self) {
        if let Some(k) = self.key {
            drop(self.shared.with(|d| d.waiters.tasks.remove(&k)))
        }
    }
}
pub(crate) async fn wait<S: SharedConnection, T, E: From<WaitError>>(
    s: &S,
    mut f: impl FnMut(&mut State) -> Result<Option<T>, E>,
) -> Result<T, E> {
    use core::task::Poll;
    let mut reg = Registration {
        shared: s,
        key: None,
    };
    core::future::poll_fn(|cx| {
        let mut w = Some(cx.waker().clone());
        let result = access::<_, _, WaitError>(
            s,
            |state| Ok(f(state)),
            |waiters, out, value| {
                if matches!(value, Ok(None)) {
                    let key = match reg.key {
                        Some(k) => k,
                        None => {
                            waiters.last = waiters
                                .last
                                .checked_add(1)
                                .ok_or(WaitError::WaitKeysExhausted)?;
                            reg.key = Some(waiters.last);
                            waiters.last
                        }
                    };
                    out.retired = waiters
                        .tasks
                        .insert(key, w.take().expect("one registration"));
                }
                Ok(())
            },
        )?;
        match result? {
            Some(value) => Poll::Ready(Ok(value)),
            None => Poll::Pending,
        }
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::rc::Rc;
    use core::{
        cell::RefCell,
        pin::pin,
        task::{Context, Poll},
    };
    #[test]
    fn wait_key_exhaustion_never_replaces_a_live_operation() {
        let mut driver = ConnectionDriver::new(Role::Server, ());
        driver.waiters.last = u64::MAX - 1;
        let shared = Rc::new(RefCell::new(driver));
        let mut first = pin!(wait(&shared, State::accept));
        let mut second = pin!(wait(&shared, State::accept));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(matches!(
            second.as_mut().poll(&mut cx),
            Poll::Ready(Err(crate::AcceptRequestError::Wait {
                source: WaitError::WaitKeysExhausted
            }))
        ));
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert_eq!(shared.borrow().waiters.tasks.len(), 1);
    }
}

#[cfg(test)]
mod unwind;
