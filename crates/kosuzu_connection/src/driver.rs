use crate::{
    ConnectionEnd, ConnectionEndedError, Part as Selection, WaitError,
    state::{Completed, Interest, State, Summary},
    transport::Transport,
};
use alloc::collections::BTreeMap;
use core::{mem, pin::pin, task::Waker};
use kosuzu_wire::{Role, StreamId};
pub use nitori_driver::host::DriverClaimedError;
use nitori_driver::{
    clock::NoClock,
    component::{ArgsOf, Build, Component, Part, PartList},
    composition,
    driver::{Driver, ViewField},
    export_needs,
    host::{Deferred, DriverClaim, DriverHost, DriverLifecycle, Termination, Transaction},
    id::Numbered,
    need::{Pos, View},
    nitori_hetero::{List, list},
    part,
    structure::{KeyAddress, NodeKind},
};
use nitori_sync::{MutState, SharedState, TurnQueue, Wait, WaitQueue, unwinding::catch};

#[derive(Numbered)]
struct Root;
impl NodeKind for Root {
    type Children = List![];
}
#[derive(Numbered)]
struct Http;
part! {
    impl<L> Part<L> for Http {
        type Args=();
        components [Root: [OutputReady]];
    }
}
// The host owns the protocol and its queues under one borrow. Only application
// actions that need transport work schedule the root. IO runs outside the host.
#[derive(Numbered)]
struct OutputReady;
#[export_needs]
impl<L: PartList<L>> Build<Http, L, Root> for OutputReady {
    fn build<P: Pos>(_: &mut (), _: &(), _: &ArgsOf<L>, _: View<'_, Self::BuildNeeds, P>) -> Self {
        Self
    }
}
#[export_needs]
impl<L: PartList<L>> Component<Http, L, Root> for OutputReady {}
struct Http2;
composition! {
    impl for Http2: Root, NoClock, u8;
    parts [Http];
    views { RootView for Root; }
}

/// Mutable access to one passive HTTP/2 connection, with or without sharing.
/// Implemented automatically for wrappers such as [`nitori_sync::Exclusive`].
pub trait ConnectionState: MutState<State = Connection<Self::Io, Self::Parts>> {
    /// Single duplex transport.
    type Io;
    /// Static protocol selection.
    type Parts: Selection;
}
impl<S, I, P: Selection> ConnectionState for S
where
    S: MutState<State = Connection<I, P>>,
{
    type Io = I;
    type Parts = P;
}

/// Application access to a connection. If the wrapper supports cloning,
/// every clone must refer to the same state.
pub trait SharedConnection: ConnectionState + SharedState {}
impl<S: ConnectionState + SharedState> SharedConnection for S {}

/// Passive HTTP/2 state. Choose the access wrapper before claiming the driver.
///
/// ```
/// use kosuzu_connection::{Connection, ConnectionDriver};
/// use kosuzu_wire::Role;
/// use nitori_sync::Exclusive;
/// fn claim<I>(io: I) {
///     let connection = Connection::new(Role::Client, io);
///     let driver = ConnectionDriver::new(Exclusive::new(connection)).unwrap();
///     drop(driver);
/// }
/// ```
#[must_use = "claim the connection with ConnectionDriver::new"]
pub struct Connection<I, P: Selection = ()> {
    host: DriverHost<Http2, Lifecycle<I>>,
    part: core::marker::PhantomData<P>,
}
impl<I> Connection<I> {
    /// Construct a connection with only RFC 9113 enabled.
    pub fn new(role: Role, io: I) -> Self {
        Self::with_part(role, io, ())
    }
}
impl<I, P: Selection> Connection<I, P> {
    /// Install a static protocol part before sending the preface.
    #[must_use = "claim the configured connection with ConnectionDriver::new"]
    pub fn with_part(role: Role, io: I, part: P) -> Self {
        let enabled = P::EXTENDED && part.enabled();
        Self::from_state(io, part, State::new(role, enabled), None)
    }
    pub(crate) fn from_state(io: I, part: P, state: State, upgrade: Option<StreamId>) -> Self {
        let role = if state.client() {
            Role::Client
        } else {
            Role::Server
        };
        let lifecycle = Lifecycle {
            transport: Some(Transport::new(io, role, part)),
            summary: state.summary,
            active: Some(state),
            upgrade,
            completed: Completed::new(),
            waiters: BTreeMap::new(),
            open: TurnQueue::new(),
            accept: TurnQueue::new(),
        };
        Self {
            part: core::marker::PhantomData,
            host: DriverHost::new(Driver::new(NoClock, (), list![()], 0), lifecycle),
        }
    }
    pub(crate) fn open_queue(&mut self) -> &mut TurnQueue {
        &mut self.host.lifecycle_mut().open
    }
    pub(crate) fn accept_queue(&mut self) -> &mut TurnQueue {
        &mut self.host.lifecycle_mut().accept
    }
    pub(crate) fn claimed(&self) -> bool {
        self.host.claimed()
    }
    pub(crate) fn summary(&self) -> Summary {
        self.host.lifecycle().summary
    }
    pub(crate) fn take_upgrade(&mut self) -> Option<StreamId> {
        self.host.lifecycle_mut().upgrade.take()
    }
    pub(crate) fn completed(&mut self) -> &mut Completed {
        &mut self.host.lifecycle_mut().completed
    }
}

struct Lifecycle<I> {
    transport: Option<Transport<I>>,
    active: Option<State>,
    summary: Summary,
    upgrade: Option<StreamId>,
    completed: Completed,
    // At most two interests per retained stream, plus admission, SETTINGS
    // and the one outstanding PING. Empty queues leave the map immediately.
    waiters: BTreeMap<Interest, Slot>,
    open: TurnQueue,
    accept: TurnQueue,
}
impl<I> DriverLifecycle<Http2> for Lifecycle<I> {
    fn terminated(&mut self, reason: Termination, deferred: &mut Deferred<'_, Http2>) {
        let end = match reason {
            Termination::Panicked => ConnectionEnd::Panicked,
            Termination::DriverDropped => ConnectionEnd::DriverDropped,
            Termination::Completed | Termination::Ended => {
                self.summary.end.unwrap_or(ConnectionEnd::Drained)
            }
        };
        self.summary.end = Some(end);
        self.open.close(deferred.wakes());
        self.accept.close(deferred.wakes());
        for slot in self.waiters.values_mut() {
            slot.queue.close(deferred.wakes());
        }
        self.waiters.clear();
        if let Some(mut state) = self.active.take() {
            if !matches!(end, ConnectionEnd::DriverDropped | ConnectionEnd::Panicked) {
                self.completed = state.completed();
            }
            deferred.later().discard(state);
        }
    }
}

// Project the private host without exposing the polling right through Connection.
struct Access<S>(S);
impl<S: ConnectionState> MutState for Access<S> {
    type State = DriverHost<Http2, Lifecycle<S::Io>>;
    fn with_mut<R>(&mut self, op: impl FnOnce(&mut Self::State) -> R) -> R {
        self.0.with_mut(|connection| op(&mut connection.host))
    }
}

/// The unique polling future for one connection. Dropping it while live
/// publishes [`ConnectionEnd::DriverDropped`] and wakes all waiters.
/// Transport polling and destruction take place outside the state borrow.
#[must_use = "poll the driver, dropping it terminates the connection"]
pub struct ConnectionDriver<S: ConnectionState> {
    pub(crate) access: DriverAccess<S>,
    pub(crate) transport: Option<Transport<S::Io>>,
}
pub(crate) struct DriverAccess<S: ConnectionState>(DriverClaim<Access<S>, Http2, Lifecycle<S::Io>>);
impl<S: ConnectionState> ConnectionDriver<S> {
    /// Claim the transport once. A second claim fails even after termination.
    pub fn new(state: S) -> Result<Self, DriverClaimedError> {
        let mut claim = DriverHost::claim(Access(state))?;
        let transport = claim.transact(|tx| tx.update(|life, _| life.transport.take()));
        Ok(Self {
            access: DriverAccess(claim),
            transport,
        })
    }
}
impl<S: ConnectionState> DriverAccess<S> {
    pub(crate) fn register(&mut self, task: Waker) -> Option<ConnectionEnd> {
        self.0.transact_claim(|tx| {
            let _ = tx.poll(task);
            tx.host().lifecycle().summary.end
        })
    }
    pub(crate) fn finish(&mut self, end: ConnectionEnd) {
        self.0.transact(|tx| {
            tx.update(|life, _| {
                life.summary.end.get_or_insert(end);
            });
            tx.end();
        });
    }
    pub(crate) fn operate<T>(
        &mut self,
        f: impl FnOnce(&mut State) -> Result<T, ConnectionEndedError>,
    ) -> Result<T, ConnectionEndedError> {
        let mut f = Some(f);
        self.0.transact(|tx| {
            access(tx, false, |state| {
                f.take().expect("one transport operation")(state)
            })
        })
    }
    fn stop(&mut self, reason: Termination) {
        self.0.transact_claim(|tx| tx.stop(reason));
    }
    pub(crate) fn guarded<T>(&mut self, operation: impl FnOnce() -> T) -> T {
        struct Guard<'a, S: ConnectionState>(&'a mut DriverAccess<S>);
        impl<S: ConnectionState> Drop for Guard<'_, S> {
            fn drop(&mut self) {
                let _ = catch(|| self.0.stop(Termination::Panicked));
            }
        }
        let guard = Guard(self);
        let result = operation();
        mem::forget(guard);
        result
    }
}
impl<S: ConnectionState> Drop for ConnectionDriver<S> {
    fn drop(&mut self) {
        // Publish before transport drop. A failing waiter must not escape Drop.
        let _ = catch(|| self.access.stop(Termination::DriverDropped));
    }
}

fn access<I, T>(
    tx: &mut Transaction<'_, '_, Http2, Lifecycle<I>>,
    application: bool,
    f: impl FnOnce(&mut State) -> Result<T, ConnectionEndedError>,
) -> Result<T, ConnectionEndedError> {
    let mut drive = false;
    let result = tx.update(|life, deferred| {
        let Some(state) = &mut life.active else {
            return Err(ConnectionEndedError {
                end: life.summary.end.expect("terminal summary"),
            });
        };
        let result = f(state);
        life.summary = state.summary;
        if mem::take(&mut state.changed) {
            life.waiters.retain(|interest, slot| {
                if state.ready(*interest) {
                    slot.queue.wake_all(deferred.wakes());
                    false
                } else {
                    true
                }
            });
            if state.draining() {
                life.open.close(deferred.wakes());
                life.accept.close(deferred.wakes());
            }
        }
        drive = mem::take(&mut state.drive);
        result
    });
    if application && drive {
        let _ = tx.operate(&KeyAddress::here(), |view| {
            let w = ViewField::<OutputReady>::waker(&view);
            view.wakes.wake(&w, 0);
        });
    }
    result
}

pub(crate) fn operate<S: SharedConnection, T>(
    s: &S,
    f: impl FnOnce(&mut State) -> Result<T, ConnectionEndedError>,
) -> Result<T, ConnectionEndedError> {
    // A stopped host skips the operation. Keep its captures outside the borrow.
    let mut f = Some(f);
    DriverHost::transact(Access(s), |tx| {
        access(tx, true, |state| {
            f.take().expect("one application operation")(state)
        })
    })
}

#[derive(Default)]
struct Slot {
    queue: WaitQueue,
    ready: bool,
}

// Wait takes a function pointer for its queue. Project a dynamic stream or
// nonce here, rechecking readiness in the same borrow that links the node.
struct Registration<'a, S>(&'a S, Interest);
impl<S: SharedConnection> MutState for Registration<'_, S> {
    type State = Slot;
    fn with_mut<R>(&mut self, op: impl FnOnce(&mut Slot) -> R) -> R {
        self.with(op)
    }
}
impl<S: SharedConnection> SharedState for Registration<'_, S> {
    fn with<R>(&self, op: impl FnOnce(&mut Slot) -> R) -> R {
        self.0.with(|connection| {
            let life = connection.host.lifecycle_mut();
            let slot = life.waiters.entry(self.1).or_default();
            slot.ready = life.active.as_ref().is_none_or(|state| state.ready(self.1));
            let result = op(slot);
            if slot.queue.is_empty() {
                life.waiters.remove(&self.1);
            }
            result
        })
    }
}

pub(crate) async fn wait<S: SharedConnection, T, E: From<WaitError>>(
    s: &S,
    interest: Interest,
    mut f: impl FnMut(&mut State) -> Result<Option<T>, E>,
) -> Result<T, E> {
    loop {
        if let Some(value) = operate(s, |state| Ok(f(state))).map_err(WaitError::from)?? {
            return Ok(value);
        }
        let mut node = pin!(Wait::new(Registration(s, interest), |slot| &mut slot.queue));
        core::future::poll_fn(|cx| node.as_mut().poll_if(cx, |slot| !slot.ready)).await;
    }
}

#[cfg(test)]
mod unwind;
