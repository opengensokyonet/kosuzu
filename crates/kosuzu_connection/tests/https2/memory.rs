use bytes::{Buf, BufMut};
use nitori_io::{Flush, Read, ReadResult, ReadSegment, Write, WriteResult, WriteSegment};
use std::{
    cell::RefCell,
    collections::VecDeque,
    future::poll_fn,
    num::NonZeroUsize,
    pin::{Pin, pin},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

#[derive(Default)]
struct Queue {
    bytes: VecDeque<u8>,
    reader: Option<Waker>,
    written: usize,
    closed: bool,
}
pub(super) struct Pipe {
    input: Rc<RefCell<Queue>>,
    output: Rc<RefCell<Queue>>,
    chunk: usize,
}
impl Drop for Pipe {
    fn drop(&mut self) {
        let mut q = self.output.borrow_mut();
        q.closed = true;
        let reader = q.reader.take();
        drop(q);
        if let Some(reader) = reader {
            reader.wake()
        }
    }
}
impl Pipe {
    pub(super) fn counter(&self) -> impl Fn() -> usize + use<> {
        let queue = self.output.clone();
        move || queue.borrow().written
    }
}

pub(super) fn pair(chunk: usize) -> (Pipe, Pipe) {
    let a = Rc::new(RefCell::new(Queue::default()));
    let b = Rc::new(RefCell::new(Queue::default()));
    (
        Pipe {
            input: a.clone(),
            output: b.clone(),
            chunk,
        },
        Pipe {
            input: b,
            output: a,
            chunk,
        },
    )
}

nitori_call::family_receiver!(impl [] for Pipe);
impl Read for Pipe {
    type Metadata = ();
    type Error = std::io::Error;
    fn poll_read<'v, B: BufMut + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        out: &mut B,
    ) -> Poll<ReadResult<Self>>
    where
        Self: 'v,
    {
        let pipe = host.get_pin_mut().get_mut();
        let mut q = pipe.input.borrow_mut();
        if q.bytes.is_empty() && !q.closed && out.has_remaining_mut() {
            q.reader = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let n = pipe
            .chunk
            .min(out.remaining_mut())
            .min(q.bytes.chunk().len());
        out.put_slice(&q.bytes.chunk()[..n]);
        q.bytes.advance(n);
        Poll::Ready(Ok(NonZeroUsize::new(n).map(|count| ReadSegment {
            count,
            metadata: (),
        })))
    }
}
impl Write<()> for Pipe {
    type Error = std::io::Error;
    type Report = ();
    fn poll_write<'v, B: Buf + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        _: &mut Context<'_>,
        input: &mut B,
        _: &(),
    ) -> Poll<WriteResult<Self, ()>>
    where
        Self: 'v,
    {
        let pipe = host.get_pin_mut().get_mut();
        let n = pipe.chunk.min(input.chunk().len());
        let mut q = pipe.output.borrow_mut();
        q.bytes.extend(&input.chunk()[..n]);
        input.advance(n);
        q.written += n;
        let reader = q.reader.take();
        drop(q);
        if let Some(w) = reader {
            w.wake()
        }
        Poll::Ready(Ok(
            NonZeroUsize::new(n).map(|count| WriteSegment { count, report: () })
        ))
    }
}
impl Flush for Pipe {
    type Error = std::io::Error;
    fn poll_flush<'v>(
        _: Pin<&mut Self::ReceiverView<'v>>,
        _: &mut Context<'_>,
    ) -> Poll<Result<(), Self::Error>>
    where
        Self: 'v,
    {
        Poll::Ready(Ok(()))
    }
}

struct Signal(AtomicUsize);
impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

pub(super) fn run<T>(f: impl Future<Output = T>) -> T {
    let signal = Arc::new(Signal(AtomicUsize::new(0)));
    let waker = Waker::from(signal.clone());
    let mut f = pin!(f);
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let before = signal.0.load(Ordering::Relaxed);
        if let Poll::Ready(value) = f.as_mut().poll(&mut Context::from_waker(&waker)) {
            return value;
        }
        assert_ne!(
            signal.0.load(Ordering::Relaxed),
            before,
            "no wake on memory loopback"
        );
        assert!(
            Instant::now() < deadline,
            "loopback timed out after {before} wakes"
        );
    }
}

pub(super) async fn join<A, B>(a: impl Future<Output = A>, b: impl Future<Output = B>) -> (A, B) {
    let (mut a, mut b) = (pin!(a), pin!(b));
    let (mut left, mut right) = (Poll::Pending, Poll::Pending);
    poll_fn(|cx| {
        if left.is_pending() {
            left = a.as_mut().poll(cx);
        }
        if right.is_pending() {
            right = b.as_mut().poll(cx);
        }
        if left.is_ready() && right.is_ready() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    let (Poll::Ready(a), Poll::Ready(b)) = (left, right) else {
        unreachable!()
    };
    (a, b)
}
