use super::*;
use crate::{Buf, BufMut, Codec, ExtendedConnect, FrameType, MaxFrameSize, Role, StreamId};
use alloc::{sync::Arc, task::Wake, vec::Vec};
use core::{
    num::NonZeroUsize,
    pin::{Pin, pin},
    sync::atomic::{AtomicUsize, Ordering},
    task::{Context, Poll, Waker},
};
use nitori_io::{Read, ReadSegment, Write, WriteSegment};

#[derive(Default)]
struct Count(AtomicUsize);
impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}
fn drive<T>(future: impl Future<Output = T>, expected: usize) -> T {
    let mut future = pin!(future);
    let count = Arc::new(Count::default());
    let waker = Waker::from(count.clone());
    let mut cx = Context::from_waker(&waker);
    for i in 0..=expected {
        if let Poll::Ready(result) = future.as_mut().poll(&mut cx) {
            assert_eq!(i, expected);
            return result;
        }
        assert_eq!(count.0.load(Ordering::Relaxed), i + 1);
    }
    panic!("operation still pending after {expected} wakes")
}
#[derive(Default)]
struct ByteIo {
    bytes: Vec<u8>,
    pos: usize,
    ready: bool,
    fail_at: Option<usize>,
}
impl ByteIo {
    fn wait(&mut self, cx: &mut Context<'_>) -> bool {
        self.ready = !self.ready;
        if self.ready {
            cx.waker().wake_by_ref();
        }
        self.ready
    }
}
nitori_call::family_receiver!(impl [] for ByteIo);
#[derive(Debug, Snafu)]
#[snafu(display("interrupted transfer"))]
struct InterruptedError;

impl Read for ByteIo {
    type Error = InterruptedError;
    type Metadata = ();
    fn poll_read<'v, B: BufMut + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        out: &mut B,
    ) -> Poll<Result<Option<ReadSegment<()>>, Self::Error>>
    where
        Self: 'v,
    {
        let this = host.get_pin_mut().get_mut();
        if this.wait(cx) {
            return Poll::Pending;
        }
        if this.fail_at == Some(this.pos) {
            return Poll::Ready(Err(InterruptedError));
        }
        let Some(&byte) = this.bytes.get(this.pos) else {
            return Poll::Ready(Ok(None));
        };
        out.put_u8(byte);
        this.pos += 1;
        Poll::Ready(Ok(Some(ReadSegment {
            count: NonZeroUsize::MIN,
            metadata: (),
        })))
    }
}
impl Write<()> for ByteIo {
    type Error = InterruptedError;
    type Report = ();
    fn poll_write<'v, B: Buf + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        input: &mut B,
        _: &(),
    ) -> Poll<Result<Option<WriteSegment<()>>, Self::Error>>
    where
        Self: 'v,
    {
        let this = host.get_pin_mut().get_mut();
        if this.wait(cx) {
            return Poll::Pending;
        }
        if this.fail_at == Some(this.bytes.len()) {
            return Poll::Ready(Err(InterruptedError));
        }
        this.bytes.push(input.get_u8());
        Poll::Ready(Ok(Some(WriteSegment {
            count: NonZeroUsize::MIN,
            report: (),
        })))
    }
}
#[test]
fn operation_futures_are_send_with_direct_access() {
    fn assert_send(_: impl Future + Send) {}

    let codec = Codec::new(Role::Server).with(ExtendedConnect);
    let frame = codec
        .prepare(FrameType::PING, 0, StreamId::ZERO, b"abcdefgh")
        .unwrap();
    // Direct access is Send even without std. A host-bound call also
    // carries a ReceiverSlot, which requires nitori_call's std feature for Send.
    let mut input = nitori_call::DirectAccess(b"".as_slice());
    let mut output = nitori_call::DirectAccess(Vec::<u8>::new());
    let mut scratch = [0; 8];
    assert_send(read_header(&mut input, codec.max_frame_size()));
    assert_send(read_payload(
        &mut input,
        &codec,
        frame.header(),
        &mut scratch,
    ));
    assert_send(skip_payload(&mut input, frame.header()));
    assert_send(read_frame(&mut input, &codec, &mut scratch));
    assert_send(write_header(&mut output, frame.header()));
    assert_send(write_frame(&mut output, &frame));
}

#[test]
fn skip_reports_committed_bytes_across_suspensions() {
    let header =
        FrameHeader::new(1024, FrameType(0xff), 0, StreamId::ZERO, MaxFrameSize::MIN).unwrap();
    for offset in [0, 511, 512, 513, 1023] {
        let mut io = ByteIo {
            bytes: alloc::vec![0; 1024],
            fail_at: Some(offset),
            ..ByteIo::default()
        };
        let error = drive(io.skip_payload_unpin(header), offset + 1).unwrap_err();
        let TransferError::Read {
            source: InterruptedError,
            completed,
            header: failed,
        } = error
        else {
            panic!("unexpected skip failure {error:?}");
        };
        assert_eq!(failed, header);
        assert_eq!(completed, offset);
        assert_eq!(io.pos, offset);
    }
}

#[test]
fn pending_before_every_octet() {
    let codec = Codec::new(Role::Server);
    let mut io = ByteIo::default();
    let mut scratch = [0; 8];
    let frames = [
        (0, 1, &b"abc"[..]),
        (1, 1, b"head"),
        (2, 1, &[0; 5]),
        (3, 1, &[0; 4]),
        (4, 0, &[0, 2, 0, 0, 0, 0]),
        (5, 1, &[0, 0, 0, 2]),
        (6, 0, b"12345678"),
        (7, 0, &[0; 8]),
        (8, 0, &[0, 0, 0, 1]),
        (9, 1, b"last"),
        (255, 1, &[42; 1500]),
    ];
    for (kind, stream, body) in frames {
        let id = StreamId::new(stream).unwrap();
        let frame = codec.prepare(FrameType(kind), 0, id, body).unwrap();
        let size = body.len() + 9;
        drive(io.write_frame_unpin(&frame), size).unwrap();
        let read = drive(io.read_frame_unpin(&codec, &mut scratch), size)
            .unwrap()
            .unwrap();
        assert_eq!(read.header, frame.header());
        assert_eq!(io.pos, io.bytes.len());
        if kind <= 9 {
            assert_eq!(&scratch[..body.len()], body);
        }
    }
    assert!(
        drive(io.read_frame_unpin(&codec, &mut scratch), 1)
            .unwrap()
            .is_none()
    );
}
#[test]
fn original_io_failure_and_exact_progress() {
    let codec = Codec::new(Role::Client);
    let frame = codec
        .prepare(FrameType::PING, 0, StreamId::ZERO, b"abcdefgh")
        .unwrap();
    for offset in 0..17 {
        let mut io = ByteIo {
            fail_at: Some(offset),
            ..ByteIo::default()
        };
        let e = drive(io.write_frame_unpin(&frame), offset + 1).unwrap_err();
        assert_eq!(e.completed(), offset);
        assert!(matches!(e.host_error(), Some(InterruptedError)));
        assert_eq!(io.bytes.len(), offset);
        let e = drive(io.read_frame_unpin(&codec, &mut [0; 8]), offset + 1).unwrap_err();
        assert_eq!(io.pos, offset);
        assert_eq!(e.error_code(), None);
        assert_eq!(e.scope(), None);
        match e {
            ReadFrameError::Header {
                source:
                    ReadHeaderError::Read {
                        source: InterruptedError,
                        completed,
                    },
            } => assert_eq!(completed, offset),
            ReadFrameError::Payload {
                source:
                    ReadPayloadError::Transfer {
                        source:
                            TransferError::Read {
                                completed,
                                source: InterruptedError,
                                ..
                            },
                    },
            } => assert_eq!(completed + 9, offset),
            _ => panic!("unexpected error {e:?}"),
        }
    }
}
#[test]
fn cancellation_preserves_committed_prefix() {
    let mut io = ByteIo::default();
    let codec = Codec::new(Role::Server);
    let frame = codec
        .prepare(FrameType::PING, 0, StreamId::ZERO, b"abcdefgh")
        .unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    {
        let mut write = pin!(io.write_frame_unpin(&frame));
        for _ in 0..12 {
            assert!(write.as_mut().poll(&mut cx).is_pending());
        }
    }
    assert_eq!(&io.bytes[9..], b"ab");
    io.ready = false;
    let mut scratch = [0; 8];
    {
        let mut read = pin!(io.read_frame_unpin(&codec, &mut scratch));
        for _ in 0..11 {
            assert!(read.as_mut().poll(&mut cx).is_pending());
        }
    }
    assert_eq!(io.pos, 10);
    assert_eq!(scratch[0], b'a');
}
