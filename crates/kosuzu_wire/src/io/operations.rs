use super::*;
use crate::{Codec, Frame, MaxFrameSize, Part, frame::Outgoing};
use core::{
    future::poll_fn,
    task::{Poll, ready},
};
use nitori_call::{ReceiverAccess, call};
use nitori_io::{
    Read, ReadExt as _, ReadSegment, Write,
    calls::{ReadArrayError, ReadArrayExt as _, WriteAllError, WriteAllExt as _},
};
use snafu::{ResultExt, ensure};

/// Read nine bytes or return None for EOF before the first byte.
///
/// # Panics
/// Synchronous calls require always-ready IO as described in [`crate::io`].
#[call(sync)]
pub async fn read_header<F: Read<Metadata = ()>>(
    io: &mut impl ReceiverAccess<Family = F>,
    limit: MaxFrameSize,
) -> Result<Option<FrameHeader>, ReadHeaderError<F::Error>> {
    let bytes = match io.read_array::<9>().await {
        Ok(read) => read.value,
        Err(ReadArrayError::Incomplete { source }) if source.completed() == 0 => return Ok(None),
        Err(ReadArrayError::Incomplete { source }) => {
            return Err(ReadHeaderError::Truncated { source });
        }
        Err(ReadArrayError::Receiver { source, completed }) => {
            return Err(ReadHeaderError::Read { source, completed });
        }
    };
    Ok(Some(FrameHeader::read_complete(
        &mut bytes.as_slice(),
        limit,
    )?))
}

fn segment_len<E>(
    result: Result<Option<ReadSegment<()>>, E>,
    header: FrameHeader,
    completed: usize,
) -> Result<usize, TransferError<E>> {
    match result {
        Ok(Some(segment)) => Ok(segment.count.get()),
        Ok(None) => Err(TransferError::Truncated { header, completed }),
        Err(source) => Err(TransferError::Read {
            source,
            header,
            completed,
        }),
    }
}

/// Discard exactly one payload without allocating or reading ahead.
///
/// # Panics
/// Synchronous calls require always-ready IO as described in [`crate::io`].
#[call(sync)]
pub async fn skip_payload<F: Read<Metadata = ()>>(
    io: &mut impl ReceiverAccess<Family = F>,
    header: FrameHeader,
) -> Result<(), TransferError<F::Error>> {
    let mut completed = 0;
    poll_fn(|cx| {
        // Keep the discard buffer off the future, even when a read suspends.
        let mut discard = [0; 512];
        while completed < header.length() {
            let count = (header.length() - completed).min(discard.len());
            let mut out = &mut discard[..count];
            let result = ready!(io.poll_access(cx, |view, cx| {
                F::poll_read(view.into_pin(), cx, &mut out)
            }));
            completed += segment_len(result, header, completed)?;
        }
        Poll::Ready(Ok(()))
    })
    .await
}

/// Consume a payload after checking its header against connection state.
/// Unknown types need no caller storage. Known frames borrow `scratch`.
///
/// # Panics
/// Synchronous calls require always-ready IO as described in [`crate::io`].
#[call(sync)]
pub async fn read_payload<'a, F: Read<Metadata = ()>, P: Part>(
    io: &mut impl ReceiverAccess<Family = F>,
    codec: &Codec<P>,
    header: FrameHeader,
    scratch: &'a mut [u8],
) -> Result<Frame<'a>, ReadPayloadError<F::Error>> {
    let length = header.length();
    let limit = codec.max_frame_size();
    if length > limit.get() as usize {
        return Err(FrameSizeError { length, limit }.into());
    }
    let body = if header.kind().is_known() {
        ensure!(
            scratch.len() >= length,
            read_payload_error::CapacitySnafu {
                header,
                available: scratch.len()
            }
        );
        let mut completed = 0;
        while completed < length {
            let mut out = &mut scratch[completed..length];
            completed += segment_len(io.read(&mut out).await, header, completed)?;
        }
        &scratch[..length]
    } else {
        skip_payload(io, header).await?;
        &[][..]
    };
    Ok(codec.parse(header, body)?)
}

/// Read one frame, returning None only at a clean frame boundary.
///
/// # Panics
/// Synchronous calls require always-ready IO as described in [`crate::io`].
#[call(sync)]
pub async fn read_frame<'a, F: Read<Metadata = ()>, P: Part>(
    io: &mut impl ReceiverAccess<Family = F>,
    codec: &Codec<P>,
    scratch: &'a mut [u8],
) -> Result<Option<Frame<'a>>, ReadFrameError<F::Error>> {
    let Some(header) = read_header(io, codec.max_frame_size())
        .await
        .context(HeaderSnafu)?
    else {
        return Ok(None);
    };
    read_payload(io, codec, header, scratch)
        .await
        .context(PayloadSnafu)
        .map(Some)
}

/// Write the nine-octet header without flushing.
///
/// # Panics
/// Synchronous calls require always-ready IO as described in [`crate::io`].
#[call(sync)]
pub async fn write_header<F: Write<(), Report = ()>>(
    io: &mut impl ReceiverAccess<Family = F>,
    header: FrameHeader,
) -> Result<(), WriteAllError<F::Error>> {
    let mut bytes = [0; 9];
    header.put(&mut bytes.as_mut_slice());
    io.write_all(bytes.as_slice(), ()).await
}

/// Write one checked frame without flushing. Error progress includes the header.
///
/// # Panics
/// Synchronous calls require always-ready IO as described in [`crate::io`].
#[call(sync)]
pub async fn write_frame<'a, F: Write<(), Report = ()>>(
    io: &mut impl ReceiverAccess<Family = F>,
    frame: &Outgoing<'a>,
) -> Result<(), WriteAllError<F::Error>> {
    let mut prefix = [0; 11];
    io.write_all(frame.bytes(&mut prefix), ()).await
}
