use super::*;
use crate::Part;
use bytes::{Buf, BufMut};
use kosuzu_wire::{
    Codec, ExtendedConnect,
    flags::*,
    settings::{Setting, SettingId as Id},
};

pub(super) fn shutdown(id: StreamId, code: Code) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(8);
    bytes.put_u32(id.get());
    bytes.put_u32(code.get());
    bytes
}
fn frame<P: Part>(
    out: &mut Vec<u8>,
    role: Role,
    max: MaxFrameSize,
    kind: T,
    flags: u8,
    id: StreamId,
    body: &[u8],
) {
    // All payloads here are constructed from validated settings, complete
    // control values or fragments sliced at the peer's current limit.
    Codec::new(role)
        .with(P::wire())
        .with_max_frame_size(max)
        .prepare(kind, flags, id, body)
        .expect("valid local frame")
        .encode(out)
        .expect("growable frame output");
}
pub(crate) fn settings_payload(role: Role, enabled: bool) -> Vec<u8> {
    let mut settings = Vec::new();
    for setting in [
        Setting {
            id: Id::MAX_CONCURRENT_STREAMS,
            value: STREAMS as u32,
        },
        Setting {
            id: Id::MAX_HEADER_LIST_SIZE,
            value: LIST as u32,
        },
    ] {
        setting.encode(&mut settings).expect("growable settings")
    }
    if role == Role::Client {
        Setting {
            id: Id::ENABLE_PUSH,
            value: 0,
        }
        .encode(&mut settings)
        .expect("growable settings")
    } else if enabled {
        ExtendedConnect::setting(true)
            .encode(&mut settings)
            .expect("growable settings")
    }
    settings
}
pub(crate) fn initial<P: Part>(role: Role, part: P) -> Bytes {
    let settings = settings_payload(role, P::EXTENDED && part.enabled());
    let mut out = Vec::new();
    if role == Role::Client {
        out.extend_from_slice(kosuzu_wire::CLIENT_CONNECTION_PREFACE);
    }
    frame::<P>(
        &mut out,
        role,
        MaxFrameSize::MIN,
        T::SETTINGS,
        0,
        ZERO,
        &settings,
    );
    out.into()
}
pub(crate) struct Output {
    pub bytes: Bytes,
    pub commit: Commit,
}
impl From<Bytes> for Output {
    fn from(bytes: Bytes) -> Self {
        Self {
            bytes,
            commit: Commit::Fixed,
        }
    }
}
pub(crate) enum Commit {
    // Control output or the remaining bytes of an already committed frame.
    Fixed,
    Headers { id: StreamId, encoder: Encoder },
    Data { id: StreamId, count: usize },
    Credit { id: StreamId, increment: i64 },
}
impl State {
    pub fn fatal<P: Part>(&self, code: Code) -> Bytes {
        let last = self
            .draining
            .unwrap_or(if self.client() { ZERO } else { self.highest });
        let mut out = Vec::new();
        frame::<P>(
            &mut out,
            self.role,
            MaxFrameSize::MIN,
            T::GOAWAY,
            0,
            ZERO,
            &shutdown(last, code),
        );
        out.into()
    }
    pub fn drained(&self) -> bool {
        self.draining.is_some()
            && !self.upgrade_pending
            && self.controls.is_empty()
            && self
                .streams
                .values()
                .all(|s| !s.active() && s.input.is_empty())
    }
    fn ready_stream(&self) -> Option<StreamId> {
        use core::ops::Bound::{Excluded, Unbounded};
        // HEADERS opens the stream on the wire. Never let a later
        // reservation implicitly close an earlier one (§5.1.1).
        let first = self
            .streams
            .iter()
            .find(|(_, s)| !s.started && s.reset.is_none())
            .map(|(&id, _)| id);
        let active = self
            .streams
            .values()
            .filter(|s| s.started && s.active())
            .count();
        self.streams
            .range((Excluded(self.cursor), Unbounded))
            .chain(self.streams.range(..=self.cursor))
            .find_map(|(&id, s)| {
                if !s.started
                    && (Some(id) != first || active >= self.peer().max_concurrent_streams as usize)
                {
                    return None;
                }
                match s.output.front()? {
                    Item::Data(bytes, _) if !bytes.is_empty() && self.send.min(s.send) <= 0 => None,
                    _ => Some(id),
                }
            })
    }
    pub fn commit(&mut self, commit: Commit) {
        match commit {
            Commit::Fixed => {}
            Commit::Headers { id, encoder } => {
                self.encoder = encoder;
                self.cursor = id;
                if self.client() {
                    self.highest = self.highest.max(id)
                }
                if let Some(s) = self.streams.get_mut(&id) {
                    s.started = true;
                    s.output.pop_front();
                    if self.role == Role::Server
                        && s.output.is_empty()
                        && s.message.response == Phase::Closed
                    {
                        self.bursts.response_finished();
                    }
                    self.changed = true;
                    self.reap(id);
                }
            }
            Commit::Credit { id, increment } => {
                if id.is_zero() {
                    self.recv += increment
                } else if let Some(s) = self.streams.get_mut(&id) {
                    s.recv += increment
                }
            }
            Commit::Data { id, count } => {
                self.cursor = id;
                self.send -= count as i64;
                if count > 0 {
                    self.bursts.data_progress();
                }
                if let Some(s) = self.streams.get_mut(&id)
                    && let Some(Item::Data(data, _)) = s.output.front_mut()
                {
                    s.send -= count as i64;
                    data.advance(count);
                    if data.is_empty() {
                        s.output.pop_front();
                        self.changed = true;
                    }
                    if self.role == Role::Server
                        && s.output.is_empty()
                        && s.message.response == Phase::Closed
                    {
                        self.bursts.response_finished();
                    }
                    self.reap(id);
                }
            }
        }
    }
    pub fn next_frame<P: Part>(&mut self) -> Output {
        let mut out = Vec::new();
        let max = self.peer().max_frame_size;
        if let Some(c) = self.controls.pop_front() {
            frame::<P>(&mut out, self.role, max, c.kind, c.flags, c.id, &c.body);
            return Bytes::from(out).into();
        }
        // Compute updates lazily, so a reset or END_STREAM withdraws an
        // uncommitted stream grant without touching connection credit.
        let credit = self.connection_credit().map(|n| (ZERO, n)).or_else(|| {
            self.streams
                .keys()
                .find_map(|&id| self.stream_credit(id).map(|n| (id, n)))
        });
        if let Some((id, increment)) = credit {
            frame::<P>(
                &mut out,
                self.role,
                max,
                T::WINDOW_UPDATE,
                0,
                id,
                &(increment as u32).to_be_bytes(),
            );
            return Output {
                bytes: out.into(),
                commit: Commit::Credit { id, increment },
            };
        }
        let Some(id) = self.ready_stream() else {
            return Bytes::new().into();
        };
        let s = self.streams.get_mut(&id).expect("selected stream");
        if let Some(Item::Data(data, end)) = s.output.front() {
            let count = data
                .len()
                .min(max.get() as usize)
                .min(self.send.min(s.send).max(0) as usize);
            let flags = if *end && count == data.len() {
                END_STREAM
            } else {
                0
            };
            frame::<P>(&mut out, self.role, max, T::DATA, flags, id, &data[..count]);
            return Output {
                bytes: out.into(),
                commit: Commit::Data { id, count },
            };
        }
        // Encode against a snapshot. A blocked first write can be
        // cancelled by a reset, GOAWAY or a new peer setting.
        let mut encoder = self.encoder.clone();
        if let Some(Item::Headers(lines, end)) = s.output.front() {
            let fields: Vec<_> = lines.iter().map(Field::as_borrowed).collect();
            let mut block = Vec::new();
            encoder
                .encode(&fields, &mut block)
                .expect("bounded list, growable output");
            // One indivisible scheduling unit, even for empty trailers.
            let mut rest = block.as_slice();
            let mut kind = T::HEADERS;
            let mut flags = if *end { END_STREAM } else { 0 };
            loop {
                let (chunk, tail) = rest.split_at(rest.len().min(max.get() as usize));
                if tail.is_empty() {
                    flags |= END_HEADERS
                }
                frame::<P>(&mut out, self.role, max, kind, flags, id, chunk);
                if tail.is_empty() {
                    break;
                }
                rest = tail;
                kind = T::CONTINUATION;
                flags = 0;
            }
        }
        Output {
            bytes: out.into(),
            commit: Commit::Headers { id, encoder },
        }
    }
    pub fn blocked_after_eof(&self) -> Option<StreamId> {
        if !self.controls.is_empty() || self.ready_stream().is_some() {
            return None;
        }
        self.streams
            .iter()
            .find_map(|(&id, s)| match s.output.front() {
                Some(Item::Data(data, _)) if !data.is_empty() && self.send.min(s.send) <= 0 => {
                    Some(id)
                }
                _ => None,
            })
    }
}
