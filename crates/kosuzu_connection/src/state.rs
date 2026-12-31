use crate::{
    AcceptRequestError, Headers, MessageError, OpenRequestError, PingError, ReceiveError,
    SendDataError, SendHeadersError, StreamError,
    message::{Message, Phase},
};
use alloc::{
    collections::{BTreeMap, VecDeque},
    vec::Vec,
};
use bytes::Bytes;
use kosuzu_hpack::{Decoder, Encoder, Field};
use kosuzu_wire::{ErrorCode as Code, FrameType as T, MaxFrameSize, Role, StreamId};
mod incoming;
mod outgoing;
pub use incoming::ProtocolError;
pub(crate) use incoming::{Input, Withdrawn};
pub(crate) use outgoing::{Commit, Output, initial, settings_payload};
pub(crate) const WINDOW: i64 = 65535;
const MAX: i64 = 0x7fff_ffff;
const BUDGET: usize = 1024 * 1024;
const STREAMS: usize = 100;
const OUTPUT_ITEMS: usize = 2;
const LIST: usize = 65536;
const ZERO: StreamId = StreamId::ZERO;

/// Summary available through handles even after teardown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionEnd {
    /// Both directions drained.
    Drained,
    /// Clean input EOF after all pending output has been flushed.
    Eof,
    /// Protocol failure, including a resource limit.
    Failed(Code),
    /// IO failed or a required window update became impossible after EOF.
    Transport,
    /// The driver was dropped before completion.
    DriverDropped,
    /// A driver operation unwound.
    Panicked,
}
/// Last effective peer limits.
#[derive(Clone, Copy, Debug)]
pub struct PeerSettings {
    /// HPACK table ceiling advertised by the peer.
    pub header_table_size: u32,
    /// Initial stream credit.
    pub initial_window_size: u32,
    /// Maximum DATA or HEADERS fragment.
    pub max_frame_size: MaxFrameSize,
    /// Maximum number of concurrent requests.
    pub max_concurrent_streams: u32,
    /// Advertised field list limit.
    pub max_header_list_size: u32,
    /// Peer permission for protocol-bearing requests.
    pub enable_connect_protocol: bool,
}
impl Default for PeerSettings {
    fn default() -> Self {
        Self {
            header_table_size: 4096,
            initial_window_size: WINDOW as u32,
            max_frame_size: MaxFrameSize::MIN,
            max_concurrent_streams: u32::MAX,
            max_header_list_size: u32::MAX,
            enable_connect_protocol: false,
        }
    }
}
/// Last GOAWAY observed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Goaway {
    /// Highest possibly processed stream.
    pub last_stream_id: StreamId,
    /// Peer reason.
    pub error_code: Code,
}
/// A received field section or a run of contiguous DATA. End of input
/// is reported separately by [crate::ReceiveEnd::receive].
#[derive(Debug)]
pub enum Event {
    /// Includes informational responses and trailers.
    Headers(alloc::boxed::Box<Headers>),
    /// Padding excluded. Adjacent DATA can be coalesced.
    Data(Vec<u8>),
}
#[derive(Clone, Copy, Default)]
pub(crate) struct Summary {
    pub peer: Option<PeerSettings>,
    pub goaway: Option<Goaway>,
    pub end: Option<ConnectionEnd>,
}
pub(crate) type Completed = BTreeMap<StreamId, Result<VecDeque<Event>, Code>>;
enum Item {
    Headers(Vec<Field>, bool),
    Data(Bytes, bool),
}
struct Stream {
    message: Message,
    input: VecDeque<Event>,
    output: VecDeque<Item>,
    reset: Option<Code>,
    stopped: Option<Code>,
    dispatched: bool,
    reader: bool,
    writer: bool,
    started: bool,
    send: i64,
    recv: i64,
    buffered: usize,
}
impl Stream {
    fn new(peer: PeerSettings, client: bool) -> Self {
        Self {
            message: Message::default(),
            input: VecDeque::new(),
            output: VecDeque::new(),
            reset: None,
            stopped: None,
            dispatched: client,
            reader: true,
            writer: true,
            started: !client,
            send: peer.initial_window_size.into(),
            recv: WINDOW,
            buffered: 0,
        }
    }
    fn stop_upload(&mut self, code: Code) {
        self.output.clear();
        self.message.request = Phase::Closed;
        self.stopped = Some(code);
    }
    fn send_open(&self, req: bool) -> bool {
        self.reset.is_none()
            && (!self.output.is_empty() || self.message.phase(req) != Phase::Closed)
    }
    fn active(&self) -> bool {
        self.reset.is_none()
            && (!self.output.is_empty()
                || self.message.request != Phase::Closed
                || self.message.response != Phase::Closed)
    }
    fn check(&self) -> Result<(), StreamError> {
        if let Some(code) = self.reset {
            return Err(StreamError::Reset { code });
        }
        Ok(())
    }
}
struct Block {
    id: StreamId,
    end: bool,
    bytes: Vec<u8>,
    continuations: u8,
}
struct ControlFrame {
    kind: T,
    flags: u8,
    id: StreamId,
    body: Vec<u8>,
}
#[derive(Default)]
struct Bursts {
    resets: u16,
    empty: u16,
    controls: u16,
}

impl Bursts {
    fn control(&mut self) -> Result<(), ProtocolError> {
        self.controls += 1;
        if self.controls > 1024 {
            return Err(ProtocolError::ControlFlood);
        }
        Ok(())
    }
    fn reset(&mut self) -> Result<(), ProtocolError> {
        self.resets += 1;
        if self.resets > 128 {
            return Err(ProtocolError::RapidReset);
        }
        Ok(())
    }
    fn data_progress(&mut self) {
        self.empty = self.empty.saturating_sub(1);
        // One DATA frame can entail both stream and connection updates.
        self.controls = self.controls.saturating_sub(2);
    }
    fn response_finished(&mut self) {
        self.resets = self.resets.saturating_sub(1);
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Interest {
    Open,
    Accept,
    Settings,
    Ping([u8; 8]),
    Read(StreamId),
    Write(StreamId),
}

pub(crate) struct State {
    role: Role,
    pub summary: Summary,
    streams: BTreeMap<StreamId, Stream>,
    incoming: VecDeque<StreamId>,
    next: Option<StreamId>,
    highest: StreamId,
    draining: Option<StreamId>,
    peer_eof: bool,
    pub ping: Option<[u8; 8]>,
    pub pong: Option<[u8; 8]>,
    pub changed: bool,
    pub drive: bool,
    pub failure: Option<ProtocolError>,
    pub enabled: bool,
    pub advertised: bool,
    // The upgraded request can complete before the wire SETTINGS arrive.
    // HTTP2-Settings alone cannot finish the connection preface.
    upgrade_pending: bool,
    acknowledged: bool,
    controls: VecDeque<ControlFrame>,
    cursor: StreamId,
    send: i64,
    recv: i64,
    buffered: usize,
    encoder: Encoder,
    decoder: Decoder,
    block: Option<Block>,
    bursts: Bursts,
}
impl State {
    pub fn new(role: Role, enabled: bool) -> Self {
        Self::with_encoder(role, enabled, Encoder::new(4096))
    }
    #[must_use = "use the state with its negotiated compression context"]
    pub fn with_encoder(role: Role, enabled: bool, encoder: Encoder) -> Self {
        Self {
            role,
            summary: Summary::default(),
            streams: BTreeMap::new(),
            incoming: VecDeque::new(),
            next: StreamId::new(1).ok(),
            highest: ZERO,
            draining: None,
            peer_eof: false,
            ping: None,
            pong: None,
            changed: false,
            drive: false,
            failure: None,
            enabled,
            advertised: false,
            upgrade_pending: false,
            acknowledged: false,
            controls: VecDeque::new(),
            cursor: ZERO,
            send: WINDOW,
            recv: WINDOW,
            buffered: 0,
            encoder,
            decoder: Decoder::new(4096, LIST),
            block: None,
            bursts: Bursts::default(),
        }
    }
    pub fn upgrade(&mut self, method: crate::message::MethodClass) -> StreamId {
        // The entire request, including any body, passed over HTTP/1.1.
        let id = self.next.expect("fresh connection starts at stream one");
        let mut stream = Stream::new(self.peer(), self.client());
        stream.started = true;
        stream.dispatched = true;
        stream.message.request = Phase::Closed;
        stream.message.method = method;
        self.streams.insert(id, stream);
        self.upgrade_pending = true;
        self.highest = id;
        self.next = id.checked_next();
        id
    }
    pub fn client(&self) -> bool {
        self.role == Role::Client
    }
    fn peer(&self) -> PeerSettings {
        self.summary.peer.unwrap_or_default()
    }
    pub fn draining(&self) -> bool {
        self.peer_eof || self.draining.is_some() || self.summary.goaway.is_some()
    }
    fn has_capacity(&self) -> bool {
        self.streams.len() < STREAMS
            && self.streams.values().filter(|s| s.active()).count()
                < self.peer().max_concurrent_streams as usize
    }
    pub fn ready(&self, interest: Interest) -> bool {
        match interest {
            Interest::Open => self.draining() || self.next.is_none() || self.has_capacity(),
            Interest::Accept => self.draining() || !self.incoming.is_empty(),
            Interest::Settings => self.summary.peer.is_some(),
            Interest::Ping(nonce) => self.ping != Some(nonce),
            Interest::Read(id) => self.streams.get(&id).is_none_or(|s| {
                s.reset.is_some()
                    || !s.input.is_empty()
                    || s.message.phase(!self.client()) == Phase::Closed
            }),
            Interest::Write(id) => self.streams.get(&id).is_none_or(|s| {
                s.reset.is_some() || s.stopped.is_some() || s.output.len() < OUTPUT_ITEMS
            }),
        }
    }
    pub fn open(&mut self) -> Result<Option<StreamId>, OpenRequestError> {
        if !self.client() {
            return Err(OpenRequestError::NotClient);
        }
        if self.draining() {
            return Err(OpenRequestError::Draining);
        }
        let id = self.next.ok_or(OpenRequestError::StreamIdsExhausted)?;
        if !self.has_capacity() {
            return Ok(None);
        }
        self.next = id.checked_next();
        self.streams.insert(id, Stream::new(self.peer(), true));
        Ok(Some(id))
    }
    pub fn accept(&mut self) -> Result<Option<StreamId>, AcceptRequestError> {
        if self.client() {
            return Err(AcceptRequestError::NotServer);
        }
        if let Some(id) = self.incoming.pop_front() {
            if let Some(s) = self.streams.get_mut(&id) {
                s.dispatched = true
            }
            return Ok(Some(id));
        }
        if self.draining() {
            return Err(AcceptRequestError::Draining);
        }
        Ok(None)
    }
    fn control(&mut self, kind: T, flags: u8, id: StreamId, body: &[u8]) {
        if self.controls.len() >= 2048 {
            self.failure.get_or_insert(ProtocolError::ControlQueue);
        } else {
            self.controls.push_back(ControlFrame {
                kind,
                flags,
                id,
                body: body.to_vec(),
            })
        }
        self.drive = true;
    }
    pub fn ping(&mut self, nonce: [u8; 8]) -> Result<(), PingError> {
        if self.ping.is_some() {
            return Err(PingError::PingOutstanding);
        }
        self.ping = Some(nonce);
        self.pong = None;
        self.control(T::PING, 0, ZERO, &nonce);
        Ok(())
    }
    fn cancel_reservations(&mut self) {
        if self.client() {
            let reservations: Vec<_> = self
                .streams
                .iter()
                .filter(|(_, s)| !s.started)
                .map(|(&id, _)| id)
                .collect();
            for id in reservations {
                self.reset(id, Code::REFUSED_STREAM, false)
            }
        }
    }
    pub fn peer_finished(&mut self) {
        self.peer_eof = true;
        self.cancel_reservations();
        self.changed = true;
    }
    pub fn output_finished(&self) -> bool {
        self.controls.is_empty() && self.streams.values().all(|s| !s.send_open(self.client()))
    }
    pub fn goaway(&mut self) {
        if self.draining.is_none() {
            let last = if self.client() { ZERO } else { self.highest };
            self.draining = Some(last);
            self.cancel_reservations();
            self.control(
                T::GOAWAY,
                0,
                ZERO,
                &outgoing::shutdown(last, Code::NO_ERROR),
            );
            self.changed = true;
        }
    }
    // Limit outstanding credit to available aggregate storage. Pending
    // WINDOW_UPDATE frames are not credit until the wire write commits.
    fn connection_credit(&self) -> Option<i64> {
        let target = WINDOW.min((BUDGET - self.buffered) as i64);
        let delta = target - self.recv;
        (delta >= WINDOW / 2 || (delta > 0 && self.recv == 0)).then_some(delta)
    }
    fn stream_credit(&self, id: StreamId) -> Option<i64> {
        let s = self.streams.get(&id)?;
        let delta = WINDOW - s.recv - s.buffered as i64;
        (s.reset.is_none()
            && s.message.phase(!self.client()) != Phase::Closed
            && delta >= WINDOW / 2)
            .then_some(delta)
    }
    fn return_credit(&mut self, id: StreamId) {
        self.drive |= self.connection_credit().is_some() || self.stream_credit(id).is_some();
    }
    pub fn receive(&mut self, id: StreamId) -> Result<Option<Option<Event>>, ReceiveError> {
        let req = !self.client();
        let s = self.streams.get_mut(&id).ok_or(StreamError::Closed)?;
        s.check()?;
        let Some(event) = s.input.pop_front() else {
            return Ok((s.message.phase(req) == Phase::Closed).then_some(None));
        };
        if let Event::Data(ref data) = event {
            self.buffered -= data.len();
            s.buffered -= data.len();
            self.return_credit(id);
        }
        if self.draining.is_some() {
            self.drive = true
        }
        Ok(Some(Some(event)))
    }
    fn enqueue<E: From<StreamError>>(
        &mut self,
        id: StreamId,
        prepare: impl FnOnce(&mut Message) -> Result<Item, E>,
    ) -> Result<Option<()>, E> {
        let s = self.streams.get_mut(&id).ok_or(StreamError::Closed)?;
        s.check()?;
        if let Some(code) = s.stopped {
            return Err(StreamError::Reset { code }.into());
        }
        if s.output.len() >= OUTPUT_ITEMS {
            return Ok(None);
        }
        let mut message = s.message;
        let item = prepare(&mut message)?;
        s.message = message;
        s.output.push_back(item);
        self.drive = true;
        Ok(Some(()))
    }
    pub fn enqueue_headers(
        &mut self,
        id: StreamId,
        lines: &[Field],
        end: bool,
    ) -> Result<Option<()>, SendHeadersError> {
        let req = self.client();
        let peer = self.peer();
        let enabled = self.enabled && peer.enable_connect_protocol;
        self.enqueue(id, |m| {
            let limit = LIST.min(peer.max_header_list_size as usize);
            let mut left = limit;
            for f in lines {
                left = left
                    .checked_sub(32)
                    .and_then(|v| v.checked_sub(f.name.len()))
                    .and_then(|v| v.checked_sub(f.value.len()))
                    .ok_or(MessageError::HeaderListLimit { limit })?;
            }
            m.headers(req, lines, end, enabled)?;
            // Incoming requests can use the Host fallback. Clients must
            // convey available authority explicitly (RFC 9113 §8.3.1).
            if req
                && lines.iter().any(|f| f.name == b"host"[..])
                && !lines.iter().any(|f| f.name == b":authority"[..])
            {
                return Err(MessageError::MissingAuthority.into());
            }
            // Do not retain caller-owned Bytes owners under the lock.
            Ok(Item::Headers(
                lines
                    .iter()
                    .map(|f| Field {
                        name: Bytes::copy_from_slice(&f.name),
                        value: Bytes::copy_from_slice(&f.value),
                        indexing: f.indexing,
                    })
                    .collect(),
                end,
            ))
        })
    }
    pub fn enqueue_data(
        &mut self,
        id: StreamId,
        data: &[u8],
        end: bool,
    ) -> Result<Option<()>, SendDataError> {
        let req = self.client();
        self.enqueue(id, |m| {
            m.data(req, data.len(), end)?;
            Ok(Item::Data(Bytes::copy_from_slice(data), end))
        })
    }
    pub fn reset(&mut self, id: StreamId, code: Code, send: bool) {
        self.drive = true;

        let mut emit = send;
        if let Some(s) = self.streams.get_mut(&id) {
            if s.reset.is_some() {
                return;
            }
            emit &= s.started && s.active();
            self.buffered -= s.buffered;
            s.buffered = 0;
            s.reset = Some(code);
            s.input = VecDeque::new();
            s.output = VecDeque::new();
            if !s.dispatched || (!s.reader && !s.writer) {
                self.streams.remove(&id);
                self.incoming.retain(|&k| k != id);
            }
        }
        if emit {
            self.control(T::RST_STREAM, 0, id, &code.get().to_be_bytes())
        }

        self.changed = true;
    }
    // Completed receive queues belong to their readers. Transfer just these
    // events (never HPACK, waiters or sending state) when the transport ends.
    pub fn completed(&mut self) -> Completed {
        let req = !self.client();
        self.streams
            .iter_mut()
            .filter(|(_, s)| s.reader && s.dispatched)
            .filter_map(|(&id, s)| {
                if let Some(code) = s.reset {
                    return Some((id, Err(code)));
                }
                (s.message.phase(req) == Phase::Closed)
                    .then(|| (id, Ok(core::mem::take(&mut s.input))))
            })
            .collect()
    }
    pub fn input_finished(&self) -> bool {
        self.streams.values().all(|s| {
            !s.started || s.reset.is_some() || s.message.phase(!self.client()) == Phase::Closed
        })
    }
    pub fn release(&mut self, id: StreamId, read: bool) {
        let req = self.client();
        let Some(s) = self.streams.get_mut(&id) else {
            return;
        };
        if read {
            s.reader = false;
            s.input = VecDeque::new();
            self.buffered -= s.buffered;
            s.buffered = 0;
        } else {
            s.writer = false
        }
        let abandoned = !s.writer && s.message.phase(req) != Phase::Closed;
        if abandoned && s.active() {
            if req && s.message.response == Phase::Closed {
                // Keep a complete early response available to the reader.
                s.output.clear();
                s.message.request = Phase::Closed;
                self.control(T::RST_STREAM, 0, id, &Code::NO_ERROR.get().to_be_bytes());
                self.changed = true;
            } else {
                self.reset(id, Code::CANCEL, true)
            }
        }
        self.return_credit(id);
        self.reap(id);
        self.drive = true;
    }
    fn reap(&mut self, id: StreamId) {
        if let Some(s) = self.streams.get(&id)
            && !s.reader
            && !s.writer
            && s.output.is_empty()
        {
            if s.active() {
                let code = if !self.client() && s.message.response == Phase::Closed {
                    Code::NO_ERROR
                } else {
                    Code::CANCEL
                };
                self.reset(id, code, true);
            }
            self.streams.remove(&id);
            self.changed = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn last_client_id_is_never_reused() {
        let mut s = State::new(Role::Client, false);
        s.next = Some(StreamId::MAX);
        assert_eq!(s.open().unwrap(), Some(StreamId::MAX));
        for _ in 0..2 {
            assert!(matches!(
                s.open(),
                Err(OpenRequestError::StreamIdsExhausted)
            ))
        }
    }
}
