use super::*;
use crate::Part;
use kosuzu_wire::{
    Codec, FrameHeader, Payload, Preface, Scope,
    flags::*,
    frame::{DecodeError, ViolationError},
    settings::{Setting, SettingId as Id, Settings},
};
use snafu::{ResultExt, Snafu};

/// Connection-level failure. The original wire and compression causes
/// remain available to the driver owner.
#[derive(Debug, Snafu)]
pub enum ProtocolError {
    /// Invalid client prefix.
    #[snafu(display("invalid client preface"))]
    Preface {
        /// Prefix mismatch.
        source: kosuzu_wire::preface::PrefaceError,
    },
    /// Invalid envelope.
    #[snafu(display("invalid frame header"))]
    Header {
        /// Header failure.
        source: kosuzu_wire::header::DecodeHeaderError,
    },
    /// Missing initial SETTINGS.
    #[snafu(display("invalid initial SETTINGS"))]
    Initial {
        /// First frame violation.
        source: kosuzu_wire::header::InitialSettingsError,
    },
    /// Invalid frame.
    #[snafu(display("invalid HTTP/2 frame"))]
    Frame {
        /// Wire cause.
        source: DecodeError,
    },
    /// HPACK failed, including the expanded field list limit.
    #[snafu(display("HPACK decoding failed"))]
    Compression {
        /// Compression failure.
        source: kosuzu_hpack::DecodeError,
    },
    /// Interleaved or unexpected CONTINUATION.
    #[snafu(display("unexpected frame in header block sequence"))]
    Interleaved,
    /// Too many CONTINUATION frames.
    #[snafu(display("too many CONTINUATION frames"))]
    Continuations,
    /// Compressed block exceeds the byte limit.
    #[snafu(display("compressed header block too large"))]
    BlockSize,
    /// Excessive resets.
    #[snafu(display("stream reset limit exceeded"))]
    RapidReset,
    /// Excessive empty DATA.
    #[snafu(display("empty DATA limit exceeded"))]
    EmptyFlood,
    /// Excessive control traffic.
    #[snafu(display("control frame limit exceeded"))]
    ControlFlood,
    /// Blocked control output has reached its bound.
    #[snafu(display("control output queue full"))]
    ControlQueue,
    /// DATA exceeded the connection receive window.
    #[snafu(display("connection receive window exceeded"))]
    ReceiveWindow,
    /// The connection send window overflowed.
    #[snafu(display("connection send window overflow"))]
    SendWindow,
    /// A stream window overflowed while applying SETTINGS.
    #[snafu(display("initial window change overflows stream credit"))]
    InitialWindow,
    /// A stream was used before opening.
    #[snafu(display("unexpected idle stream {id:?}"))]
    Idle {
        /// Offending identifier.
        id: StreamId,
    },
    /// Push is disabled.
    #[snafu(display("server push disabled"))]
    Push,
    /// GOAWAY increased its last identifier.
    #[snafu(display("GOAWAY last stream identifier increased"))]
    IncreasedGoaway,
    /// Unsolicited SETTINGS acknowledgement.
    #[snafu(display("unsolicited SETTINGS acknowledgement"))]
    UnexpectedAck,
    /// Extended CONNECT permission was withdrawn.
    #[snafu(display("extended CONNECT permission withdrawn"))]
    Withdrawn,
    /// Truncated message or frame at EOF.
    #[snafu(display("incomplete HTTP/2 input at EOF"))]
    Truncated,
}
impl ProtocolError {
    /// GOAWAY code for this violation.
    pub fn code(&self) -> Code {
        match self {
            Self::Compression { .. } => Code::COMPRESSION_ERROR,
            Self::Header { .. } => Code::FRAME_SIZE_ERROR,
            Self::Frame {
                source: DecodeError::Payload { source },
            } => source.error_code(),
            Self::ReceiveWindow | Self::SendWindow | Self::InitialWindow => {
                Code::FLOW_CONTROL_ERROR
            }
            Self::RapidReset
            | Self::EmptyFlood
            | Self::ControlFlood
            | Self::ControlQueue
            | Self::Continuations
            | Self::BlockSize => Code::ENHANCE_YOUR_CALM,
            _ => Code::PROTOCOL_ERROR,
        }
    }
}
type Result<T> = core::result::Result<T, ProtocolError>;
/// Hold one bounded frame. Unknown bodies are discarded directly from
/// each transport read, including when only one byte arrives at a time.
pub(crate) struct Input {
    preface: Option<Preface>,
    bytes: Vec<u8>,
    header: Option<FrameHeader>,
    skip: usize,
}
impl Input {
    pub fn new(role: Role) -> Self {
        Self {
            preface: (role == Role::Server).then(Preface::new),
            bytes: Vec::new(),
            header: None,
            skip: 0,
        }
    }
    pub fn complete(&self, s: &State) -> bool {
        self.preface.is_none()
            && self.bytes.is_empty()
            && self.skip == 0
            && s.block.is_none()
            && !s.awaiting_preface()
    }
    pub fn feed<P: Part>(&mut self, s: &mut State, mut input: &[u8]) -> Result<()> {
        if let Some(preface) = &mut self.preface {
            if !preface.feed(&mut input).context(PrefaceSnafu)? {
                return Ok(());
            }
            self.preface = None;
        }
        while !input.is_empty() {
            if self.skip != 0 {
                let n = self.skip.min(input.len());
                self.skip -= n;
                input = &input[n..];
                continue;
            }
            let want = FrameHeader::LEN + self.header.map_or(0, FrameHeader::length);
            let n = (want - self.bytes.len()).min(input.len());
            self.bytes.extend_from_slice(&input[..n]);
            input = &input[n..];
            if self.bytes.len() != want {
                break;
            }
            if self.header.is_none() {
                let h = FrameHeader::decode(&mut self.bytes.as_slice(), MaxFrameSize::MIN)
                    .context(HeaderSnafu)?;
                if s.awaiting_preface() {
                    h.check_initial_settings().context(InitialSnafu)?;
                }
                match &s.block {
                    Some(b) if h.kind() != T::CONTINUATION || h.stream_id() != b.id => {
                        return Err(ProtocolError::Interleaved);
                    }
                    None if h.kind() == T::CONTINUATION => return Err(ProtocolError::Interleaved),
                    _ => {}
                }
                if !h.kind().is_known() {
                    s.bursts.control()?;
                    self.skip = h.length();
                    self.bytes.clear();
                    continue;
                }
                self.header = Some(h);
                if h.length() != 0 {
                    continue;
                }
            }
            let h = self.header.take().expect("complete envelope");
            let id = h.stream_id();
            // Check stream state even when payload validation will return a
            // stream-scoped error. RST_STREAM is forbidden on idle streams.
            if matches!(
                h.kind(),
                T::PING | T::SETTINGS | T::WINDOW_UPDATE | T::PRIORITY | T::GOAWAY
            ) {
                s.bursts.control()?;
            }
            if !id.is_zero()
                && matches!(h.kind(), T::DATA | T::RST_STREAM | T::WINDOW_UPDATE)
                && (!id.is_client() || id > s.highest)
            {
                return Err(ProtocolError::Idle { id });
            }
            let sender = if s.client() {
                Role::Server
            } else {
                Role::Client
            };
            let decoded = Codec::new(sender)
                .with(P::wire())
                .decode(&mut self.bytes.as_slice());
            match decoded {
                Ok(Some(f)) => s.frame(h, f.payload)?,
                Err(DecodeError::Payload { source }) if source.scope() == Scope::Stream(id) => {
                    if let ViolationError::SelfDependency {
                        fragment: Some(range),
                    } = source.source
                    {
                        // The ignored priority field must not desynchronize HPACK.
                        s.frame(h, Payload::Headers(&self.bytes[FrameHeader::LEN..][range]))?;
                    } else if s.streams.get(&id).is_some_and(Stream::active)
                        && !matches!(source.source, ViolationError::SelfDependency { .. })
                    {
                        s.reject(id, source.error_code())?
                    }
                }
                Err(source) => return Err(ProtocolError::Frame { source }),
                Ok(None) => return Err(ProtocolError::Truncated),
            }
            self.bytes.clear();
            if s.failure.is_some() {
                break;
            }
        }
        Ok(())
    }
}
pub(crate) struct Withdrawn;

impl PeerSettings {
    // Apply validated parameters in order, preserving intermediate HPACK
    // reductions and RFC 8441's prohibition on withdrawing an advertisement.
    pub(crate) fn apply(
        &mut self,
        setting: Setting,
        encoder: &mut Encoder,
    ) -> core::result::Result<(), Withdrawn> {
        let v = setting.value;
        match setting.id {
            Id::INITIAL_WINDOW_SIZE => self.initial_window_size = v,
            Id::MAX_FRAME_SIZE => {
                self.max_frame_size = MaxFrameSize::new(v).expect("validated setting")
            }
            Id::MAX_CONCURRENT_STREAMS => self.max_concurrent_streams = v,
            Id::MAX_HEADER_LIST_SIZE => self.max_header_list_size = v,
            Id::HEADER_TABLE_SIZE => {
                self.header_table_size = v;
                encoder.set_max_protocol_table_size(v.min(4096))
            }
            Id::ENABLE_CONNECT_PROTOCOL => {
                if v == 0 && self.enable_connect_protocol {
                    return Err(Withdrawn);
                }
                self.enable_connect_protocol = v == 1;
            }
            _ => {}
        }
        Ok(())
    }
}
impl State {
    fn awaiting_preface(&self) -> bool {
        self.upgrade_pending || self.summary.peer.is_none()
    }
    // Charge protocol-induced resets separately from application cancellation.
    fn reject(&mut self, id: StreamId, code: Code) -> Result<()> {
        self.bursts.reset()?;
        // A stream error can stop a pending upload after the response
        // has already reached END_STREAM. Preserve the reader's queue.
        if self.client()
            && let Some(s) = self.streams.get_mut(&id)
            && s.message.response == Phase::Closed
        {
            s.stop_upload(code);
            self.control(T::RST_STREAM, 0, id, &code.get().to_be_bytes());
            self.changed = true;
            self.reap(id);
        } else {
            self.reset(id, code, true);
        }
        Ok(())
    }

    fn frame(&mut self, h: FrameHeader, p: Payload<'_>) -> Result<()> {
        let id = h.stream_id();
        let end = h.flags() & END_STREAM != 0;
        let ack = h.flags() & ACK != 0;
        match p {
            Payload::Priority | Payload::Unknown => {}
            Payload::PushPromise { .. } => return Err(ProtocolError::Push),
            Payload::Settings(_) if ack => {
                if self.acknowledged {
                    return Err(ProtocolError::UnexpectedAck);
                }
                self.acknowledged = true;
            }
            Payload::Settings(settings) => {
                self.settings(settings)?;
                self.upgrade_pending = false;
                self.changed = true;
                self.control(T::SETTINGS, ACK, ZERO, &[]);
            }
            Payload::Ping(nonce) if !ack => self.control(T::PING, ACK, ZERO, &nonce),
            Payload::Ping(nonce) => {
                if self.ping == Some(nonce) {
                    self.pong = self.ping.take();
                    self.changed = true
                }
            }
            Payload::Goaway {
                last_stream_id,
                error_code,
                ..
            } => {
                if self
                    .summary
                    .goaway
                    .is_some_and(|g| last_stream_id > g.last_stream_id)
                {
                    return Err(ProtocolError::IncreasedGoaway);
                }
                self.summary.goaway = Some(Goaway {
                    last_stream_id,
                    error_code,
                });
                if self.client() {
                    let refused: Vec<_> = self
                        .streams
                        .iter()
                        .filter(|(id, s)| {
                            s.message.response != Phase::Closed
                                && (**id > last_stream_id || !s.started)
                        })
                        .map(|(&id, _)| id)
                        .collect();
                    for id in refused {
                        self.reset(id, Code::REFUSED_STREAM, false)
                    }
                }
                self.goaway();
                self.changed = true;
            }
            Payload::WindowUpdate(n) => {
                let credit = i64::from(n.get());
                let req = self.client();
                if id.is_zero() {
                    self.send += credit;
                    if self.send > MAX {
                        return Err(ProtocolError::SendWindow);
                    }
                } else if let Some(s) = self.streams.get_mut(&id)
                    && s.send_open(req)
                {
                    s.send += credit;
                    if s.send > MAX {
                        self.reject(id, Code::FLOW_CONTROL_ERROR)?
                    }
                }
            }
            Payload::RstStream(code) => {
                self.bursts.reset()?;
                let client = self.client();
                if let Some(s) = self.streams.get_mut(&id) {
                    if client && code == Code::NO_ERROR && s.message.response == Phase::Closed {
                        // RFC 9113 §8.1: an early final response survives
                        // cancellation of the remaining upload.
                        s.stop_upload(code);
                        self.changed = true;
                        self.reap(id);
                    } else if s.active() {
                        self.reset(id, code, false)
                    }
                }
            }
            Payload::Headers(bytes) | Payload::Continuation(bytes) => {
                let b = self.block.get_or_insert_with(|| Block {
                    id,
                    end,
                    bytes: Vec::new(),
                    continuations: 0,
                });
                if h.kind() == T::CONTINUATION {
                    b.continuations += 1;
                    if b.continuations > 16 {
                        return Err(ProtocolError::Continuations);
                    }
                }
                if b.bytes.len() + bytes.len() > LIST {
                    return Err(ProtocolError::BlockSize);
                }
                b.bytes.extend_from_slice(bytes);
                if h.flags() & END_HEADERS != 0 {
                    let block = self.block.take().expect("fragment installed");
                    self.headers(block)?;
                }
            }
            Payload::Data(data) => self.data(id, h.length(), data, end)?,
        }
        Ok(())
    }
    fn settings(&mut self, settings: Settings<'_>) -> Result<()> {
        let mut peer = self.peer();
        let req = self.client();
        for setting in settings.iter() {
            let previous = peer.initial_window_size;
            peer.apply(setting, &mut self.encoder)
                .map_err(|Withdrawn| ProtocolError::Withdrawn)?;
            if peer.initial_window_size != previous {
                let delta = i64::from(peer.initial_window_size) - i64::from(previous);
                for s in self.streams.values_mut().filter(|s| s.send_open(req)) {
                    s.send += delta;
                    if s.send > MAX {
                        return Err(ProtocolError::InitialWindow);
                    }
                }
            }
        }
        self.summary.peer = Some(peer);
        Ok(())
    }
    fn headers(&mut self, b: Block) -> Result<()> {
        // Drain HPACK even for reset, refused and malformed streams.
        let lines = self
            .decoder
            .decode(b.bytes.as_slice())
            .collect::<core::result::Result<Vec<_>, _>>()
            .context(CompressionSnafu)?;
        let id = b.id;
        let req = !self.client();
        if !id.is_client() || (!req && id > self.highest) {
            return Err(ProtocolError::Idle { id });
        }
        let new = req && id > self.highest;
        if new {
            self.highest = id;
            if self.draining.is_some() {
                return self.bursts.control();
            }
            if self.streams.len() >= STREAMS {
                self.reject(id, Code::REFUSED_STREAM)?;
                return Ok(());
            }
            self.streams.insert(id, Stream::new(self.peer(), false));
        }
        let Some(s) = self.streams.get_mut(&id).filter(|s| s.active()) else {
            return self.bursts.control();
        };
        if s.message.phase(req) == Phase::Closed {
            self.reject(id, Code::STREAM_CLOSED)?;
            return Ok(());
        }
        let Ok(headers) = s.message.headers(req, &lines, b.end, self.advertised) else {
            self.reject(id, Code::PROTOCOL_ERROR)?;
            return Ok(());
        };
        if s.reader {
            s.input
                .push_back(Event::Headers(alloc::boxed::Box::new(headers)))
        }
        if new {
            self.incoming.push_back(id)
        }
        self.bursts.controls = self.bursts.controls.saturating_sub(1);
        if !req && b.end {
            self.bursts.response_finished();
        }
        self.changed = true;
        self.reap(id);
        Ok(())
    }
    fn data(&mut self, id: StreamId, full: usize, data: &[u8], end: bool) -> Result<()> {
        self.recv -= full as i64;
        if self.recv < 0 {
            return Err(ProtocolError::ReceiveWindow);
        }
        if data.is_empty() && !end {
            self.bursts.empty += 1;
            if self.bursts.empty > 128 {
                return Err(ProtocolError::EmptyFlood);
            }
        }
        let req = !self.client();
        let Some(s) = self.streams.get_mut(&id).filter(|s| s.active()) else {
            return self.bursts.control();
        };
        s.recv -= full as i64;
        if s.recv < 0 {
            self.reject(id, Code::FLOW_CONTROL_ERROR)?;
            return Ok(());
        }
        if s.message.phase(req) == Phase::Closed {
            self.reject(id, Code::STREAM_CLOSED)?;
            return Ok(());
        }
        if s.message.data(req, data.len(), end).is_err() {
            self.reject(id, Code::PROTOCOL_ERROR)?;
            return Ok(());
        }
        if !data.is_empty() {
            self.bursts.data_progress()
        }
        if s.reader && !data.is_empty() {
            // One growing run, never a queue entry per tiny frame.
            if let Some(Event::Data(run)) = s.input.back_mut() {
                run.extend_from_slice(data)
            } else {
                s.input.push_back(Event::Data(data.to_vec()))
            }
            self.buffered += data.len();
            s.buffered += data.len();
        }
        if !req && end {
            self.bursts.response_finished();
        }
        self.return_credit(id);
        self.changed |= end || !data.is_empty();
        self.reap(id);
        Ok(())
    }
}
