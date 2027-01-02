use bytes::Bytes;
use iku_pseudo_headers::{
    self as pseudo, PseudoHeaderCollector, PseudoHeaderKind, PseudoHeadersPart,
    ReadPseudoHeaderList, Uniform,
};
use iku_pseudo_headers_extended_connect as ext;
use iku_semantics::{
    connection::is_connection_specific,
    content_length::{ContentLength, ContentLengthError},
    field::{
        FieldLine, FieldName, FieldSection, FieldValue, FieldValueError, LowercaseFieldNameError,
        WithIndexing,
    },
    head::{IndexedHttpRequestControl, RequestControl},
    host::{HostField, HostFieldError},
    method::Method,
    status::StatusCode,
};
use iku_semantics_extended_connect::IndexedExtendedConnect;
use iku_uri::Authority;
use kosuzu_hpack::Field;
use nitori_driver::nitori_hetero::{list::Concat, sum::Sum2};
use snafu::{OptionExt, ResultExt, Snafu, ensure};

type Base = <pseudo::Part as PseudoHeadersPart>::Fields;
type Extended = <Base as Concat<<ext::Part as PseudoHeadersPart>::Fields>>::Output;
type PseudoError<F> =
    pseudo::ReadPseudoHeaderError<<F as ReadPseudoHeaderList<Uniform<Bytes>, Bytes>>::ValueErrors>;

/// A field section after pseudo-header interpretation and Host resolution.
#[derive(Debug)]
pub struct Headers {
    /// Pseudo-header semantics with indexing policies.
    pub control: Control,
    /// Ordinary lines in original order.
    pub fields: FieldSection,
}
/// Control data of one HEADERS block.
#[derive(Debug)]
pub enum Control {
    /// Standard, asterisk or authority-form request.
    Request(IndexedHttpRequestControl),
    /// Negotiated CONNECT with a protocol identifier.
    Extended(IndexedExtendedConnect),
    /// Informational or final response.
    Response(WithIndexing<StatusCode>),
    /// No pseudo-headers.
    Trailers,
}
/// Receive a validated section incrementally, outside the connection borrow.
pub trait BuildHeaders: Sized {
    /// Start with the checked control data.
    fn begin(control: Control) -> Self;
    /// Append one ordinary field.
    fn push(&mut self, line: FieldLine);
}
impl BuildHeaders for Headers {
    fn begin(control: Control) -> Self {
        Self {
            control,
            fields: FieldSection::new(),
        }
    }
    fn push(&mut self, line: FieldLine) {
        self.fields.append(line)
    }
}
impl Headers {
    /// Deliver lines to a custom builder.
    pub fn build<B: BuildHeaders>(self) -> B {
        let mut b = B::begin(self.control);
        for line in self.fields {
            b.push(line)
        }
        b
    }
}

/// A rejected field section or body transition (RFC 9113 §8).
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum MessageError {
    /// Pseudo-header follows an ordinary line.
    #[snafu(display("pseudo-header follows an ordinary field"))]
    LatePseudo,
    /// Base pseudo-header collection failed.
    #[snafu(display("invalid HTTP pseudo-header"))]
    Pseudo {
        /// Invalid line.
        source: PseudoError<Base>,
    },
    /// Extension pseudo-header collection failed.
    #[snafu(display("invalid pseudo-header in extended request"))]
    ExtendedPseudo {
        /// Invalid line.
        source: PseudoError<Extended>,
    },
    /// Invalid request form.
    #[snafu(display("invalid request form"))]
    Request {
        /// Missing or inconsistent fields.
        source: pseudo::RequestPseudoHeadersError,
    },
    /// Invalid extended request form.
    #[snafu(display("invalid extended request form"))]
    ExtendedRequest {
        /// Missing or inconsistent fields.
        source: ext::RequestError,
    },
    /// Invalid request target.
    #[snafu(display("invalid request target"))]
    Target {
        /// Semantic cause.
        source: pseudo::IntoRequestControlError,
    },
    /// Invalid extended target.
    #[snafu(display("invalid extended request target"))]
    ExtendedTarget {
        /// Semantic cause.
        source: iku_semantics::target::TargetUriError,
    },
    /// Missing response status.
    #[snafu(display("missing response status"))]
    Status {
        /// Required field.
        source: pseudo::MissingStatusError,
    },
    /// Invalid or uppercase name.
    #[snafu(display("invalid HTTP/2 field name"))]
    Name {
        /// Name validation failure.
        source: LowercaseFieldNameError,
    },
    /// Invalid value.
    #[snafu(display("invalid HTTP/2 field value"))]
    Value {
        /// Value validation failure.
        source: FieldValueError,
    },
    /// Forbidden connection-specific line.
    #[snafu(display("connection-specific field {name:?}"))]
    ConnectionSpecific {
        /// Offending name.
        name: FieldName,
    },
    /// Invalid TE.
    #[snafu(display("TE contains a member other than trailers"))]
    Te,
    /// Invalid Host.
    #[snafu(display("invalid Host field"))]
    Host {
        /// Host parsing failure.
        source: HostFieldError,
    },
    /// A generated request must use :authority when conveying Host.
    #[snafu(display("outgoing Host requires :authority"))]
    MissingAuthority,
    /// Host cannot be empty.
    #[snafu(display("empty Host field"))]
    EmptyHost,
    /// Host disagrees with the explicit authority.
    #[snafu(display("Host disagrees with :authority"))]
    ConflictingHost,
    /// Content-Length syntax or consistency.
    #[snafu(display("invalid Content-Length"))]
    Length {
        /// Length parsing failure.
        source: ContentLengthError,
    },
    /// Content-Length forbidden for this message.
    #[snafu(display("Content-Length forbidden for this message"))]
    ForbiddenLength,
    /// END_STREAM before the full declared length.
    #[snafu(context(false))]
    #[snafu(display("message shorter than Content-Length"))]
    Incomplete {
        /// Missing bytes.
        source: IncompleteBodyError,
    },
    /// A tunnel only permits DATA.
    #[snafu(display("HEADERS forbidden in a CONNECT tunnel"))]
    TunnelHeaders,
    /// Another section followed the end of this message.
    #[snafu(display("HEADERS after END_STREAM"))]
    HeadersAfterEnd,
    /// No-content responses cannot carry trailers.
    #[snafu(display("trailers forbidden on a response without content"))]
    NoContentTrailers,
    /// A response requires a request head.
    #[snafu(display("response before request headers"))]
    ResponseBeforeRequest,
    /// Trailers must end the stream.
    #[snafu(display("trailers must carry END_STREAM"))]
    UnfinishedTrailers,
    /// Pseudo-headers cannot occur in trailers.
    #[snafu(display("pseudo-header in trailers"))]
    TrailerPseudo,
    /// A field forbidden in trailers.
    #[snafu(display("field {name:?} forbidden in trailers"))]
    TrailerField {
        /// Rejected field name.
        name: FieldName,
    },
    /// HTTP/2 does not allow switching protocols.
    #[snafu(display("status 101 forbidden in HTTP/2"))]
    SwitchingProtocols,
    /// Informational response ended the stream.
    #[snafu(display("informational response carries END_STREAM"))]
    InformationalEnd,
    /// Too many informational responses.
    #[snafu(display("too many informational responses"))]
    InformationalLimit,
    /// Extended CONNECT has not been authorized.
    #[snafu(display("extended CONNECT not enabled"))]
    NotNegotiated,
    /// Header list exceeds the limit.
    #[snafu(display("header list exceeds {limit} bytes"))]
    HeaderListLimit {
        /// Maximum allowed size including the per-line charge.
        limit: usize,
    },
}

/// A declared body was cut short by END_STREAM.
///
/// The missing byte count is read-only. Use [`Self::remaining`] to inspect it.
///
/// ```compile_fail,E0616
/// use kosuzu_connection::IncompleteBodyError;
///
/// fn clear(error: &mut IncompleteBodyError) {
///     error.remaining = 0;
/// }
/// ```
#[derive(Debug, Snafu)]
#[snafu(display("END_STREAM with {remaining} body bytes missing"))]
pub struct IncompleteBodyError {
    remaining: u64,
}

impl IncompleteBodyError {
    /// Returns the number of body bytes still expected. This is always nonzero.
    #[must_use]
    pub const fn remaining(&self) -> u64 {
        self.remaining
    }
}

/// A rejected DATA frame.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum DataError {
    /// No request head or final response yet.
    #[snafu(display("DATA before initial request or final response headers"))]
    BeforeHeaders,
    /// An earlier frame ended this direction.
    #[snafu(display("DATA after END_STREAM"))]
    AfterEnd,
    /// Content forbidden for this response.
    #[snafu(display("content forbidden for this response"))]
    NoContent,
    /// The chunk exceeds the remaining declared length.
    #[snafu(display("DATA of {received} bytes exceeds remaining Content-Length of {remaining}"))]
    Excess {
        /// Remaining Content-Length.
        remaining: u64,
        /// Size of this chunk.
        received: usize,
    },
    /// The final chunk was too short.
    #[snafu(context(false))]
    #[snafu(display("message shorter than Content-Length"))]
    Incomplete {
        /// Missing bytes.
        source: IncompleteBodyError,
    },
}
use message_error::*;
type Host = Option<WithIndexing<Authority>>;
fn ordinary(lines: &[Field], request: bool, trailers: bool) -> Result<FieldSection, MessageError> {
    let mut fields = FieldSection::new();
    for f in lines {
        ensure!(!f.name.starts_with(b":"), LatePseudoSnafu);
        let name = FieldName::from_lowercase(f.name.clone()).context(NameSnafu)?;
        let value = FieldValue::new(f.value.clone()).context(ValueSnafu)?;
        if is_connection_specific(&name) && !(request && name == FieldName::TE) {
            return ConnectionSpecificSnafu { name }.fail();
        }
        if trailers
            && (name == FieldName::HOST
                || name == FieldName::CONTENT_LENGTH
                || name.as_bytes() == b"trailer")
        {
            return TrailerFieldSnafu { name }.fail();
        }
        fields.append(FieldLine {
            name,
            value,
            indexing: f.indexing,
        });
    }
    ensure!(
        !iku_semantics::te::has_member_other_than_trailers(&fields),
        TeSnafu
    );
    Ok(fields)
}
fn collect<F: ReadPseudoHeaderList<Uniform<Bytes>, Bytes>>(
    lines: &[Field],
    kind: PseudoHeaderKind,
) -> Result<PseudoHeaderCollector<F>, PseudoError<F>> {
    let mut c = PseudoHeaderCollector::<F>::new(kind);
    for (i, f) in lines.iter().enumerate() {
        c.read_field(i, &f.name, f.value.clone(), f.indexing)?
    }
    Ok(c)
}
fn request(lines: &[Field], fields: &FieldSection, enabled: bool) -> Result<Control, MessageError> {
    let host: Host = match HostField::from_indexed_fields(fields).context(HostSnafu)? {
        Some(WithIndexing {
            value: HostField::Authority(value),
            indexing,
        }) => Some(WithIndexing { value, indexing }),
        Some(_) => return EmptyHostSnafu.fail(),
        None => None,
    };
    let check = |a: Option<&WithIndexing<Authority>>, s: Option<&WithIndexing<iku_uri::Scheme>>| {
        if let (Some(h), Some(a)) = (&host, a) {
            ensure!(
                match s {
                    Some(s) => h.value.eq_normalized(&a.value, &s.value),
                    None => h.value == a.value,
                },
                ConflictingHostSnafu
            )
        }
        Ok::<_, MessageError>(())
    };
    let base = if enabled {
        let c =
            collect::<Extended>(lines, PseudoHeaderKind::Request).context(ExtendedPseudoSnafu)?;
        check(
            c.get::<pseudo::AuthorityField, _>(),
            c.get::<pseudo::SchemeField, _>(),
        )?;
        match ext::Part::request(c).context(ExtendedRequestSnafu)? {
            Sum2::V0(p) => p,
            Sum2::V1(p) => {
                return Ok(Control::Extended(
                    p.into_control(host).context(ExtendedTargetSnafu)?,
                ));
            }
        }
    } else {
        ensure!(
            !lines.iter().any(|f| f.name == b":protocol"[..]),
            NotNegotiatedSnafu
        );
        let c = collect::<Base>(lines, PseudoHeaderKind::Request).context(PseudoSnafu)?;
        check(
            c.get::<pseudo::AuthorityField, _>(),
            c.get::<pseudo::SchemeField, _>(),
        )?;
        pseudo::Part::request(c).context(RequestSnafu)?
    };
    Ok(Control::Request(
        base.into_control(host).context(TargetSnafu)?,
    ))
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum MethodClass {
    Head,
    Connect,
    Other,
}
impl MethodClass {
    pub fn of(method: &Method) -> Self {
        if method == &Method::HEAD {
            Self::Head
        } else if method == &Method::CONNECT {
            Self::Connect
        } else {
            Self::Other
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Phase {
    Request,
    Response(u8),
    Body(Option<u64>),
    NoContent,
    Tunnel,
    Closed,
}
#[derive(Clone, Copy, Debug)]
pub(crate) struct Message {
    pub request: Phase,
    pub response: Phase,
    pub method: MethodClass,
}
impl Default for Message {
    fn default() -> Self {
        Self {
            request: Phase::Request,
            response: Phase::Response(0),
            method: MethodClass::Other,
        }
    }
}
impl Message {
    pub fn phase(&self, req: bool) -> Phase {
        if req { self.request } else { self.response }
    }
    fn commit(&mut self, req: bool, next: Phase, end: bool) -> Result<(), IncompleteBodyError> {
        if end
            && let Phase::Body(Some(remaining)) = next
            && remaining != 0
        {
            return Err(IncompleteBodyError { remaining });
        }
        let p = if end { Phase::Closed } else { next };
        if req {
            self.request = p
        } else {
            self.response = p
        }
        Ok(())
    }
    pub fn data(&mut self, req: bool, n: usize, end: bool) -> Result<(), DataError> {
        let next = match self.phase(req) {
            Phase::Body(Some(left)) => Phase::Body(Some(left.checked_sub(n as u64).context(
                data_error::ExcessSnafu {
                    remaining: left,
                    received: n,
                },
            )?)),
            p @ (Phase::Body(None) | Phase::Tunnel) => p,
            Phase::NoContent => {
                ensure!(n == 0, data_error::NoContentSnafu);
                Phase::NoContent
            }
            Phase::Request | Phase::Response(_) => return data_error::BeforeHeadersSnafu.fail(),
            Phase::Closed => return data_error::AfterEndSnafu.fail(),
        };
        self.commit(req, next, end)?;
        Ok(())
    }
    pub fn headers(
        &mut self,
        req: bool,
        lines: &[Field],
        end: bool,
        enabled: bool,
    ) -> Result<Headers, MessageError> {
        let phase = self.phase(req);
        let trailers = matches!(phase, Phase::Body(_));
        ensure!(phase != Phase::Tunnel, TunnelHeadersSnafu);
        ensure!(phase != Phase::Closed, HeadersAfterEndSnafu);
        ensure!(phase != Phase::NoContent, NoContentTrailersSnafu);
        let split = lines
            .iter()
            .take_while(|f| f.name.starts_with(b":"))
            .count();
        ensure!(!trailers || split == 0, TrailerPseudoSnafu);
        let fields = ordinary(&lines[split..], req && !trailers, trailers)?;
        let pseudo = &lines[..split];
        let length = ContentLength::from_fields(&fields)
            .context(LengthSnafu)?
            .map(ContentLength::get);
        let control = match phase {
            Phase::Request => {
                let control = request(pseudo, &fields, enabled)?;
                self.method = match &control {
                    Control::Request(c) => MethodClass::of(c.method()),
                    _ => MethodClass::Connect,
                };
                ensure!(
                    self.method != MethodClass::Connect || length.is_none(),
                    ForbiddenLengthSnafu
                );
                let next = if self.method == MethodClass::Connect {
                    Phase::Tunnel
                } else {
                    Phase::Body(length)
                };
                self.commit(req, next, end)?;
                control
            }
            Phase::Response(count) => {
                ensure!(self.request != Phase::Request, ResponseBeforeRequestSnafu);
                let c = collect::<Base>(pseudo, PseudoHeaderKind::Response).context(PseudoSnafu)?;
                let status = pseudo::Part::response(c).context(StatusSnafu)?;
                let code = status.value.get();
                let next = match code {
                    101 => return SwitchingProtocolsSnafu.fail(),
                    100..=199 => {
                        ensure!(!end, InformationalEndSnafu);
                        ensure!(length.is_none(), ForbiddenLengthSnafu);
                        ensure!(count < 16, InformationalLimitSnafu);
                        Phase::Response(count + 1)
                    }
                    200..=299 if self.method == MethodClass::Connect => {
                        ensure!(length.is_none(), ForbiddenLengthSnafu);
                        Phase::Tunnel
                    }
                    204 => {
                        ensure!(length.is_none(), ForbiddenLengthSnafu);
                        Phase::NoContent
                    }
                    304 => Phase::NoContent,
                    _ if self.method == MethodClass::Head => Phase::NoContent,
                    _ => Phase::Body(length),
                };
                self.commit(req, next, end)?;
                Control::Response(status)
            }
            Phase::Body(_) => {
                ensure!(end, UnfinishedTrailersSnafu);
                self.commit(req, phase, true)?;
                Control::Trailers
            }
            Phase::Closed | Phase::NoContent | Phase::Tunnel => {
                unreachable!("disallowed phases rejected before parsing")
            }
        };
        Ok(Headers { control, fields })
    }
}
