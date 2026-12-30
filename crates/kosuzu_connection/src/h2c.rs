//! Legacy HTTP/1.1 upgrade handoff (RFC 7540 §3.2, deprecated by RFC 9113).
//!
//! Both endpoints must check the original non-CONNECT [UpgradeMethod].
//! Before sending 101 Switching Protocols, the HTTP/1.1 server must check
//! for exactly one HTTP2-Settings field, base64url-decode it and call
//! [ServerSettings::decode]. These checks leave the IO with HTTP/1.1,
//! so the server can decline the upgrade and handle the request normally.
//!
//! After the complete request body and the 101 exchange, pass the resulting
//! IO with all unread bytes intact to [client] or [server]. Both endpoints
//! still send and verify their normal HTTP/2 connection prefaces.
//! Claim the half-closed first stream with
//! [ConnectionHandle::take_upgrade_stream](crate::ConnectionHandle::take_upgrade_stream).
//! Subsequent open and accept operations start at stream 3.
//! Use [ConnectionDriver::new] for prior knowledge or ALPN `h2`.

use crate::{
    ConnectionDriver, Part, PeerSettings,
    message::MethodClass,
    state::{State, Withdrawn, settings_payload},
};
use iku_semantics::method::Method;
use kosuzu_hpack::Encoder;
use kosuzu_wire::{
    MaxFrameSize, Role,
    header::MaxFrameSizeError,
    settings::{Setting, SettingError, Settings},
};
use snafu::{Snafu, ensure};

/// The response semantics of a non-CONNECT HTTP/1.1 upgrade request.
#[derive(Clone, Copy, Debug)]
pub struct UpgradeMethod(MethodClass);

/// A CONNECT tunnel cannot be the completed request on stream 1.
#[derive(Debug, Snafu)]
#[snafu(display("CONNECT cannot initiate an h2c upgrade"))]
pub struct UpgradeMethodError;

impl TryFrom<&Method> for UpgradeMethod {
    type Error = UpgradeMethodError;

    fn try_from(method: &Method) -> Result<Self, Self::Error> {
        match MethodClass::of(method) {
            MethodClass::Connect => Err(UpgradeMethodError),
            class => Ok(Self(class)),
        }
    }
}

/// A rejected HTTP2-Settings field, before the protocol switch.
#[derive(Debug, Snafu)]
pub enum SettingsError {
    /// The decoded payload exceeds the initial frame size limit.
    #[snafu(display("HTTP2-Settings length {length} exceeds {} bytes", limit.get()))]
    TooLarge {
        /// Decoded payload length.
        length: usize,
        /// Initial frame size limit.
        limit: MaxFrameSize,
    },
    /// The final six-octet entry is incomplete.
    #[snafu(display("HTTP2-Settings length {length} is not a multiple of six"))]
    PartialSetting {
        /// Decoded payload length.
        length: usize,
    },
    /// ENABLE_PUSH is a boolean.
    #[snafu(display("invalid ENABLE_PUSH value {value}"))]
    EnablePush {
        /// Rejected value.
        value: u32,
    },
    /// Stream credit is limited to 31 bits.
    #[snafu(display("initial window {value} exceeds the 31-bit maximum"))]
    InitialWindowSize {
        /// Rejected value.
        value: u32,
    },
    /// Invalid advertised maximum frame size.
    #[snafu(transparent)]
    MaxFrameSize {
        /// Rejected frame size.
        source: MaxFrameSizeError,
    },
    /// Invalid value of a selected extension.
    #[snafu(display("invalid extension setting {setting:?}"))]
    Extension {
        /// Rejected parameter.
        setting: Setting,
    },
    /// ENABLE_CONNECT_PROTOCOL changed from one to zero.
    #[snafu(display("HTTP2-Settings withdraws Extended CONNECT support"))]
    Withdrawn,
}

/// Effective client settings and the server's selected protocol part.
/// This value owns the result, independent of the HTTP/1.1 input buffer.
pub struct ServerSettings<P: Part = ()> {
    part: P,
    peer: PeerSettings,
    encoder: Encoder,
}

impl<P: Part> core::fmt::Debug for ServerSettings<P> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("ServerSettings")
            .field("peer", &self.peer)
            .finish_non_exhaustive()
    }
}

impl<P: Part> ServerSettings<P> {
    /// Validate the base64url-decoded HTTP2-Settings field **before**
    /// sending 101. Pass `()` for the base protocol. The same part will
    /// govern the upgraded connection, including its wire SETTINGS.
    pub fn decode(bytes: &[u8], part: P) -> Result<Self, SettingsError> {
        let length = bytes.len();
        let limit = MaxFrameSize::MIN;
        ensure!(
            length <= limit.get() as usize,
            TooLargeSnafu { length, limit }
        );
        let (entries, remainder) = bytes.as_chunks::<6>();
        ensure!(remainder.is_empty(), PartialSettingSnafu { length });
        let settings = Settings::from_entries::<P::Wire>(entries, Role::Client).map_err(
            |error| match error {
                SettingError::EnablePush { value } => SettingsError::EnablePush { value },
                SettingError::InitialWindowSize { value } => {
                    SettingsError::InitialWindowSize { value }
                }
                SettingError::MaxFrameSize { source } => SettingsError::MaxFrameSize { source },
                SettingError::Extension { setting } => SettingsError::Extension { setting },
                SettingError::ServerEnabledPush => {
                    unreachable!("HTTP2-Settings always has a client sender")
                }
            },
        )?;
        let mut peer = PeerSettings::default();
        let mut encoder = Encoder::new(peer.header_table_size);
        for setting in settings.iter() {
            peer.apply(setting, &mut encoder)
                .map_err(|Withdrawn| SettingsError::Withdrawn)?;
        }
        Ok(Self {
            part,
            peer,
            encoder,
        })
    }
}

/// Base64url-encode these bytes without padding for the client's
/// HTTP2-Settings field. They match the SETTINGS sent by [client].
pub fn client_settings() -> bytes::Bytes {
    settings_payload(Role::Client, false).into()
}

/// Resume after receiving 101 for a non-CONNECT request. Use the
/// [client_settings] payload in the original HTTP/1.1 exchange.
pub fn client<I, P: Part>(io: I, method: UpgradeMethod, part: P) -> ConnectionDriver<I, P> {
    let mut state = State::new(Role::Client, P::EXTENDED && part.enabled());
    let id = state.upgrade(method.0);
    ConnectionDriver::from_state(io, part, state, Some(id))
}

/// Resume after sending 101 for a non-CONNECT request. Decode the field
/// with [ServerSettings::decode] before sending that response. The 101
/// implicitly acknowledges the settings, so no extra SETTINGS ACK is sent.
pub fn server<I, P: Part>(
    io: I,
    method: UpgradeMethod,
    settings: ServerSettings<P>,
) -> ConnectionDriver<I, P> {
    let ServerSettings {
        part,
        peer,
        encoder,
    } = settings;
    let mut state = State::with_encoder(Role::Server, P::EXTENDED && part.enabled(), encoder);
    state.summary.peer = Some(peer);
    let id = state.upgrade(method.0);
    ConnectionDriver::from_state(io, part, state, Some(id))
}
