//! SETTINGS entries in transmission order (RFC 9113 §6.5). Repeated
//! identifiers are significant. Unclaimed identifiers are ignored on input.
use crate::{Buf, BufMut, CapacityError, ErrorCode, MaxFrameSize, Role, header::MaxFrameSizeError};
use snafu::{Snafu, ensure};

/// Open SETTINGS identifier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SettingId(pub u16);
impl SettingId {
    /// HPACK dynamic table limit.
    pub const HEADER_TABLE_SIZE: Self = Self(1);
    /// Whether server push is permitted.
    pub const ENABLE_PUSH: Self = Self(2);
    /// Limit on concurrently open streams.
    pub const MAX_CONCURRENT_STREAMS: Self = Self(3);
    /// Initial stream flow-control window.
    pub const INITIAL_WINDOW_SIZE: Self = Self(4);
    /// Maximum accepted frame payload.
    pub const MAX_FRAME_SIZE: Self = Self(5);
    /// Advisory field section size limit.
    pub const MAX_HEADER_LIST_SIZE: Self = Self(6);
    /// Extended CONNECT support (RFC 8441 §3).
    pub const ENABLE_CONNECT_PROTOCOL: Self = Self(8);
}

/// A six-octet settings parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Setting {
    /// Identifier in the settings registry.
    pub id: SettingId,
    /// Unsigned wire value.
    pub value: u32,
}
impl Setting {
    /// Serialize a single pair. [`crate::Codec::prepare`] checks the complete
    /// list against the sender role and the selected parts before transmission.
    pub fn encode(self, out: &mut (impl BufMut + ?Sized)) -> Result<(), CapacityError> {
        CapacityError::check(out, 6)?;
        out.put_u16(self.id.0);
        out.put_u32(self.value);
        Ok(())
    }
}

/// A static extension of the six built-in settings. Use a pair of parts
/// to compose independent extensions, or `()` for none.
pub trait Part {
    /// Extension claims. Overlap is a compile-time error in a codec.
    const SETTINGS: Registry;
}
/// A static set of identifier claims and value checks.
#[derive(Debug)]
pub struct Registry(Claims);
#[derive(Debug)]
enum Claims {
    Empty,
    Single(SettingId, fn(u32) -> bool),
    Pair(&'static Registry, &'static Registry),
}
impl Registry {
    /// Register an extension setting. Its check must be deterministic.
    /// Identifiers 1 through 6 and 8 belong to the built-in parts.
    pub const fn setting<const ID: u16>(valid: fn(u32) -> bool) -> Self {
        const {
            assert!(
                !matches!(ID, 1..=6 | 8),
                "cannot replace a built-in setting"
            );
        }
        Self(Claims::Single(SettingId(ID), valid))
    }
    const fn contains(&self, id: SettingId) -> bool {
        match self.0 {
            Claims::Empty => false,
            Claims::Single(key, _) => key.0 == id.0,
            Claims::Pair(a, b) => a.contains(id) || b.contains(id),
        }
    }
    const fn overlaps(&self, other: &Self) -> bool {
        match self.0 {
            Claims::Empty => false,
            Claims::Single(id, _) => other.contains(id),
            Claims::Pair(a, b) => a.overlaps(other) || b.overlaps(other),
        }
    }
    fn check(&self, setting: Setting) -> Option<bool> {
        match self.0 {
            Claims::Single(id, check) if id == setting.id => Some(check(setting.value)),
            Claims::Pair(a, b) => a.check(setting).or_else(|| b.check(setting)),
            _ => None,
        }
    }
}
impl Part for () {
    const SETTINGS: Registry = Registry(Claims::Empty);
}
impl<A: Part, B: Part> Part for (A, B) {
    const SETTINGS: Registry = {
        assert!(
            !A::SETTINGS.overlaps(&B::SETTINGS),
            "duplicate SETTINGS claim"
        );
        Registry(Claims::Pair(&A::SETTINGS, &B::SETTINGS))
    };
}

/// Claim SETTINGS_ENABLE_CONNECT_PROTOCOL without advertising or enabling it.
#[derive(Clone, Copy, Debug)]
pub struct ExtendedConnect;
impl Part for ExtendedConnect {
    const SETTINGS: Registry = Registry(Claims::Single(SettingId::ENABLE_CONNECT_PROTOCOL, |v| {
        v <= 1
    }));
}
impl ExtendedConnect {
    /// Explicitly advertise the selected value. After sending true, a sender
    /// must never send false on the same connection (RFC 8441 §3).
    pub const fn setting(enabled: bool) -> Setting {
        Setting {
            id: SettingId::ENABLE_CONNECT_PROTOCOL,
            value: enabled as u32,
        }
    }
}

/// Invalid parameter of a structurally complete SETTINGS frame.
#[derive(Debug, Snafu)]
pub enum SettingError {
    /// ENABLE_PUSH is a boolean.
    #[snafu(display("invalid ENABLE_PUSH value {value}"))]
    EnablePush {
        /// Offending value.
        value: u32,
    },
    /// A server may only explicitly send zero.
    #[snafu(display("server sent ENABLE_PUSH = 1"))]
    ServerEnabledPush,
    /// The initial stream window cannot exceed 31 bits.
    #[snafu(display("initial window {value} exceeds the 31-bit maximum"))]
    InitialWindowSize {
        /// Offending value.
        value: u32,
    },
    /// Invalid receiver frame size limit.
    #[snafu(transparent)]
    MaxFrameSize {
        /// Invalid size.
        source: MaxFrameSizeError,
    },
    /// Value outside an extension's registered domain.
    #[snafu(display("invalid extension setting {setting:?}"))]
    Extension {
        /// Rejected parameter.
        setting: Setting,
    },
}
impl SettingError {
    /// Connection error required by §6.5.2.
    pub const fn error_code(&self) -> ErrorCode {
        match self {
            Self::InitialWindowSize { .. } => ErrorCode::FLOW_CONTROL_ERROR,
            _ => ErrorCode::PROTOCOL_ERROR,
        }
    }
}

/// Validated parameters. Iteration skips unsupported identifiers and retains
/// every recognized occurrence, including duplicates.
#[derive(Debug, Clone, Copy)]
pub struct Settings<'a> {
    bytes: &'a [[u8; 6]],
    registry: &'static Registry,
}
fn entries(bytes: &[[u8; 6]]) -> impl Iterator<Item = Setting> {
    bytes.iter().map(|p| p.as_slice()).map(|mut pair| Setting {
        id: SettingId(pair.get_u16()),
        value: pair.get_u32(),
    })
}
impl<'a> Settings<'a> {
    /// Validate individual parameters from complete six-octet entries.
    /// The enclosing protocol checks the payload length and applies the
    /// entries in order, including rules that depend on earlier values.
    pub fn from_entries<P: Part>(bytes: &'a [[u8; 6]], sender: Role) -> Result<Self, SettingError> {
        let registry = &P::SETTINGS;
        for setting in entries(bytes) {
            let value = setting.value;
            match setting.id {
                SettingId::ENABLE_PUSH => {
                    ensure!(value <= 1, EnablePushSnafu { value });
                    ensure!(sender != Role::Server || value == 0, ServerEnabledPushSnafu);
                }
                SettingId::INITIAL_WINDOW_SIZE => {
                    ensure!(value <= 0x7fff_ffff, InitialWindowSizeSnafu { value })
                }
                SettingId::MAX_FRAME_SIZE => {
                    MaxFrameSize::new(value)?;
                }
                SettingId::HEADER_TABLE_SIZE
                | SettingId::MAX_CONCURRENT_STREAMS
                | SettingId::MAX_HEADER_LIST_SIZE => {}
                _ => ensure!(
                    registry.check(setting) != Some(false),
                    ExtensionSnafu { setting }
                ),
            }
        }
        Ok(Self { bytes, registry })
    }
    fn known(&self, id: SettingId) -> bool {
        (1..=6).contains(&id.0) || self.registry.contains(id)
    }
    pub(crate) fn check_send(self) -> Result<(), SendSettingError> {
        let mut enabled = false;
        for setting in entries(self.bytes) {
            ensure!(self.known(setting.id), UnclaimedSnafu { id: setting.id });
            if setting.id == SettingId::ENABLE_CONNECT_PROTOCOL {
                ensure!(!enabled || setting.value == 1, ConnectDisabledSnafu);
                enabled = setting.value == 1;
            }
        }
        Ok(())
    }
    /// Apply in order, leaving previous connection values alone for absent keys.
    pub fn iter(self) -> impl Iterator<Item = Setting> + 'a {
        entries(self.bytes).filter(move |s| self.known(s.id))
    }
}

/// Additional sender obligations for SETTINGS.
#[derive(Debug, Snafu)]
pub enum SendSettingError {
    /// Only selected parts can advertise extension settings.
    #[snafu(display("unclaimed outgoing setting {id:?}"))]
    Unclaimed {
        /// Unsupported setting identifier.
        id: SettingId,
    },
    /// RFC 8441 §3 forbids reverting to zero after sending one.
    #[snafu(display("cannot withdraw Extended CONNECT support"))]
    ConnectDisabled,
}
