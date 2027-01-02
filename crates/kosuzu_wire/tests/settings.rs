//! SETTINGS validation, ordering, and extension negotiation.

use kosuzu_wire::{
    Codec, ErrorCode, ExtendedConnect, FrameType, Part, Payload, Role, Scope, StreamId,
    frame::{DecodeError, PrepareError, ViolationError},
    settings::{Registry, SendSettingError, Setting, SettingError, SettingId},
};
use std::error::Error;

fn wire(entries: &[(u16, u32)]) -> Vec<u8> {
    let mut bytes = vec![0, 0, (entries.len() * 6) as u8, 4, 0, 0, 0, 0, 0];
    for (id, value) in entries {
        bytes.extend(id.to_be_bytes());
        bytes.extend(value.to_be_bytes());
    }
    bytes
}
fn decode<P: Part>(
    codec: Codec<P>,
    entries: &[(u16, u32)],
) -> Result<Vec<(u16, u32)>, DecodeError> {
    let input = wire(entries);
    let frame = codec.decode(&mut input.as_slice())?.unwrap();
    let Payload::Settings(settings) = frame.payload else {
        panic!()
    };
    Ok(settings.iter().map(|s| (s.id.0, s.value)).collect())
}
#[test]
fn duplicates_keep_order_unknown_ids_disappear() {
    let client = Codec::new(Role::Client);
    let known = [
        (1, u32::MAX),
        (2, 1),
        (3, 0),
        (3, u32::MAX),
        (4, 0),
        (4, 0x7fff_ffff),
        (5, 16384),
        (5, 16777215),
        (6, u32::MAX),
        (2, 0),
    ];
    let mut params = known.to_vec();
    params.insert(2, (0xffff, u32::MAX));
    params.insert(4, (0, 5));
    params.insert(5, (8, 2));
    assert_eq!(decode(client, &params).unwrap(), known);
    assert!(decode(client, &[]).unwrap().is_empty());
    assert_eq!(
        decode(Codec::new(Role::Server), &[(2, 0)]).unwrap(),
        [(2, 0)]
    );
    let mut pairs = vec![];
    for (id, value) in known {
        Setting {
            id: SettingId(id),
            value,
        }
        .encode(&mut pairs)
        .unwrap();
    }
    let mut output = vec![];
    client
        .prepare(FrameType::SETTINGS, 0, StreamId::ZERO, &pairs)
        .unwrap()
        .encode(&mut output)
        .unwrap();
    assert_eq!(output, wire(&known));
}

fn violation<P: Part>(codec: Codec<P>, id: u16, value: u32, code: ErrorCode) -> SettingError {
    let e = decode(codec, &[(id, value), (id, 0)]).unwrap_err();
    let DecodeError::Payload { source } = e else {
        panic!()
    };
    assert_eq!(source.error_code(), code);
    assert_eq!(source.scope(), Scope::Connection);
    assert!(
        source
            .source()
            .unwrap()
            .source()
            .unwrap()
            .is::<SettingError>()
    );
    let ViolationError::Setting { source } = source.source else {
        panic!()
    };
    source
}
#[test]
fn value_domains_and_role() {
    let client = Codec::new(Role::Client);
    let protocol = ErrorCode::PROTOCOL_ERROR;
    assert!(matches!(
        violation(client, 2, 2, protocol),
        SettingError::EnablePush { value: 2 }
    ));
    assert!(matches!(
        violation(Codec::new(Role::Server), 2, 1, protocol),
        SettingError::ServerEnabledPush
    ));
    for value in [0x8000_0000, u32::MAX] {
        assert!(
            matches!(violation(client,4,value,ErrorCode::FLOW_CONTROL_ERROR),SettingError::InitialWindowSize{value:n} if value==n)
        );
    }
    for value in [0, 16383, 16777216, u32::MAX] {
        assert!(
            matches!(violation(client,5,value,protocol),SettingError::MaxFrameSize{source} if source.value()==value)
        );
    }
}

#[test]
fn explicit_connect_opt_in_and_advertisement() {
    let base = Codec::new(Role::Server);
    let extended = base.with(ExtendedConnect);
    assert!(decode(extended, &[]).unwrap().is_empty());
    for value in [0, 1, 2, u32::MAX] {
        let params = [(8, value)];
        assert!(decode(base, &params).unwrap().is_empty());
        let body = &wire(&params)[9..];
        assert!(matches!(
            base.prepare(FrameType::SETTINGS, 0, StreamId::ZERO, body),
            Err(PrepareError::Setting {
                source: SendSettingError::Unclaimed { id: SettingId(8) }
            })
        ));
        if value <= 1 {
            assert_eq!(decode(extended, &params).unwrap(), params);
            let mut data = [0; 6];
            ExtendedConnect::setting(value == 1)
                .encode(&mut data.as_mut_slice())
                .unwrap();
            assert_eq!(data, body);
            extended
                .prepare(FrameType::SETTINGS, 0, StreamId::ZERO, &data)
                .unwrap();
        } else {
            assert!(
                matches!(violation(extended,8,value,ErrorCode::PROTOCOL_ERROR),SettingError::Extension{setting} if setting.id.0==8 && setting.value==value)
            );
        }
    }
    let bytes = wire(&[(8, 1), (3, 10), (8, 0)]);
    assert!(matches!(
        extended.prepare(FrameType::SETTINGS, 0, StreamId::ZERO, &bytes[9..]),
        Err(PrepareError::Setting {
            source: SendSettingError::ConnectDisabled
        })
    ));
}

struct Four;
impl Part for Four {
    const SETTINGS: Registry = Registry::setting::<42>(|value| value == 4);
}
#[test]
fn composition_is_independent_of_claim_order() {
    fn check<P: Part>(codec: Codec<P>) {
        let entries = [(42, 4), (8, 1), (42, 4)];
        assert_eq!(decode(codec, &entries).unwrap(), entries);
    }
    let base = Codec::new(Role::Server);
    check(base.with(Four).with(()).with(ExtendedConnect));
    check(base.with((ExtendedConnect, Four)));
    assert!(
        matches!(violation(base.with(Four),42,3,ErrorCode::PROTOCOL_ERROR),SettingError::Extension{setting} if setting.value==3)
    );
}
