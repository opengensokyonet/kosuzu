//! TLS 1.3 endpoints for HTTP/2 over either a memory pipe or a socket.
//! The test-only Ed25519 keys use repeated-byte seeds 1 (CA), 2 (server)
//! and 3 (client). The leaves are restricted to their respective roles.

use bytes::Bytes;
use kasen_handshake::{
    alert::AlertDescription,
    cipher_suite::CipherSuite,
    client::{
        ServerTarget,
        handshake::{ClientHandshakeConfiguration, TicketReception},
        offering::PreferenceOffering,
        ticket::TakeOnceTicketMap,
    },
    client_auth::{ClientAuthError, ClientIdentity, ServerClientAuth},
    clock::SystemClock,
    extension::alpn::{ProtocolName, ProtocolNameList},
    message::new_session_ticket::TicketLifetime,
    server::{
        choice::{GroupPreference, PreferenceTable},
        handshake::ServerHandshakeConfiguration,
        identity::CertifiedKey,
        layers::PassThroughLayers,
        targets::SniTargets,
        ticket::ZeroRttOnceTicketTable,
    },
    verify::{
        AnchorStore, NoRevocationCheck, NoTransparencyCheck, SpkiDistrustList, SubjectPublicKey,
        WebPkiVerifier,
    },
};
use kasen_record::{
    AlertLevel, ClientAuthOptions, ClientRecordOptions, HandshakeIoError, ServerRecordOptions,
    StreamError, TlsError, TlsStream, accept_with_client_auth, connect_with_client_identity,
};
use nitori_call::Receiver;
use nitori_crypto::NamedGroup;
use nitori_crypto_aws_lc::{AwsLcBackend, Ed25519SigningKey};
use nitori_io::prelude::*;
use nitori_sync::MutexSynchronization;
use std::{fmt::Debug, hash::RandomState, pin::Pin, time::Duration};

pub(super) const CA_PEM: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/https2/certs/ca.pem");
const SERVER_CERT: &[u8] = include_bytes!("certs/server.der");
const CLIENT_CERT: &[u8] = include_bytes!("certs/client.der");
const HOST: &str = "localhost";
const H2: &[u8] = b"h2";
const SUITE: CipherSuite = CipherSuite::TLS_AES_128_GCM_SHA256;

#[derive(Clone, Copy, Debug)]
pub(super) enum Auth {
    Server,
    Mutual,
}

type ClientTickets = TakeOnceTicketMap<SystemClock, MutexSynchronization, RandomState>;
type ServerTickets =
    ZeroRttOnceTicketTable<(), AwsLcBackend, SystemClock, MutexSynchronization, RandomState>;
pub(super) type Client<I> =
    TlsStream<I, AwsLcBackend, TicketReception<AwsLcBackend, ClientTickets, SystemClock>>;
pub(super) type Server<I> = TlsStream<I, AwsLcBackend>;

fn h2() -> ProtocolName<Bytes> {
    ProtocolName::new(Bytes::from_static(H2)).unwrap()
}

fn identity(cert: &'static [u8], key: &[u8]) -> CertifiedKey<Ed25519SigningKey> {
    let key = Ed25519SigningKey::from_pkcs8(key).unwrap();
    CertifiedKey::new(vec![Bytes::from_static(cert)], key).unwrap()
}

pub(super) async fn connect<I>(io: I, auth: Auth) -> Client<I>
where
    I: Receiver + Unpin,
    I::Family: Read<Metadata = ()> + Write<(), Report = ()> + Flush,
    StreamError<I>: Debug,
{
    let config = ClientHandshakeConfiguration {
        backend: AwsLcBackend,
        offering: PreferenceOffering::<MutexSynchronization, RandomState>::new(
            vec![SUITE],
            vec![NamedGroup::X25519],
            vec![NamedGroup::X25519],
        )
        .unwrap(),
        tickets: ClientTickets::new(SystemClock, Duration::ZERO, 0),
        verifier: WebPkiVerifier::new(
            AwsLcBackend,
            AnchorStore::<MutexSynchronization>::from_pem(include_bytes!("certs/ca.pem")).unwrap(),
            SpkiDistrustList::<MutexSynchronization>::default(),
            NoRevocationCheck,
            NoTransparencyCheck,
            SystemClock,
        ),
        clock: SystemClock,
        key_log: (),
        protocol_configuration: (),
        target: ServerTarget::from_host_name(HOST).unwrap(),
        application_protocols: Some(ProtocolNameList::new(vec![h2()]).unwrap()),
        settings: Default::default(),
    };
    assert!(!config.settings.early_data);
    let options = ClientRecordOptions::default();
    let stream = match auth {
        Auth::Server => kasen_record::connect(io, config, options).await.unwrap(),
        Auth::Mutual => {
            let client =
                ClientIdentity::new(identity(CLIENT_CERT, include_bytes!("certs/client.pk8")));
            connect_with_client_identity(io, config, options.with_client_identity(client))
                .await
                .unwrap()
        }
    };
    assert_eq!(stream.alpn(), Some(H2));
    assert!(!stream.resumed());
    assert!(!stream.early_data_accepted());
    assert_eq!(stream.cipher_suite(), SUITE);
    assert_eq!(
        stream.peer_certificates(),
        [Bytes::from_static(SERVER_CERT)]
    );
    stream
}

type ServerConfig = ServerHandshakeConfiguration<
    AwsLcBackend,
    PreferenceTable,
    ServerTickets,
    PassThroughLayers,
    SniTargets<()>,
    CertifiedKey<Ed25519SigningKey>,
    SystemClock,
    (),
    (),
    (),
>;

fn server_config() -> ServerConfig {
    let mut targets = SniTargets::new();
    targets.insert(HOST, (), vec![h2()]);
    ServerHandshakeConfiguration {
        backend: AwsLcBackend,
        choice: PreferenceTable::new(
            vec![SUITE],
            vec![NamedGroup::X25519],
            GroupPreference::TableOrder,
        ),
        tickets: ServerTickets::new(
            AwsLcBackend,
            SystemClock,
            0,
            TicketLifetime::new(0).unwrap(),
            false,
            0,
        ),
        layers: PassThroughLayers,
        targets,
        identity: identity(SERVER_CERT, include_bytes!("certs/server.pk8")),
        clock: SystemClock,
        key_log: (),
        ticket_issue_failures: (),
        protocol_configuration: (),
        settings: Default::default(),
    }
}

fn require_client() -> ClientAuthOptions {
    // Pin the exact clientAuth leaf and its SPKI. Kasen verifies possession
    // of the corresponding private key in CertificateVerify.
    let key = SubjectPublicKey::from_spki(include_bytes!("certs/client.spki")).unwrap();
    let auth = ServerClientAuth::required(move |chain| {
        if chain != [Bytes::from_static(CLIENT_CERT)] {
            return Err(AlertDescription::BAD_CERTIFICATE);
        }
        Ok(key.clone())
    });
    ServerRecordOptions::default().with_client_auth(auth)
}

pub(super) async fn accept<I>(io: I, auth: Auth) -> Server<I>
where
    I: Receiver + Unpin,
    I::Family: Read<Metadata = ()> + Write<(), Report = ()> + Flush,
    StreamError<I>: Debug,
{
    let stream = match auth {
        Auth::Server => {
            let stream = kasen_record::accept(io, server_config(), ServerRecordOptions::default())
                .await
                .unwrap();
            assert!(stream.peer_certificates().is_empty());
            stream
        }
        Auth::Mutual => {
            let stream = accept_with_client_auth(io, server_config(), require_client())
                .await
                .unwrap();
            assert_eq!(
                stream.peer_certificates(),
                [Bytes::from_static(CLIENT_CERT)]
            );
            stream
        }
    };
    assert_eq!(stream.alpn(), Some(H2));
    assert!(!stream.resumed());
    assert!(!stream.early_data_accepted());
    assert_eq!(stream.cipher_suite(), SUITE);
    stream
}

#[test]
fn mutual_tls_rejects_missing_client_certificate() {
    let (a, b) = super::pair(7);
    let client = async {
        // TLS 1.3 lets the client finish locally before it sees the rejection.
        let mut stream = connect(a, Auth::Server).await;
        let mut data = Vec::new();
        let error = Pin::new(&mut stream).read(&mut data).await.unwrap_err();
        assert!(
            matches!(
                error,
                TlsError::PeerAlert {
                    level: AlertLevel::Fatal,
                    description: AlertDescription::CERTIFICATE_REQUIRED,
                }
            ),
            "{error:?}"
        );
        assert!(data.is_empty());
    };
    let server = async {
        let result = accept_with_client_auth(b, server_config(), require_client()).await;
        let Err(error) = result else {
            panic!("server accepted an anonymous client")
        };
        assert!(
            matches!(
                error.transport(),
                Some(HandshakeIoError::ClientAuth {
                    source: ClientAuthError::Required
                })
            ),
            "{error:?}"
        );
    };
    super::run(super::join(client, server));
}
