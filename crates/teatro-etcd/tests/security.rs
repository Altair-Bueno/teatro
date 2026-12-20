//! The directory reaching a private etcd that requires credentials or
//! mutual TLS.

#![cfg_attr(
    feature = "tls",
    expect(
        clippy::unwrap_used,
        reason = "certificates are made for the test or it fails"
    )
)]

use core::time::Duration;

use rstest::rstest;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro_etcd::Credentials;
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_fixtures::Etcd as EtcdServer;
use teatro_fixtures::etcd;
use teatro_silo::ClusterConfig;
use teatro_tokio::Tokio;
use tokio::runtime::Handle;

#[derive(Debug, Clone, Copy, Default)]
struct Postcard;

impl Codec for Postcard {
    type Error = postcard::Error;
}

impl<T: Serialize + ?Sized> Encode<T> for Postcard {
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, postcard::Error> {
        postcard::to_slice(value, buf).map(|written| written.len())
    }
}

impl<T: DeserializeOwned> Decode<T> for Postcard {
    fn decode(&self, bytes: &[u8]) -> Result<T, postcard::Error> {
        postcard::from_bytes(bytes)
    }
}

type Etcd = EtcdDirectory<Vec<u8>, u8, Postcard>;

fn config(endpoint: &str, credentials: Option<Credentials>) -> EtcdConfig {
    EtcdConfig::builder()
        .endpoints(vec![endpoint.to_owned()])
        .maybe_credentials(credentials)
        .request_timeout(Duration::from_millis(500))
        .connect_timeout(Duration::from_millis(500))
        .build()
}

async fn connect(me: u8, settings: &EtcdConfig) -> Result<Etcd, teatro_etcd::Error> {
    Box::pin(EtcdDirectory::connect(
        &me,
        &Tokio::new(Handle::current()),
        Postcard,
        teatro_tokio::entropy,
        &ClusterConfig::default(),
        settings,
    ))
    .await
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directories_authenticate_with_credentials(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some(server) = etcd else {
        return;
    };
    let mut admin = etcd_client::Client::connect([server.endpoint()], None)
        .await
        .unwrap();
    admin.user_add("root", "secret", None).await.unwrap();
    admin.user_grant_role("root", "root").await.unwrap();
    admin.auth_enable().await.unwrap();
    let anonymous = config(server.endpoint(), None);
    assert!(connect(1, &anonymous).await.is_err());
    let wrong = Credentials::builder()
        .user("root")
        .password("guess")
        .build();
    assert!(
        connect(1, &config(server.endpoint(), Some(wrong)))
            .await
            .is_err()
    );
    let root = Credentials::builder()
        .user("root")
        .password("secret")
        .build();
    let directory = connect(1, &config(server.endpoint(), Some(root)))
        .await
        .unwrap();
    directory.revoke().await.unwrap();
}

#[cfg(feature = "tls")]
mod tls {
    use core::time::Duration;
    use std::path::PathBuf;

    use rcgen::BasicConstraints;
    use rcgen::CertificateParams;
    use rcgen::CertifiedIssuer;
    use rcgen::IsCa;
    use rcgen::KeyPair;
    use teatro_etcd::EtcdConfig;
    use teatro_etcd::EtcdTls;
    use teatro_fixtures::Etcd;
    use teatro_fixtures::EtcdSetup;

    use super::connect;

    fn config(endpoint: &str, tls: Option<EtcdTls>) -> EtcdConfig {
        EtcdConfig::builder()
            .endpoints(vec![endpoint.to_owned()])
            .maybe_tls(tls)
            .request_timeout(Duration::from_millis(500))
            .connect_timeout(Duration::from_millis(500))
            .build()
    }

    struct Pki {
        ca: String,
        server: (String, String),
        client: (String, String),
        stranger: (String, String),
    }

    fn pki() -> Pki {
        let mut authority = CertificateParams::new(Vec::<String>::new()).unwrap();
        authority.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = CertifiedIssuer::self_signed(authority, KeyPair::generate().unwrap()).unwrap();
        let leaf = |names: &[&str]| {
            let key = KeyPair::generate().unwrap();
            let names: Vec<String> = names.iter().map(|&name| name.to_owned()).collect();
            let certificate = CertificateParams::new(names)
                .unwrap()
                .signed_by(&key, &ca)
                .unwrap();
            (certificate.pem(), key.serialize_pem())
        };
        let mut other = CertificateParams::new(Vec::<String>::new()).unwrap();
        other.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let other = CertifiedIssuer::self_signed(other, KeyPair::generate().unwrap()).unwrap();
        let stranger_key = KeyPair::generate().unwrap();
        let stranger = CertificateParams::new(vec![String::from("stranger")])
            .unwrap()
            .signed_by(&stranger_key, &other)
            .unwrap();
        Pki {
            ca: ca.pem(),
            server: leaf(&["127.0.0.1", "localhost"]),
            client: leaf(&["silo"]),
            stranger: (stranger.pem(), stranger_key.serialize_pem()),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn directories_reach_etcd_over_mutual_tls() {
        let pki = pki();
        let setup = EtcdSetup::builder()
            .tls(true)
            .files(vec![
                (PathBuf::from("ca.pem"), pki.ca.clone()),
                (PathBuf::from("server.pem"), pki.server.0.clone()),
                (PathBuf::from("server-key.pem"), pki.server.1.clone()),
            ])
            .flags(vec![
                String::from("--cert-file=server.pem"),
                String::from("--key-file=server-key.pem"),
                String::from("--trusted-ca-file=ca.pem"),
                String::from("--client-cert-auth"),
            ])
            .build();
        let trusted = EtcdTls::builder()
            .ca(pki.ca.clone())
            .certificate(pki.client.0.clone())
            .key(pki.client.1.clone())
            .build();
        let ready = async |etcd: &Etcd| {
            let settings = config(etcd.endpoint(), Some(trusted.clone()));
            match connect(9, &settings).await {
                Ok(probe) => probe.revoke().await.is_ok(),
                Err(_) => false,
            }
        };
        let Some(server) = Box::pin(Etcd::start_with(setup, ready)).await else {
            return;
        };
        let directory = connect(1, &config(server.endpoint(), Some(trusted)))
            .await
            .unwrap();
        directory.revoke().await.unwrap();
        let anonymous = EtcdTls::builder().ca(pki.ca.clone()).build();
        assert!(
            connect(2, &config(server.endpoint(), Some(anonymous)))
                .await
                .is_err()
        );
        let stranger = EtcdTls::builder()
            .ca(pki.ca.clone())
            .certificate(pki.stranger.0.clone())
            .key(pki.stranger.1.clone())
            .build();
        assert!(
            connect(3, &config(server.endpoint(), Some(stranger)))
                .await
                .is_err()
        );
        assert!(connect(4, &config(server.endpoint(), None)).await.is_err());
    }
}
