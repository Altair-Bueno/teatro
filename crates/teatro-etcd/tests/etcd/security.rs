//! The directory reaching a private etcd that requires credentials or
//! mutual TLS.

#![cfg_attr(
    feature = "tls",
    expect(
        clippy::unwrap_used,
        reason = "certificates are made for the test or it fails"
    )
)]

use rstest::rstest;
use teatro::runtime::Postcard;
use teatro_etcd::Credentials;
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_fixtures::Etcd as EtcdServer;
use teatro_fixtures::etcd;
use teatro_silo::ClusterConfig;
use teatro_tokio::Tokio;
use tokio::runtime::Handle;

type Etcd = EtcdDirectory<Vec<u8>, u8, Postcard>;

fn config(endpoint: &str, credentials: Option<Credentials>) -> EtcdConfig {
    EtcdConfig::builder()
        .endpoints(vec![endpoint.to_owned()])
        .maybe_credentials(credentials)
        .build()
}

async fn connect(me: u8, settings: &EtcdConfig) -> Result<Etcd, teatro_etcd::Error> {
    let seed = teatro_tokio::seed();
    assert!(seed.is_ok(), "no random seed: {seed:?}");
    let Ok(seed) = seed else {
        unreachable!("asserted above")
    };
    Box::pin(EtcdDirectory::connect(
        &me,
        &Tokio::new(Handle::current()),
        Postcard,
        seed,
        &ClusterConfig::default(),
        settings,
    ))
    .await
}

/// What etcd or the TLS handshake said when connecting failed. A connect that
/// succeeded, or one that only took too long, fails the test.
async fn refusal(me: u8, settings: &EtcdConfig) -> String {
    let answer = connect(me, settings).await.map(drop);
    assert!(
        matches!(answer, Err(teatro_etcd::Error::Etcd(_))),
        "{answer:?}"
    );
    format!("{answer:?}")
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
    let said = refusal(1, &anonymous).await;
    assert!(said.contains("user name is empty"), "{said}");
    let wrong = Credentials::builder()
        .user("root")
        .password("guess")
        .build();
    let said = refusal(1, &config(server.endpoint(), Some(wrong))).await;
    assert!(said.contains("invalid user ID or password"), "{said}");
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
    use std::path::PathBuf;

    use rcgen::BasicConstraints;
    use rcgen::CertificateParams;
    use rcgen::CertifiedIssuer;
    use rcgen::IsCa;
    use rcgen::KeyPair;
    use teatro_etcd::ClientIdentity;
    use teatro_etcd::EtcdConfig;
    use teatro_etcd::EtcdTls;
    use teatro_fixtures::Etcd;
    use teatro_fixtures::EtcdSetup;

    use super::connect;
    use super::refusal;

    fn config(endpoint: &str, tls: Option<EtcdTls>) -> EtcdConfig {
        EtcdConfig::builder()
            .endpoints(vec![endpoint.to_owned()])
            .maybe_tls(tls)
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

    /// Asserts that etcd refuses the client certificate of `settings` with
    /// `alert`. Under TLS 1.3 the client may write before it has read the
    /// alert, and then hears only that the connection broke, so this asks
    /// again, up to 50 times in all. Every try must fail.
    async fn assert_alerted(me: u8, settings: &EtcdConfig, alert: &str) {
        let mut said = refusal(me, settings).await;
        for _ in 1..50 {
            if said.contains(alert) {
                break;
            }
            said = refusal(me, settings).await;
        }
        assert!(said.contains(alert), "{said}");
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
            .identity(
                ClientIdentity::builder()
                    .certificate(pki.client.0.clone())
                    .key(pki.client.1.clone())
                    .build(),
            )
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
        let settings = config(server.endpoint(), Some(anonymous));
        assert_alerted(2, &settings, "CertificateRequired").await;
        let stranger = EtcdTls::builder()
            .ca(pki.ca.clone())
            .identity(
                ClientIdentity::builder()
                    .certificate(pki.stranger.0.clone())
                    .key(pki.stranger.1.clone())
                    .build(),
            )
            .build();
        let settings = config(server.endpoint(), Some(stranger));
        assert_alerted(3, &settings, "UnknownCA").await;
        let said = refusal(4, &config(server.endpoint(), None)).await;
        assert!(said.contains("UnknownIssuer"), "{said}");
    }
}
