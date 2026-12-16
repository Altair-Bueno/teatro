//! The directory reaching a private etcd that requires credentials or
//! mutual TLS.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    clippy::print_stderr,
    reason = "test fixtures fail loudly and say why they skip"
)]

use core::time::Duration;
use std::path::Path;
use std::path::PathBuf;
use std::process::Stdio;

use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro_etcd::Credentials;
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_silo::ClusterConfig;
use tokio::process::Child;
use tokio::process::Command;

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

/// A private etcd on free local ports, killed when dropped.
struct Server {
    child: Child,
    endpoint: String,
    data: PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _killed = self.child.start_kill();
        let _removed = std::fs::remove_dir_all(&self.data);
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn etcd_binary() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("TEATRO_ETCD") {
        return Some(PathBuf::from(path));
    }
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join("etcd"))
        .find(|candidate| candidate.is_file())
}

/// Start a private etcd with `extra` flags whose client URL uses
/// `scheme`, waiting until `ready` reaches it; `None` when no etcd binary
/// is found.
async fn server<F, R>(scheme: &str, extra: &[String], ready: F) -> Option<Server>
where
    F: Fn(String) -> R,
    R: Future<Output = bool>,
{
    let Some(binary) = etcd_binary() else {
        eprintln!("skipped: no etcd binary; install etcd or set TEATRO_ETCD");
        return None;
    };
    for _ in 0..5 {
        if let Some(server) = start(&binary, scheme, extra, &ready).await {
            return Some(server);
        }
    }
    panic!("etcd did not start");
}

async fn start<F, R>(binary: &Path, scheme: &str, extra: &[String], ready: &F) -> Option<Server>
where
    F: Fn(String) -> R,
    R: Future<Output = bool>,
{
    let (client, peer) = (free_port(), free_port());
    let data = std::env::temp_dir().join(format!(
        "teatro-etcd-security-{}-{client}",
        std::process::id()
    ));
    let client_url = format!("{scheme}://127.0.0.1:{client}");
    let peer_url = format!("http://127.0.0.1:{peer}");
    let child = Command::new(binary)
        .arg("--name=teatro")
        .arg(format!("--data-dir={}", data.display()))
        .arg(format!("--listen-client-urls={client_url}"))
        .arg(format!("--advertise-client-urls={client_url}"))
        .arg(format!("--listen-peer-urls={peer_url}"))
        .arg(format!("--initial-advertise-peer-urls={peer_url}"))
        .arg(format!("--initial-cluster=teatro={peer_url}"))
        .arg("--log-level=error")
        .arg("--unsafe-no-fsync")
        .args(extra)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut server = Server {
        child,
        endpoint: client_url,
        data,
    };
    for _ in 0..400 {
        if !matches!(server.child.try_wait(), Ok(None)) {
            return None;
        }
        if ready(server.endpoint.clone()).await {
            return Some(server);
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    None
}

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
        Postcard,
        teatro_tokio::entropy,
        &ClusterConfig::default(),
        settings,
    ))
    .await
}

async fn plain_ready(endpoint: String) -> bool {
    match etcd_client::Client::connect([endpoint], None).await {
        Ok(mut client) => client.get("/", None).await.is_ok(),
        Err(_) => false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directories_authenticate_with_credentials() {
    let Some(server) = server("http", &[], plain_ready).await else {
        return;
    };
    let mut admin = etcd_client::Client::connect([&server.endpoint], None)
        .await
        .unwrap();
    admin.user_add("root", "secret", None).await.unwrap();
    admin.user_grant_role("root", "root").await.unwrap();
    admin.auth_enable().await.unwrap();
    let anonymous = config(&server.endpoint, None);
    assert!(connect(1, &anonymous).await.is_err());
    let wrong = Credentials::builder()
        .user("root")
        .password("guess")
        .build();
    assert!(
        connect(1, &config(&server.endpoint, Some(wrong)))
            .await
            .is_err()
    );
    let root = Credentials::builder()
        .user("root")
        .password("secret")
        .build();
    let directory = connect(1, &config(&server.endpoint, Some(root)))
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

    use super::connect;
    use super::server;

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

    fn write(dir: &std::path::Path, name: &str, pem: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, pem).unwrap();
        path
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn directories_reach_etcd_over_mutual_tls() {
        let pki = pki();
        let dir = std::env::temp_dir().join(format!(
            "teatro-etcd-pki-{}-{}",
            std::process::id(),
            super::free_port()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let ca = write(&dir, "ca.pem", &pki.ca);
        let cert = write(&dir, "server.pem", &pki.server.0);
        let key = write(&dir, "server-key.pem", &pki.server.1);
        let flags = [
            format!("--cert-file={}", cert.display()),
            format!("--key-file={}", key.display()),
            format!("--trusted-ca-file={}", ca.display()),
            String::from("--client-cert-auth"),
        ];
        let trusted = EtcdTls::builder()
            .ca(pki.ca.clone())
            .certificate(pki.client.0.clone())
            .key(pki.client.1.clone())
            .build();
        let ready = |endpoint: String| {
            let trusted = trusted.clone();
            async move {
                let settings = config(&endpoint, Some(trusted));
                match connect(9, &settings).await {
                    Ok(probe) => probe.revoke().await.is_ok(),
                    Err(_) => false,
                }
            }
        };
        let Some(server) = Box::pin(server("https", &flags, ready)).await else {
            return;
        };
        let directory = connect(1, &config(&server.endpoint, Some(trusted)))
            .await
            .unwrap();
        directory.revoke().await.unwrap();
        let anonymous = EtcdTls::builder().ca(pki.ca.clone()).build();
        assert!(
            connect(2, &config(&server.endpoint, Some(anonymous)))
                .await
                .is_err()
        );
        let stranger = EtcdTls::builder()
            .ca(pki.ca.clone())
            .certificate(pki.stranger.0.clone())
            .key(pki.stranger.1.clone())
            .build();
        assert!(
            connect(3, &config(&server.endpoint, Some(stranger)))
                .await
                .is_err()
        );
        assert!(connect(4, &config(&server.endpoint, None)).await.is_err());
        let _removed = std::fs::remove_dir_all(&dir);
    }
}
