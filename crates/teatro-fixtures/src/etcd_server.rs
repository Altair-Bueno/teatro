use core::fmt;
use core::time::Duration;
use std::ffi::OsString;
use std::path::Path;
use std::path::PathBuf;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;

use hyper_util::rt::TokioIo;
use rstest::fixture;
use tempfile::TempDir;
use tokio::net::UnixStream;
use tokio::task::JoinHandle;

use crate::forward::forward;

/// The name etcd gives the socket it serves clients on, in its directory.
const CLIENT_SOCKET: &str = "localhost:1";

/// The name etcd gives the socket it serves peers on, in its directory.
const PEER_SOCKET: &str = "localhost:2";

/// How to start a private etcd.
#[derive(Debug, Clone, bon::Builder)]
pub struct EtcdSetup {
    /// The etcd binary; `etcd` on the `PATH` when absent.
    #[builder(default = OsString::from("TEATRO_ETCD"))]
    pub binary_variable: OsString,
    /// Flags passed to etcd after the ones that place it.
    #[builder(default)]
    pub flags: Vec<String>,
    /// Files written to etcd's directory before it starts, such as the
    /// certificates that `flags` name by their path relative to it.
    #[builder(default)]
    pub files: Vec<(PathBuf, String)>,
    /// Whether etcd serves clients over TLS, which `flags` then configure.
    #[builder(default = false)]
    pub tls: bool,
    /// How long etcd may take to answer before the test fails.
    #[builder(default = Duration::from_secs(10))]
    pub ready_within: Duration,
    /// How often etcd is asked whether it answers while it starts.
    #[builder(default = Duration::from_millis(25))]
    pub poll_every: Duration,
}

impl Default for EtcdSetup {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// A private etcd, serving clients on a unix socket in a directory of its
/// own and, through a forwarder the test holds, on [`endpoint`]. Killed,
/// waited for and wiped when dropped.
///
/// [`endpoint`]: Self::endpoint
pub struct Etcd {
    child: Child,
    forwarder: JoinHandle<()>,
    endpoint: String,
    dir: TempDir,
}

impl fmt::Debug for Etcd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Etcd")
            .field("pid", &self.child.id())
            .field("endpoint", &self.endpoint)
            .field("dir", &self.dir.path())
            .finish_non_exhaustive()
    }
}

impl Drop for Etcd {
    fn drop(&mut self) {
        self.forwarder.abort();
        let _already_gone = self.child.kill();
        let _reaped = self.child.wait();
    }
}

/// A private etcd for one test, or `None` when no etcd binary is found.
#[fixture]
pub async fn etcd() -> Option<Etcd> {
    Etcd::start(EtcdSetup::default()).await
}

impl Etcd {
    /// Start a private etcd as `setup` says, ready once a plain client
    /// reads from it; `None` when no etcd binary is found.
    ///
    /// # Panics
    ///
    /// If etcd exits or does not answer within `setup.ready_within`.
    pub async fn start(setup: EtcdSetup) -> Option<Self> {
        Self::start_with(setup, async |etcd: &Self| match etcd.client().await {
            Some(mut client) => client.get("/", None).await.is_ok(),
            None => false,
        })
        .await
    }

    /// Start a private etcd as `setup` says, ready once `ready` says so;
    /// `None` when no etcd binary is found.
    ///
    /// # Panics
    ///
    /// If etcd exits or `ready` does not hold within `setup.ready_within`.
    pub async fn start_with(setup: EtcdSetup, ready: impl AsyncFn(&Self) -> bool) -> Option<Self> {
        let Some(binary) = binary(&setup.binary_variable) else {
            eprintln!(
                "skipped: no etcd binary; install etcd or set {}",
                setup.binary_variable.display()
            );
            return None;
        };
        let dir = tempfile::Builder::new()
            .prefix("etcd")
            .tempdir()
            .unwrap_or_else(|error| panic!("no directory for etcd: {error}"));
        for (path, contents) in &setup.files {
            std::fs::write(dir.path().join(path), contents)
                .unwrap_or_else(|error| panic!("{} was not written: {error}", path.display()));
        }
        let scheme = if setup.tls { "unixs" } else { "unix" };
        let clients = format!("{scheme}://{CLIENT_SOCKET}");
        let peers = format!("unix://{PEER_SOCKET}");
        let child = Command::new(binary)
            .current_dir(dir.path())
            .arg("--name=teatro")
            .arg("--data-dir=data")
            .arg(format!("--listen-client-urls={clients}"))
            .arg(format!("--advertise-client-urls={clients}"))
            .arg(format!("--listen-peer-urls={peers}"))
            .arg(format!("--initial-advertise-peer-urls={peers}"))
            .arg(format!("--initial-cluster=teatro={peers}"))
            .arg("--log-level=error")
            .arg("--unsafe-no-fsync")
            .args(&setup.flags)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|error| panic!("etcd did not spawn: {error}"));
        let socket = dir.path().join(CLIENT_SOCKET);
        assert!(
            socket.as_os_str().len() < 104,
            "the socket path {} is too long for a unix socket",
            socket.display()
        );
        let (port, forwarder) = forward(socket).await;
        let scheme = if setup.tls { "https" } else { "http" };
        let mut etcd = Self {
            child,
            forwarder,
            endpoint: format!("{scheme}://127.0.0.1:{port}"),
            dir,
        };
        let started = tokio::time::Instant::now();
        loop {
            if let Ok(Some(status)) = etcd.child.try_wait() {
                panic!("etcd exited while starting: {status}");
            }
            if ready(&etcd).await {
                return Some(etcd);
            }
            assert!(
                started.elapsed() < setup.ready_within,
                "etcd did not answer within {:?}",
                setup.ready_within
            );
            tokio::time::sleep(setup.poll_every).await;
        }
    }

    /// Where clients reach etcd over TCP, as `http://127.0.0.1:{port}`, or
    /// `https://` when it serves TLS.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// The directory etcd runs in, which the test may write files to.
    #[must_use]
    pub fn dir(&self) -> &Path {
        self.dir.path()
    }

    /// A plain client reaching etcd straight over its unix socket; `None`
    /// while it does not accept connections.
    pub async fn client(&self) -> Option<etcd_client::Client> {
        let socket = self.dir.path().join(CLIENT_SOCKET);
        let channel = tonic::transport::Endpoint::from_static("http://etcd")
            .connect_with_connector(tower::service_fn(move |_| {
                let socket = socket.clone();
                async move { UnixStream::connect(socket).await.map(TokioIo::new) }
            }))
            .await
            .ok()?;
        etcd_client::Client::from_channel(etcd_client::Channel::Tonic(channel), None)
            .await
            .ok()
    }
}

fn binary(variable: &OsString) -> Option<PathBuf> {
    if let Some(path) = std::env::var_os(variable) {
        return Some(PathBuf::from(path));
    }
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join("etcd"))
        .find(|candidate| candidate.is_file())
}
