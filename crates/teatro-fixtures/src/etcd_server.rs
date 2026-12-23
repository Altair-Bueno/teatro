use core::fmt;
use core::fmt::Display;
use core::time::Duration;
use std::ffi::OsString;
use std::path::Path;
use std::path::PathBuf;

use hyper_util::rt::TokioIo;
use rstest::fixture;
use tokio::net::UnixStream;
use tokio::process::Command;
use tokio::task::JoinHandle;

use crate::forward::forward;
use crate::scratch::Logs;
use crate::scratch::Scratch;
use crate::scratch::ScratchSetup;
use crate::server::Server;

/// The name etcd gives the socket it serves clients on, in its directory.
const CLIENT_SOCKET: &str = "localhost:1";

/// The name etcd gives the socket it serves peers on, in its directory.
const PEER_SOCKET: &str = "localhost:2";

/// How to start a private etcd.
#[derive(Debug, Clone, bon::Builder)]
pub struct EtcdSetup {
    /// The environment variable naming the etcd binary; `etcd` on the
    /// `PATH` when it is not set.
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
    /// Where etcd keeps its files.
    #[builder(default)]
    pub scratch: ScratchSetup,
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
    child: Server,
    forwarder: JoinHandle<()>,
    endpoint: String,
    socket: PathBuf,
    poll_every: Duration,
    command: Command,
    dir: Scratch,
    logs: Logs,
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
        let _already_gone = self.child.start_kill();
        while matches!(self.child.try_wait(), Ok(None)) {
            std::thread::sleep(self.poll_every);
        }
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
        Self::start_with(setup, async |etcd: &Self| {
            let mut client = etcd.reach().await?;
            client.get("/", None).await?;
            Ok::<(), Box<dyn core::error::Error + Send + Sync>>(())
        })
        .await
    }

    /// Start a private etcd as `setup` says, ready once `ready` finds no
    /// error; `None` when no etcd binary is found.
    ///
    /// # Panics
    ///
    /// If etcd exits or `ready` still finds an error after
    /// `setup.ready_within`.
    pub async fn start_with<E: Display>(
        setup: EtcdSetup,
        ready: impl AsyncFn(&Self) -> Result<(), E>,
    ) -> Option<Self> {
        let Some(binary) = crate::binary(&setup.binary_variable, "etcd") else {
            eprintln!(
                "skipped: no etcd binary; install etcd or set {}",
                setup.binary_variable.display()
            );
            return None;
        };
        let (dir, socket) = place(&setup.scratch);
        for (path, contents) in &setup.files {
            std::fs::write(dir.path().join(path), contents)
                .unwrap_or_else(|error| panic!("{} was not written: {error}", path.display()));
        }
        let (port, forwarder) = forward(socket.clone()).await;
        let scheme = if setup.tls { "unixs" } else { "unix" };
        let clients = format!("{scheme}://{CLIENT_SOCKET}");
        let peers = format!("unix://{PEER_SOCKET}");
        let logs = Logs::new(&setup.scratch)
            .unwrap_or_else(|error| panic!("no directory for the log: {error}"));
        let log = logs
            .open("etcd")
            .unwrap_or_else(|error| panic!("no log for etcd: {error}"));
        let mut command = Command::new(binary);
        command
            .current_dir(dir.path())
            .arg("--name=teatro")
            .arg("--data-dir=data")
            .arg(format!("--listen-client-urls={clients}"))
            .arg(format!("--advertise-client-urls={clients}"))
            .arg(format!("--listen-peer-urls={peers}"))
            .arg(format!("--initial-advertise-peer-urls={peers}"))
            .arg(format!("--initial-cluster=teatro={peers}"))
            .arg("--unsafe-no-fsync")
            .args(&setup.flags);
        let child = Server::spawn(&mut command, log)
            .unwrap_or_else(|error| panic!("etcd did not spawn: {error}"));
        let scheme = if setup.tls { "https" } else { "http" };
        let mut etcd = Self {
            child,
            forwarder,
            endpoint: format!("{scheme}://127.0.0.1:{port}"),
            socket,
            poll_every: setup.poll_every,
            command,
            dir,
            logs,
        };
        let started = tokio::time::Instant::now();
        loop {
            if let Ok(Some(status)) = etcd.child.try_wait() {
                panic!("etcd exited while starting: {status}");
            }
            let Err(error) = ready(&etcd).await else {
                return Some(etcd);
            };
            assert!(
                started.elapsed() < setup.ready_within,
                "etcd did not answer within {:?}: {error}",
                setup.ready_within
            );
            tokio::time::sleep(setup.poll_every).await;
        }
    }

    /// Kill etcd and start it again on the data it left, behind the same
    /// endpoint, without waiting for it to answer.
    ///
    /// # Panics
    ///
    /// If etcd cannot be killed or spawned.
    pub async fn restart(&mut self) {
        self.child
            .kill()
            .await
            .unwrap_or_else(|error| panic!("etcd could not be killed: {error}"));
        let log = self
            .logs
            .open("etcd")
            .unwrap_or_else(|error| panic!("no log for etcd: {error}"));
        self.child = Server::spawn(&mut self.command, log)
            .unwrap_or_else(|error| panic!("etcd did not spawn: {error}"));
    }

    /// Where clients reach etcd over TCP, as `http://127.0.0.1:{port}`, or
    /// `https://` when it serves TLS.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// The process id of etcd; `None` once it was waited for.
    #[must_use]
    pub fn pid(&self) -> Option<u32> {
        self.child.id()
    }

    /// The directory etcd runs in, which the test may write files to.
    #[must_use]
    pub fn dir(&self) -> &Path {
        self.dir.path()
    }

    /// A plain client reaching etcd straight over its unix socket; `None`
    /// while it does not accept connections.
    pub async fn client(&self) -> Option<etcd_client::Client> {
        self.reach().await.ok()
    }

    async fn reach(
        &self,
    ) -> Result<etcd_client::Client, Box<dyn core::error::Error + Send + Sync>> {
        let socket = self.socket.clone();
        let channel = tonic::transport::Endpoint::from_static("http://etcd")
            .connect_with_connector(tower::service_fn(move |_| {
                let socket = socket.clone();
                async move { UnixStream::connect(socket).await.map(TokioIo::new) }
            }))
            .await?;
        let channel = etcd_client::Channel::Tonic(channel);
        Ok(etcd_client::Client::from_channel(channel, None).await?)
    }
}

/// A directory for etcd and the path of its client socket there, short
/// enough for the address of a unix socket: where `setup` says, or else in
/// the system's temporary directory, which `cargo clean` does not reach.
fn place(setup: &ScratchSetup) -> (Scratch, PathBuf) {
    let elsewhere = ScratchSetup {
        root: std::env::temp_dir(),
        ..setup.clone()
    };
    for setup in [setup, &elsewhere] {
        let dir = Scratch::new("etcd", setup)
            .unwrap_or_else(|error| panic!("no directory for etcd: {error}"));
        let socket = reachable(dir.path()).join(CLIENT_SOCKET);
        if socket.as_os_str().len() < 104 {
            return (dir, socket);
        }
        eprintln!(
            "the socket path {} is too long for a unix socket",
            socket.display()
        );
    }
    panic!("no directory is short enough for etcd's unix socket")
}

/// The shorter way to `dir` for this process, from the root or from where
/// it runs: a unix socket's address has little room for its path.
fn reachable(dir: &Path) -> PathBuf {
    std::env::current_dir()
        .ok()
        .and_then(|from| pathdiff::diff_paths(dir, from))
        .filter(|relative| {
            relative.as_os_str().len() < dir.as_os_str().len()
                && matches!(
                    (std::fs::canonicalize(relative), std::fs::canonicalize(dir)),
                    (Ok(there), Ok(here)) if there == here
                )
        })
        .unwrap_or_else(|| dir.to_path_buf())
}
