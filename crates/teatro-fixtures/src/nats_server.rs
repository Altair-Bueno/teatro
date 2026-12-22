use core::fmt;
use core::net::SocketAddr;
use core::time::Duration;
use std::ffi::OsString;
use std::path::Path;
use std::path::PathBuf;

use rstest::fixture;
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::forward::forward_stalling;
use crate::forward::forward_tcp;
use crate::scratch::Logs;
use crate::scratch::Scratch;
use crate::scratch::ScratchSetup;
use crate::server::Server;

/// How to start a private nats-server.
#[derive(Debug, Clone, bon::Builder)]
pub struct NatsSetup {
    /// The environment variable naming the nats-server binary; `nats-server`
    /// on the `PATH` when it is not set.
    #[builder(default = OsString::from("TEATRO_NATS_SERVER"))]
    pub binary_variable: OsString,
    /// Flags passed to nats-server after the ones that place it.
    #[builder(default)]
    pub flags: Vec<String>,
    /// How long nats-server may take to answer before the test fails.
    #[builder(default = Duration::from_secs(10))]
    pub ready_within: Duration,
    /// How often nats-server is asked whether it answers while it starts.
    #[builder(default = Duration::from_millis(25))]
    pub poll_every: Duration,
    /// How long a client waits before it reconnects.
    #[builder(default = Duration::from_millis(50))]
    pub reconnect_every: Duration,
    /// Where nats-server keeps its files.
    #[builder(default)]
    pub scratch: ScratchSetup,
}

impl Default for NatsSetup {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// A private `nats-server` with `JetStream`, keeping its data in a directory
/// of its own and reached through a port the test holds, which stays the
/// same when the server is [restarted](Self::restart). Killed, waited for
/// and wiped when dropped.
pub struct Nats {
    child: Server,
    retarget: mpsc::UnboundedSender<Option<SocketAddr>>,
    forwarder: JoinHandle<()>,
    port: u16,
    binary: PathBuf,
    setup: NatsSetup,
    dir: Scratch,
    logs: Logs,
}

impl fmt::Debug for Nats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Nats")
            .field("pid", &self.child.id())
            .field("address", &self.address())
            .field("dir", &self.dir.path())
            .finish_non_exhaustive()
    }
}

impl Drop for Nats {
    fn drop(&mut self) {
        self.forwarder.abort();
        let _already_gone = self.child.start_kill();
        while matches!(self.child.try_wait(), Ok(None)) {
            std::thread::sleep(self.setup.poll_every);
        }
    }
}

/// Another way to a private nats-server, which hangs once
/// [stalled](Self::stall): it keeps every connection open and passes
/// nothing on. Cut when dropped.
#[derive(Debug)]
pub struct NatsDetour {
    port: u16,
    stalls: mpsc::UnboundedSender<()>,
    forwarder: JoinHandle<()>,
}

impl Drop for NatsDetour {
    fn drop(&mut self) {
        self.forwarder.abort();
    }
}

impl NatsDetour {
    /// Where clients reach the server this way, as
    /// `nats://127.0.0.1:{port}`.
    #[must_use]
    pub fn address(&self) -> String {
        format!("nats://127.0.0.1:{}", self.port)
    }

    /// Make the server hang for whoever reaches it this way, for good.
    pub fn stall(&self) {
        let _forwarder_gone = self.stalls.send(());
    }
}

/// A private nats-server for one test, or `None` when no nats-server
/// binary is found.
#[fixture]
pub async fn nats() -> Option<Nats> {
    Nats::start(NatsSetup::default()).await
}

impl Nats {
    /// Start a private nats-server as `setup` says, ready once `JetStream`
    /// answers; `None` when no nats-server binary is found.
    ///
    /// # Panics
    ///
    /// If nats-server exits or does not answer within `setup.ready_within`.
    pub async fn start(setup: NatsSetup) -> Option<Self> {
        let Some(binary) = crate::binary(&setup.binary_variable, "nats-server") else {
            eprintln!(
                "skipped: no nats-server binary; install it or set {}",
                setup.binary_variable.display()
            );
            return None;
        };
        let dir = Scratch::new("nats", &setup.scratch)
            .unwrap_or_else(|error| panic!("no directory for nats-server: {error}"));
        let logs = Logs::new(&setup.scratch)
            .unwrap_or_else(|error| panic!("no directory for the log: {error}"));
        let child = launch(&binary, &setup, dir.path(), &logs);
        let (retarget, targets) = mpsc::unbounded_channel();
        let (port, forwarder) = forward_tcp(targets).await;
        let mut nats = Self {
            child,
            retarget,
            forwarder,
            port,
            binary,
            setup,
            dir,
            logs,
        };
        nats.ready().await;
        Some(nats)
    }

    /// Where clients reach the server, as `nats://127.0.0.1:{port}`.
    #[must_use]
    pub fn address(&self) -> String {
        format!("nats://127.0.0.1:{}", self.port)
    }

    /// The process id of the server; `None` once it was waited for.
    #[must_use]
    pub fn pid(&self) -> Option<u32> {
        self.child.id()
    }

    /// The directory the server keeps its data in.
    #[must_use]
    pub fn dir(&self) -> &Path {
        self.dir.path()
    }

    /// A client of the server that reconnects every
    /// `setup.reconnect_every` while the server is down.
    ///
    /// # Panics
    ///
    /// If the server does not accept the client.
    pub async fn connect(&self) -> async_nats::Client {
        let every = self.setup.reconnect_every;
        async_nats::ConnectOptions::new()
            .reconnect_delay_callback(move |_attempts| every)
            .connect(self.address())
            .await
            .unwrap_or_else(|error| panic!("nats-server refused a client: {error}"))
    }

    /// Another way to the server as it runs now, which the test can make
    /// hang while the server stays reachable at [`address`](Self::address).
    ///
    /// # Panics
    ///
    /// If the server is not running.
    pub async fn detour(&self) -> NatsDetour {
        let target = self
            .listening()
            .unwrap_or_else(|| panic!("nats-server is not running"));
        let (stalls, stalled) = mpsc::unbounded_channel();
        let (port, forwarder) = forward_stalling(target, stalled).await;
        NatsDetour {
            port,
            stalls,
            forwarder,
        }
    }

    /// Kill the server without letting it write anything more.
    ///
    /// # Panics
    ///
    /// If the server cannot be killed.
    pub async fn crash(&mut self) {
        let _forwarder_gone = self.retarget.send(None);
        self.child
            .kill()
            .await
            .unwrap_or_else(|error| panic!("nats-server could not be killed: {error}"));
    }

    /// Ask the server to stop, and wait until it did.
    ///
    /// # Panics
    ///
    /// If the server cannot be signalled or waited for.
    pub async fn stop(&mut self) {
        let _forwarder_gone = self.retarget.send(None);
        let pid = self
            .child
            .id()
            .unwrap_or_else(|| panic!("nats-server is not running"));
        let asked = Command::new("kill")
            .arg(pid.to_string())
            .status()
            .await
            .unwrap_or_else(|error| panic!("nats-server could not be signalled: {error}"));
        assert!(asked.success(), "nats-server could not be signalled");
        self.child
            .wait()
            .await
            .unwrap_or_else(|error| panic!("nats-server was not waited for: {error}"));
    }

    /// Start the server again on the data it left, behind the same
    /// address.
    ///
    /// # Panics
    ///
    /// If the server exits or does not answer within `setup.ready_within`.
    pub async fn restart(&mut self) {
        self.child = launch(&self.binary, &self.setup, self.dir.path(), &self.logs);
        self.ready().await;
    }

    /// Wait for the server to report where it listens, point the forwarder
    /// there, and wait until `JetStream` answers.
    async fn ready(&mut self) {
        let started = tokio::time::Instant::now();
        let mut pointed = false;
        loop {
            if let Ok(Some(status)) = self.child.try_wait() {
                panic!("nats-server exited while starting: {status}");
            }
            if !pointed && let Some(listening) = self.listening() {
                pointed = self.retarget.send(Some(listening)).is_ok();
            }
            let error = if pointed {
                match self.answers().await {
                    Ok(()) => return,
                    Err(error) => error,
                }
            } else {
                "it did not report where it listens".into()
            };
            assert!(
                started.elapsed() < self.setup.ready_within,
                "nats-server did not answer within {:?}: {error}",
                self.setup.ready_within
            );
            tokio::time::sleep(self.setup.poll_every).await;
        }
    }

    /// Where the running server listens for clients, from the ports file
    /// it writes once it does.
    fn listening(&self) -> Option<SocketAddr> {
        reported(self.dir.path(), self.child.id()?, "nats")
    }

    async fn answers(&self) -> Result<(), async_nats::Error> {
        let client = async_nats::connect(self.address()).await?;
        async_nats::jetstream::new(client).query_account().await?;
        Ok(())
    }
}

fn launch(binary: &Path, setup: &NatsSetup, dir: &Path, logs: &Logs) -> Server {
    let log = logs
        .open("nats-server")
        .unwrap_or_else(|error| panic!("no log for nats-server: {error}"));
    Server::spawn(
        Command::new(binary)
            .current_dir(dir)
            .args(["--addr", "127.0.0.1", "--port", "-1"])
            .args(["--jetstream", "--store_dir", "data"])
            .args(["--ports_file_dir", "."])
            .args(&setup.flags),
        log,
    )
    .unwrap_or_else(|error| panic!("nats-server did not spawn: {error}"))
}

/// Where the nats-server with id `pid`, running in `dir`, listens for
/// `kind` of connections, `nats` or `cluster`, from the ports file it
/// writes there once it does.
pub(crate) fn reported(dir: &Path, pid: u32, kind: &str) -> Option<SocketAddr> {
    let written = std::fs::read_to_string(dir.join(format!("nats-server_{pid}.ports"))).ok()?;
    let (_, rest) = written.split_once(&format!("\"{kind}\":[\"nats://"))?;
    let (address, _) = rest.split_once('"')?;
    address.parse().ok()
}
