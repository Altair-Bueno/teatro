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

use crate::forward::forward_tcp;
use crate::nats_server::reported;
use crate::scratch::Scratch;
use crate::scratch::ScratchSetup;
use crate::server::Server;

/// How to start a private cluster of nats-servers.
#[derive(Debug, Clone, bon::Builder)]
pub struct NatsClusterSetup {
    /// The environment variable naming the nats-server binary; `nats-server`
    /// on the `PATH` when it is not set.
    #[builder(default = OsString::from("TEATRO_NATS_SERVER"))]
    pub binary_variable: OsString,
    /// How many servers the cluster has.
    #[builder(default = 3)]
    pub members: usize,
    /// How long the cluster may take to keep a stream on every server, and
    /// a restarted server to answer, before the test fails.
    #[builder(default = Duration::from_secs(30))]
    pub ready_within: Duration,
    /// How often the cluster is asked whether it is ready while it starts.
    #[builder(default = Duration::from_millis(50))]
    pub poll_every: Duration,
    /// How long a client waits before it reconnects.
    #[builder(default = Duration::from_millis(50))]
    pub reconnect_every: Duration,
    /// Where the servers keep their files.
    #[builder(default)]
    pub scratch: ScratchSetup,
}

impl Default for NatsClusterSetup {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// One server of a [`NatsCluster`], reached by clients and by the other
/// servers through ports the test holds, forwarded to wherever it listens.
struct Member {
    child: Server,
    clients: Forwarded,
    routes: Forwarded,
}

/// A port the test holds, forwarded to wherever a server listens.
struct Forwarded {
    port: u16,
    retarget: mpsc::UnboundedSender<Option<SocketAddr>>,
    forwarder: JoinHandle<()>,
}

impl Forwarded {
    async fn new() -> Self {
        let (retarget, targets) = mpsc::unbounded_channel();
        let (port, forwarder) = forward_tcp(targets).await;
        Self {
            port,
            retarget,
            forwarder,
        }
    }

    fn point(&self, target: Option<SocketAddr>) {
        let _forwarder_gone = self.retarget.send(target);
    }
}

/// A private cluster of nats-servers with `JetStream`, each keeping its data
/// in a directory of its own. Every server is reached through ports the
/// test holds, which stay the same when it is crashed and started again.
/// Killed, waited for and wiped when dropped.
pub struct NatsCluster {
    members: Vec<Member>,
    binary: PathBuf,
    setup: NatsClusterSetup,
    dir: Scratch,
}

impl fmt::Debug for NatsCluster {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsCluster")
            .field("addresses", &self.addresses())
            .field("dir", &self.dir.path())
            .finish_non_exhaustive()
    }
}

impl Drop for NatsCluster {
    fn drop(&mut self) {
        for member in &mut self.members {
            member.clients.forwarder.abort();
            member.routes.forwarder.abort();
            let _already_gone = member.child.start_kill();
        }
        for member in &mut self.members {
            while matches!(member.child.try_wait(), Ok(None)) {
                std::thread::sleep(self.setup.poll_every);
            }
        }
    }
}

/// A private cluster of three nats-servers for one test, or `None` when no
/// nats-server binary is found.
#[fixture]
pub async fn nats_cluster() -> Option<NatsCluster> {
    NatsCluster::start(NatsClusterSetup::default()).await
}

impl NatsCluster {
    /// Start a private cluster as `setup` says, ready once it keeps a
    /// stream on every server; `None` when no nats-server binary is found.
    ///
    /// # Panics
    ///
    /// If a server exits or the cluster is not ready within
    /// `setup.ready_within`.
    pub async fn start(setup: NatsClusterSetup) -> Option<Self> {
        let Some(binary) = crate::binary(&setup.binary_variable, "nats-server") else {
            eprintln!(
                "skipped: no nats-server binary; install it or set {}",
                setup.binary_variable.display()
            );
            return None;
        };
        let dir = Scratch::new("nats", &setup.scratch)
            .unwrap_or_else(|error| panic!("no directory for the cluster: {error}"));
        let mut ports = Vec::with_capacity(setup.members);
        for _ in 0..setup.members {
            ports.push((Forwarded::new().await, Forwarded::new().await));
        }
        let routes: Vec<u16> = ports.iter().map(|(_, routes)| routes.port).collect();
        let mut members = Vec::with_capacity(setup.members);
        for (index, (clients, own_routes)) in ports.into_iter().enumerate() {
            let child = launch(&binary, dir.path(), index, &clients, &own_routes, &routes);
            members.push(Member {
                child,
                clients,
                routes: own_routes,
            });
        }
        let mut cluster = Self {
            members,
            binary,
            setup,
            dir,
        };
        for index in 0..cluster.members.len() {
            cluster.listening(index).await;
        }
        cluster.ready().await;
        Some(cluster)
    }

    /// The directory the servers run in, each in a directory of its own
    /// there.
    #[must_use]
    pub fn dir(&self) -> &Path {
        self.dir.path()
    }

    /// Where clients reach each server, as `nats://127.0.0.1:{port}`.
    #[must_use]
    pub fn addresses(&self) -> Vec<String> {
        self.members
            .iter()
            .map(|member| address(member.clients.port))
            .collect()
    }

    /// A client of the cluster that reconnects every
    /// `setup.reconnect_every` while the server it uses is down.
    ///
    /// # Panics
    ///
    /// If no server accepts the client.
    pub async fn connect(&self) -> async_nats::Client {
        let addresses: Vec<async_nats::ServerAddr> = self
            .addresses()
            .iter()
            .filter_map(|address| address.parse().ok())
            .collect();
        let every = self.setup.reconnect_every;
        async_nats::ConnectOptions::new()
            .reconnect_delay_callback(move |_attempts| every)
            .connect(addresses)
            .await
            .unwrap_or_else(|error| panic!("the cluster refused a client: {error}"))
    }

    /// The process ids of the servers that run.
    pub fn pids(&self) -> impl Iterator<Item = u32> {
        self.members.iter().filter_map(|member| member.child.id())
    }

    /// Kill the server leading `stream`, and start it again on its data
    /// after `pause`, once it listens again.
    ///
    /// # Panics
    ///
    /// If no server leads `stream` within `setup.ready_within`, or the
    /// server does not start again in that time.
    pub async fn crash_leader(&mut self, stream: &str, pause: Duration) {
        let leader = self.leader(stream).await;
        let index = self
            .members
            .iter()
            .position(|member| leader == name(member))
            .unwrap_or_else(|| panic!("{leader} is not a server of the cluster"));
        let member = &mut self.members[index];
        member.clients.point(None);
        member.routes.point(None);
        member
            .child
            .kill()
            .await
            .unwrap_or_else(|error| panic!("{leader} could not be killed: {error}"));
        tokio::time::sleep(pause).await;
        let routes: Vec<u16> = self
            .members
            .iter()
            .map(|member| member.routes.port)
            .collect();
        let member = &self.members[index];
        let child = launch(
            &self.binary,
            self.dir.path(),
            index,
            &member.clients,
            &member.routes,
            &routes,
        );
        self.members[index].child = child;
        self.listening(index).await;
    }

    /// The name of the server leading `stream`.
    async fn leader(&self, stream: &str) -> String {
        let jetstream = async_nats::jetstream::new(self.connect().await);
        let started = tokio::time::Instant::now();
        loop {
            if let Ok(stream) = jetstream.get_stream(stream).await
                && let Some(cluster) = &stream.cached_info().cluster
                && let Some(leader) = &cluster.leader
            {
                return leader.clone();
            }
            assert!(
                started.elapsed() < self.setup.ready_within,
                "no server led {stream} within {:?}",
                self.setup.ready_within
            );
            tokio::time::sleep(self.setup.poll_every).await;
        }
    }

    /// Wait for server `index` to report where it listens, and point its
    /// forwarders there.
    async fn listening(&mut self, index: usize) {
        let started = tokio::time::Instant::now();
        let member = &mut self.members[index];
        let dir = self.dir.path().join(name_of(index));
        loop {
            if let Ok(Some(status)) = member.child.try_wait() {
                panic!("{} exited while starting: {status}", name_of(index));
            }
            if let Some(pid) = member.child.id()
                && let Some(clients) = reported(&dir, pid, "nats")
                && let Some(routes) = reported(&dir, pid, "cluster")
            {
                member.clients.point(Some(clients));
                member.routes.point(Some(routes));
                return;
            }
            assert!(
                started.elapsed() < self.setup.ready_within,
                "{} did not listen within {:?}",
                name_of(index),
                self.setup.ready_within
            );
            tokio::time::sleep(self.setup.poll_every).await;
        }
    }

    /// Wait until the cluster keeps a stream on every server.
    async fn ready(&self) {
        let jetstream = async_nats::jetstream::new(self.connect().await);
        let started = tokio::time::Instant::now();
        loop {
            let made = jetstream
                .create_stream(async_nats::jetstream::stream::Config {
                    name: String::from("probe"),
                    num_replicas: self.members.len(),
                    ..Default::default()
                })
                .await;
            if made.is_ok() {
                let _gone = jetstream.delete_stream("probe").await;
                return;
            }
            assert!(
                started.elapsed() < self.setup.ready_within,
                "the cluster was not ready within {:?}",
                self.setup.ready_within
            );
            tokio::time::sleep(self.setup.poll_every).await;
        }
    }
}

fn address(port: u16) -> String {
    format!("nats://127.0.0.1:{port}")
}

fn name_of(index: usize) -> String {
    format!("n{index}")
}

fn name(member: &Member) -> String {
    format!("n{}", member.routes.port)
}

/// Start server `index` in its directory under `dir`, advertising the
/// ports the test holds for it and routing to every other server's.
fn launch(
    binary: &Path,
    dir: &Path,
    index: usize,
    clients: &Forwarded,
    routes: &Forwarded,
    all_routes: &[u16],
) -> Server {
    let own = dir.join(name_of(index));
    std::fs::create_dir_all(&own)
        .unwrap_or_else(|error| panic!("no directory for {}: {error}", name_of(index)));
    let peers = all_routes
        .iter()
        .filter(|&&port| port != routes.port)
        .map(|&port| address(port))
        .collect::<Vec<_>>()
        .join(",");
    Server::spawn(
        Command::new(binary)
            .current_dir(&own)
            .args(["--addr", "127.0.0.1", "--port", "-1"])
            .args(["--name", &format!("n{}", routes.port)])
            .args(["--client_advertise", &format!("127.0.0.1:{}", clients.port)])
            .args(["--cluster_name", "teatro"])
            .args(["--cluster", "nats://127.0.0.1:-1"])
            .args(["--cluster_advertise", &format!("127.0.0.1:{}", routes.port)])
            .args(["--routes", &peers])
            .args(["--jetstream", "--store_dir", "data"])
            .args(["--ports_file_dir", "."]),
    )
    .unwrap_or_else(|error| panic!("{} did not spawn: {error}", name_of(index)))
}
