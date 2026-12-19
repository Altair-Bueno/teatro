use core::time::Duration;
use std::path::Path;
use std::path::PathBuf;
use std::process::Stdio;

use tokio::io::copy_bidirectional;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::process::Child;
use tokio::process::Command;
use tokio::task::JoinHandle;
use tokio::task::JoinSet;

/// A private nats-server, stopped and wiped when dropped.
pub(crate) struct Server {
    binary: PathBuf,
    child: Child,
    port: u16,
    data: PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _already_gone = self.child.start_kill();
        let _never_written = std::fs::remove_dir_all(&self.data);
    }
}

impl Server {
    pub(crate) async fn connect(&self) -> async_nats::Client {
        connect(self.address()).await
    }

    pub(crate) fn address(&self) -> String {
        address(self.port)
    }

    /// Kill the server without letting it write anything more.
    pub(crate) async fn crash(&mut self) {
        self.child.kill().await.unwrap();
    }

    /// Ask the server to stop, and wait until it did.
    pub(crate) async fn stop(&mut self) {
        let pid = self.child.id().unwrap().to_string();
        let asked = Command::new("kill").arg(pid).status().await.unwrap();
        assert!(asked.success(), "nats-server could not be signalled");
        self.child.wait().await.unwrap();
    }

    /// Start the server again, on the data it left.
    pub(crate) async fn restart(&mut self) {
        self.child = launch(&self.binary, self.port, &self.data);
        assert!(answers(&mut self.child, self.port).await, "did not restart");
    }
}

pub(crate) async fn connect(address: impl async_nats::ToServerAddrs) -> async_nats::Client {
    async_nats::ConnectOptions::new()
        .reconnect_delay_callback(|_attempts| Duration::from_millis(50))
        .connect(address)
        .await
        .unwrap()
}

fn address(port: u16) -> String {
    format!("nats://127.0.0.1:{port}")
}

fn binary() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("TEATRO_NATS_SERVER") {
        return Some(PathBuf::from(path));
    }
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join("nats-server"))
        .find(|candidate| candidate.is_file())
}

fn launch(binary: &Path, port: u16, data: &Path) -> Child {
    Command::new(binary)
        .args(["--addr", "127.0.0.1", "--port", &port.to_string()])
        .arg("--jetstream")
        .arg("--store_dir")
        .arg(data)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

async fn answers(child: &mut Child, port: u16) -> bool {
    for _ in 0..400 {
        if !matches!(child.try_wait(), Ok(None)) {
            return false;
        }
        if let Ok(nats) = async_nats::connect(address(port)).await
            && async_nats::jetstream::new(nats)
                .query_account()
                .await
                .is_ok()
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    false
}

pub(crate) fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.local_addr().unwrap().port()
}

/// Start a private server, or `None` when no nats-server binary is found.
/// A port picked free may be taken again before the server binds it, so one
/// that does not come up is started anew on another.
pub(crate) async fn server() -> Option<Server> {
    let Some(binary) = binary() else {
        eprintln!("skipped: no nats-server binary; install it or set TEATRO_NATS_SERVER");
        return None;
    };
    for _ in 0..5 {
        let port = free_port();
        let data = std::env::temp_dir().join(format!("teatro-nats-{}-{port}", std::process::id()));
        let mut child = launch(&binary, port, &data);
        let up = answers(&mut child, port).await;
        let server = Server {
            binary: binary.clone(),
            child,
            port,
            data,
        };
        if up {
            return Some(server);
        }
    }
    panic!("nats-server did not start");
}

/// A way to the server at `address` that ends when the task is aborted.
pub(crate) async fn proxy(address: &str) -> (String, JoinHandle<()>) {
    let target = address.trim_start_matches("nats://").to_owned();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = format!("nats://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let mut carried = JoinSet::new();
        while let Ok((mut inbound, _)) = listener.accept().await {
            let target = target.clone();
            carried.spawn(async move {
                if let Ok(mut outbound) = TcpStream::connect(target).await {
                    let _copied = copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    });
    (address, task)
}

/// A private cluster of three nats-servers.
pub(crate) struct Trio {
    binary: PathBuf,
    members: Vec<Member>,
}

struct Member {
    child: Child,
    port: u16,
    route: u16,
    data: PathBuf,
}

impl Drop for Trio {
    fn drop(&mut self) {
        for member in &mut self.members {
            let _already_gone = member.child.start_kill();
            let _never_written = std::fs::remove_dir_all(&member.data);
        }
    }
}

fn name(port: u16) -> String {
    format!("n{port}")
}

fn launch_member(binary: &Path, port: u16, route: u16, routes: &str, data: &Path) -> Child {
    Command::new(binary)
        .args(["--addr", "127.0.0.1", "--port", &port.to_string()])
        .args(["--name", &name(port), "--cluster_name", "teatro"])
        .arg("--cluster")
        .arg(address(route))
        .args(["--routes", routes])
        .arg("--jetstream")
        .arg("--store_dir")
        .arg(data)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

impl Trio {
    fn routes(members: &[(u16, u16)]) -> String {
        members
            .iter()
            .map(|(_, route)| address(*route))
            .collect::<Vec<_>>()
            .join(",")
    }

    pub(crate) async fn connect(&self) -> async_nats::Client {
        let addresses: Vec<async_nats::ServerAddr> = self
            .members
            .iter()
            .map(|member| address(member.port).parse().unwrap())
            .collect();
        connect(addresses).await
    }

    /// Kill the server leading `stream` and start it again after `pause`.
    pub(crate) async fn crash_leader(&mut self, stream: &str, pause: Duration) {
        let Some(leader) = self.leader(stream).await else {
            return;
        };
        let routes = self
            .members
            .iter()
            .map(|member| (member.port, member.route))
            .collect::<Vec<_>>();
        let member = self
            .members
            .iter_mut()
            .find(|member| name(member.port) == leader)
            .unwrap();
        member.child.kill().await.unwrap();
        tokio::time::sleep(pause).await;
        member.child = launch_member(
            &self.binary,
            member.port,
            member.route,
            &Self::routes(&routes),
            &member.data,
        );
    }

    /// The name of the server leading `stream`, once there is one.
    async fn leader(&self, stream: &str) -> Option<String> {
        let jetstream = async_nats::jetstream::new(self.connect().await);
        for _ in 0..100 {
            if let Ok(stream) = jetstream.get_stream(stream).await
                && let Some(cluster) = &stream.cached_info().cluster
                && let Some(leader) = &cluster.leader
            {
                return Some(leader.clone());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        None
    }

    /// Whether the cluster can keep a stream on every server, waiting for
    /// its servers to listen.
    async fn ready(&self) -> bool {
        let addresses: Vec<async_nats::ServerAddr> = self
            .members
            .iter()
            .map(|member| address(member.port).parse().unwrap())
            .collect();
        let nats = async_nats::ConnectOptions::new()
            .retry_on_initial_connect()
            .reconnect_delay_callback(|_attempts| Duration::from_millis(50))
            .connect(addresses)
            .await
            .unwrap();
        let jetstream = async_nats::jetstream::new(nats);
        for _ in 0..300 {
            let made = jetstream
                .create_stream(async_nats::jetstream::stream::Config {
                    name: "probe".to_owned(),
                    num_replicas: 3,
                    ..Default::default()
                })
                .await;
            if made.is_ok() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        false
    }
}

/// Start a private cluster, or `None` when no nats-server binary is found.
pub(crate) async fn trio() -> Option<Trio> {
    let Some(binary) = binary() else {
        eprintln!("skipped: no nats-server binary; install it or set TEATRO_NATS_SERVER");
        return None;
    };
    for _ in 0..5 {
        let ports: Vec<(u16, u16)> = (0..3).map(|_| (free_port(), free_port())).collect();
        let routes = Trio::routes(&ports);
        let members = ports
            .iter()
            .map(|&(port, route)| {
                let data =
                    std::env::temp_dir().join(format!("teatro-nats-{}-{port}", std::process::id()));
                Member {
                    child: launch_member(&binary, port, route, &routes, &data),
                    port,
                    route,
                    data,
                }
            })
            .collect();
        let trio = Trio {
            binary: binary.clone(),
            members,
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        if trio.ready().await {
            return Some(trio);
        }
    }
    panic!("the cluster did not start");
}
