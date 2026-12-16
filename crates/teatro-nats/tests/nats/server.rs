use core::time::Duration;
use std::path::Path;
use std::path::PathBuf;
use std::process::Stdio;

use tokio::process::Child;
use tokio::process::Command;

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

pub(crate) async fn connect(address: String) -> async_nats::Client {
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
