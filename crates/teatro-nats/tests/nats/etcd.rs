use core::time::Duration;
use std::path::PathBuf;
use std::process::Stdio;

use tokio::process::Child;
use tokio::process::Command;

use crate::server::free_port;

/// A private etcd, killed and wiped when dropped.
pub(crate) struct Etcd {
    child: Child,
    pub(crate) endpoint: String,
    data: PathBuf,
}

impl Drop for Etcd {
    fn drop(&mut self) {
        let _already_gone = self.child.start_kill();
        let _never_written = std::fs::remove_dir_all(&self.data);
    }
}

fn binary() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("TEATRO_ETCD") {
        return Some(PathBuf::from(path));
    }
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join("etcd"))
        .find(|candidate| candidate.is_file())
}

/// Start a private etcd, or `None` when no etcd binary is found. Ports
/// picked free may be taken again before etcd binds them, so one that does
/// not come up is started anew on others.
pub(crate) async fn etcd() -> Option<Etcd> {
    let Some(binary) = binary() else {
        eprintln!("skipped: no etcd binary; install etcd or set TEATRO_ETCD");
        return None;
    };
    for _ in 0..5 {
        if let Some(etcd) = start(&binary).await {
            return Some(etcd);
        }
    }
    panic!("etcd did not start");
}

async fn start(binary: &std::path::Path) -> Option<Etcd> {
    let (port, peer) = (free_port(), free_port());
    let data = std::env::temp_dir().join(format!("teatro-nats-etcd-{}-{port}", std::process::id()));
    let endpoint = format!("http://127.0.0.1:{port}");
    let peer = format!("http://127.0.0.1:{peer}");
    let child = Command::new(binary)
        .arg("--name=teatro")
        .arg(format!("--data-dir={}", data.display()))
        .arg(format!("--listen-client-urls={endpoint}"))
        .arg(format!("--advertise-client-urls={endpoint}"))
        .arg(format!("--listen-peer-urls={peer}"))
        .arg(format!("--initial-advertise-peer-urls={peer}"))
        .arg(format!("--initial-cluster=teatro={peer}"))
        .arg("--log-level=error")
        .arg("--unsafe-no-fsync")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut etcd = Etcd {
        child,
        endpoint,
        data,
    };
    for _ in 0..400 {
        if !matches!(etcd.child.try_wait(), Ok(None)) {
            return None;
        }
        if let Ok(mut client) = etcd_client::Client::connect([&etcd.endpoint], None).await
            && client.get("/", None).await.is_ok()
        {
            return Some(etcd);
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    None
}
