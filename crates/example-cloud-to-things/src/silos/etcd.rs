//! A private etcd for the demo and the tests of the example.

use alloc::format;
use alloc::string::String;
use core::time::Duration;
use std::env;
use std::fs;
use std::io;
use std::net::TcpListener;
use std::path::Path;
use std::path::PathBuf;
use std::process::Stdio;

use tokio::process::Child;
use tokio::process::Command;
use tokio::time::sleep;
use tokio::time::timeout;

/// An etcd on free ports of this computer, killed when dropped together
/// with everything it stored.
#[derive(Debug)]
pub struct PrivateEtcd {
    server: Child,
    endpoint: String,
    data: PathBuf,
}

impl Drop for PrivateEtcd {
    fn drop(&mut self) {
        let _already_ended = self.server.start_kill();
        let _already_gone = fs::remove_dir_all(&self.data);
    }
}

fn free_url() -> io::Result<String> {
    let address = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    Ok(format!("http://{address}"))
}

impl PrivateEtcd {
    /// The etcd binary named by `TEATRO_ETCD`, or else found in `PATH`.
    #[must_use]
    pub fn binary() -> Option<PathBuf> {
        env::var_os("TEATRO_ETCD").map(PathBuf::from).or_else(|| {
            env::split_paths(&env::var_os("PATH")?)
                .map(|dir| dir.join("etcd"))
                .find(|candidate| candidate.is_file())
        })
    }

    /// Run `binary`, waiting up to `patience` for it to answer. An etcd that
    /// ends before that, such as one that lost its port to another program,
    /// is started again on other ports.
    ///
    /// # Errors
    ///
    /// When etcd cannot be run or does not answer in time.
    pub async fn start(binary: PathBuf, patience: Duration) -> io::Result<Self> {
        timeout(patience, async {
            loop {
                let mut etcd = Self::spawn(&binary)?;
                if etcd.answers().await {
                    return Ok(etcd);
                }
            }
        })
        .await?
    }

    fn spawn(binary: &Path) -> io::Result<Self> {
        let (endpoint, peers) = (free_url()?, free_url()?);
        let data = env::temp_dir().join(format!("cloud-to-things-{:x}", teatro_tokio::entropy()));
        let server = Command::new(binary)
            .arg("--name=teatro")
            .arg(format!("--data-dir={}", data.display()))
            .arg(format!("--listen-client-urls={endpoint}"))
            .arg(format!("--advertise-client-urls={endpoint}"))
            .arg(format!("--listen-peer-urls={peers}"))
            .arg(format!("--initial-advertise-peer-urls={peers}"))
            .arg(format!("--initial-cluster=teatro={peers}"))
            .arg("--log-level=error")
            .arg("--unsafe-no-fsync")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        Ok(Self {
            server,
            endpoint,
            data,
        })
    }

    /// Wait until the server answers, or `false` once it ended.
    async fn answers(&mut self) -> bool {
        while matches!(self.server.try_wait(), Ok(None)) {
            if let Ok(mut client) = etcd_client::Client::connect([&self.endpoint], None).await
                && client.get("/", None).await.is_ok()
            {
                return true;
            }
            sleep(Duration::from_millis(25)).await;
        }
        false
    }

    /// Where silos reach it.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
}
