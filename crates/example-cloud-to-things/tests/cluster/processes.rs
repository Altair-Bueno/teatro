//! The `cloud` and `edge` binaries as separate processes, commanded through
//! their shells.

use core::time::Duration;
use std::path::PathBuf;
use std::process::Stdio;

use tokio::io::AsyncBufReadExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio::io::BufReader;
use tokio::io::Lines;
use tokio::process::Child;
use tokio::process::ChildStdin;
use tokio::process::ChildStdout;
use tokio::process::Command;
use tokio::time::timeout;

use crate::PATIENCE;
use crate::etcd::PrivateEtcd;

/// How long a command may take before it is typed again.
const PAUSE: Duration = Duration::from_millis(500);

/// A silo's process, its shell and what it prints.
struct Process {
    child: Child,
    shell: ChildStdin,
    printed: Lines<BufReader<ChildStdout>>,
}

impl Process {
    fn start(binary: &str, args: &[&str], etcd: &PrivateEtcd) -> Self {
        let mut child = Command::new(binary)
            .args(args)
            .args(["--etcd", etcd.endpoint(), "--lease-ms", "1000"])
            .args(["--margin-ms", "1000"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        Self {
            shell: child.stdin.take().unwrap(),
            printed: BufReader::new(child.stdout.take().unwrap()).lines(),
            child,
        }
    }

    fn cloud(name: &str, etcd: &PrivateEtcd) -> Self {
        Self::start(env!("CARGO_BIN_EXE_cloud"), &["--name", name], etcd)
    }

    fn edge(device: &str, files: &Files, etcd: &PrivateEtcd) -> Self {
        let args = ["--device", device, "--data", files.0.to_str().unwrap()];
        Self::start(env!("CARGO_BIN_EXE_edge"), &args, etcd)
    }

    async fn type_in(&mut self, command: &str) {
        let line = format!("{command}\n");
        self.shell.write_all(line.as_bytes()).await.unwrap();
    }

    /// Wait until the silo prints a line with `text` in it.
    async fn prints(&mut self, text: &str) {
        while !self
            .printed
            .next_line()
            .await
            .unwrap()
            .unwrap()
            .contains(text)
        {}
    }

    /// Type `command` until it prints a line with `text` in it.
    async fn answers(&mut self, command: &str, text: &str) {
        let answered = timeout(PATIENCE, async {
            loop {
                self.type_in(command).await;
                if timeout(PAUSE, self.prints(text)).await.is_ok() {
                    return;
                }
            }
        });
        assert!(answered.await.is_ok(), "`{command}` never printed `{text}`");
    }
}

/// A directory for the databases of edge silos, removed when dropped.
struct Files(PathBuf);

impl Files {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("hvac-{:x}", teatro_tokio::entropy()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        let _already_gone = std::fs::remove_dir_all(&self.0);
    }
}

/// The last command is sent until support keeps it: while the grains of the
/// killed silo are still claimed for it, one-way messages to them, such as
/// a dead letter, are reported lost.
#[tokio::test]
async fn silos_in_their_own_processes_are_commanded_from_any_of_them() {
    let Some(binary) = PrivateEtcd::binary() else {
        eprintln!("skipped: no etcd binary; install etcd or set TEATRO_ETCD");
        return;
    };
    let etcd = PrivateEtcd::start(binary, PATIENCE).await.unwrap();
    let files = Files::new();
    let mut first = Process::cloud("first", &etcd);
    let mut second = Process::cloud("second", &etcd);
    let mut one = Process::edge("1", &files, &etcd);
    let mut two = Process::edge("2", &files, &etcd);

    two.answers("switch 1 on", "done").await;
    timeout(PATIENCE, one.prints("device 1 is now On"))
        .await
        .unwrap();
    two.answers("power 1", "On").await;
    first.answers("switch 2 on", "done").await;
    first.answers("known 1", "On").await;
    one.answers("climate", "device 2: 24 C").await;

    first.child.kill().await.unwrap();
    second.answers("known 1", "On").await;
    one.answers("switch 2 off", "done").await;
    timeout(PATIENCE, two.prints("device 2 is now Off"))
        .await
        .unwrap();

    one.type_in("quit").await;
    let ended = timeout(PATIENCE, one.child.wait()).await.unwrap();
    assert!(ended.unwrap().success());
    let kept = timeout(PATIENCE, async {
        loop {
            second.type_in("switch 1 off").await;
            second.type_in("lost").await;
            let told = second.prints("device 1 did not receive Off");
            if timeout(PAUSE, told).await.is_ok() {
                return;
            }
        }
    });
    assert!(kept.await.is_ok(), "support never kept the lost command");
}
