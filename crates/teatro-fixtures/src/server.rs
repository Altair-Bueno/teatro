use std::fs::File;
use std::io;
use std::process::ExitStatus;
use std::process::Stdio;

use tokio::process::Child;
use tokio::process::Command;

/// Reads its standard input to the end, then kills the process whose id is
/// its first argument.
const WATCH: &str = r#"cat >/dev/null; kill -9 "$0""#;

/// A server process, killed by a watchdog should the process that started
/// it die before it could kill it itself, whichever way it died.
///
/// The watchdog is a shell holding the read end of a pipe whose write end
/// this process keeps: the operating system closes the write end when this
/// process dies, even when it is killed, and the shell then kills the
/// server. It is disarmed as soon as the server was waited for, so it never
/// kills a process that reused the id. It needs a unix shell, as the tasks in
/// mise.toml do, and without one `spawn` fails, so no test runs unguarded.
#[derive(Debug)]
pub(crate) struct Server {
    child: Child,
    watchdog: Child,
}

impl Server {
    /// Spawn `command` with its output written to `log`, and the watchdog
    /// on it.
    pub(crate) fn spawn(command: &mut Command, log: File) -> io::Result<Self> {
        let child = command
            .stdout(log.try_clone()?)
            .stderr(log)
            .kill_on_drop(true)
            .spawn()?;
        let pid = child
            .id()
            .ok_or_else(|| io::Error::other("the server exited at once"))?;
        let watchdog = Command::new("sh")
            .args(["-c", WATCH])
            .arg(pid.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        Ok(Self { child, watchdog })
    }

    pub(crate) fn id(&self) -> Option<u32> {
        self.child.id()
    }

    pub(crate) fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        let status = self.child.try_wait()?;
        if status.is_some() {
            self.disarm();
        }
        Ok(status)
    }

    pub(crate) fn start_kill(&mut self) -> io::Result<()> {
        self.child.start_kill()
    }

    pub(crate) async fn kill(&mut self) -> io::Result<()> {
        let killed = self.child.kill().await;
        self.disarm();
        killed
    }

    pub(crate) async fn wait(&mut self) -> io::Result<ExitStatus> {
        let status = self.child.wait().await;
        self.disarm();
        status
    }

    fn disarm(&mut self) {
        let _already_gone = self.watchdog.start_kill();
    }
}
