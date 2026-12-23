//! Runs a test again in a process of its own, for tests of what ends one.

use core::fmt;
use core::time::Duration;
use std::io;
use std::io::Read;
use std::io::Write as _;
use std::process::Child;
use std::process::Command;
use std::process::ExitStatus;
use std::process::Stdio;
use std::thread;
use std::time::Instant;

/// Set in the child alone, to what its parent asks of it.
const PART: &str = "TEATRO_RERUN_PART";

/// Before each line a child [tells](tell), which the test harness's lines
/// lack.
const TOLD: &str = "told: ";

/// How a child process ended, and what it had written by then.
#[derive(Debug)]
pub struct Ended {
    /// `None` when it was killed, as it had not ended in time.
    pub status: Option<ExitStatus>,
    /// Its standard output, the test harness's lines included.
    pub stdout: String,
    /// Its standard error.
    pub stderr: String,
}

impl Ended {
    /// Everything the process [told](tell), in order.
    #[must_use]
    pub fn told(&self) -> Vec<&str> {
        self.stdout
            .lines()
            .filter_map(|line| line.strip_prefix(TOLD))
            .collect()
    }

    /// Whether the process aborted, rather than exit or be killed.
    #[must_use]
    pub fn aborted(&self) -> bool {
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt as _;
            const SIGABRT: i32 = 6;
            self.status.and_then(|status| status.signal()) == Some(SIGABRT)
        }
        #[cfg(not(unix))]
        {
            self.status.is_some_and(|status| !status.success())
        }
    }
}

/// The part this process was [started](rerun) to play, or `None` in a process
/// that a test runner started.
#[must_use]
pub fn part() -> Option<String> {
    std::env::var(PART).ok()
}

/// Tell the parent `what`, which reaches it also when this process ends right
/// after.
///
/// # Panics
///
/// When the parent stopped listening.
pub fn tell(what: fmt::Arguments<'_>) {
    // The test harness leaves the line on which it names the test open.
    let line = format!("\n{TOLD}{what}\n");
    let mut stdout = io::stdout().lock();
    stdout
        .write_all(line.as_bytes())
        .and_then(|()| stdout.flush())
        .unwrap_or_else(|error| panic!("nobody hears {what}: {error}"));
}

/// Run the test at `path`, its `module_path!()` and name, again in a child
/// process that plays `part`, and wait until it ended. One that did not
/// `within` is killed.
///
/// # Panics
///
/// When the child cannot be started or watched, or when this process is such
/// a child itself: a test asks [`part`] first.
#[must_use]
pub fn rerun(path: &str, part: &str, within: Duration) -> Ended {
    assert_eq!(self::part(), None, "a child started a child");
    let test = path.split_once("::").map_or(path, |(_, test)| test);
    let ended = (|| {
        let mut child = Command::new(std::env::current_exe()?)
            .args(["--exact", test, "--nocapture"])
            .env(PART, part)
            .env("RUST_BACKTRACE", "0")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let (stdout, stderr) = (child.stdout.take(), child.stderr.take());
        thread::scope(|scope| {
            let stdout = scope.spawn(|| written(stdout));
            let stderr = scope.spawn(|| written(stderr));
            let status = wait(&mut child, within);
            let read = |reader: thread::ScopedJoinHandle<'_, String>| {
                reader.join().map_err(|_| io::Error::other("a reader died"))
            };
            Ok::<_, io::Error>(Ended {
                status: status?,
                stdout: read(stdout)?,
                stderr: read(stderr)?,
            })
        })
    })();
    ended.unwrap_or_else(|error| panic!("{test} did not run again: {error}"))
}

/// Everything written to `pipe` until its other end closed.
fn written(pipe: Option<impl Read>) -> String {
    let mut bytes = Vec::new();
    if let Some(mut pipe) = pipe {
        let _what_came_before_an_error = pipe.read_to_end(&mut bytes);
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

/// How `child` ended, or `None` when it had to be killed, as it had not ended
/// `within`.
fn wait(child: &mut Child, within: Duration) -> io::Result<Option<ExitStatus>> {
    let started = Instant::now();
    while started.elapsed() < within {
        if let Some(status) = child.try_wait()? {
            return Ok(Some(status));
        }
        thread::sleep(Duration::from_millis(5));
    }
    child.kill()?;
    child.wait()?;
    Ok(None)
}
