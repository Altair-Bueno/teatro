use std::ffi::OsString;
use std::fs::File;
use std::io;
use std::path::Path;
use std::path::PathBuf;

use tempfile::TempDir;

/// Where a test keeps its files.
#[derive(Debug, Clone, bon::Builder)]
pub struct ScratchSetup {
    /// The directory every test run makes a directory of its own in:
    /// `tmp/teatro` in cargo's target directory by default, which
    /// `cargo clean` removes together with whatever a killed test left.
    #[builder(default = PathBuf::from(env!("TEATRO_FIXTURES_SCRATCH")))]
    pub root: PathBuf,
    /// The environment variable naming the test run, as nextest sets it;
    /// a test run without it is named after its process.
    #[builder(default = OsString::from("NEXTEST_RUN_ID"))]
    pub run_variable: OsString,
    /// How many characters of the run's name its directory is called by,
    /// few enough to keep the paths of unix sockets short.
    #[builder(default = 8)]
    pub run_name_len: usize,
}

impl Default for ScratchSetup {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl ScratchSetup {
    /// The directory of this test run.
    fn run(&self) -> PathBuf {
        let name = std::env::var(&self.run_variable)
            .unwrap_or_else(|_unset| std::process::id().to_string());
        self.root
            .join(name.chars().take(self.run_name_len).collect::<String>())
    }
}

/// The directory of a test run, removed when dropped unless a test still
/// keeps files in it.
#[derive(Debug)]
struct Run(PathBuf);

impl Drop for Run {
    fn drop(&mut self) {
        let _in_use = std::fs::remove_dir(&self.0);
    }
}

/// A directory of one test's own, in the directory of its test run. Wiped
/// when dropped.
#[derive(Debug)]
pub struct Scratch {
    dir: TempDir,
    _run: Run,
}

impl Scratch {
    /// Make a directory whose name starts with `prefix`, where `setup`
    /// says.
    ///
    /// # Errors
    ///
    /// If the directory cannot be made.
    pub fn new(prefix: &str, setup: &ScratchSetup) -> io::Result<Self> {
        let run = setup.run();
        loop {
            std::fs::create_dir_all(&run)?;
            match tempfile::Builder::new().prefix(prefix).tempdir_in(&run) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                made => {
                    return made.map(|dir| Self {
                        dir,
                        _run: Run(run),
                    });
                }
            }
        }
    }

    /// Where the directory is.
    #[must_use]
    pub fn path(&self) -> &Path {
        self.dir.path()
    }
}

/// The logs of a test's servers. Wiped when dropped, unless a panic drops
/// them: then the test failed, and is told where they are.
#[derive(Debug)]
pub(crate) struct Logs(Scratch);

impl Logs {
    pub(crate) fn new(setup: &ScratchSetup) -> io::Result<Self> {
        Scratch::new("logs", setup).map(Self)
    }

    /// The log of `server`, written on from where it ends.
    pub(crate) fn open(&self, server: &str) -> io::Result<File> {
        let path = self.0.path().join(format!("{server}.log"));
        File::options().create(true).append(true).open(path)
    }
}

impl Drop for Logs {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.dir.disable_cleanup(true);
            eprintln!(
                "the logs of the test's servers are in {}",
                self.0.path().display()
            );
        }
    }
}
