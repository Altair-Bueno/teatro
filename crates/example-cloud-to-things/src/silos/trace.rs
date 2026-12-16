//! Writing what a silo does to a file, to follow messages across the
//! cluster.
//!
//! Every silo writes a file of its own, with a line for each span once it
//! ends, after the spans it is part of. Both ends of a message show the same
//! `msg`, so searching the files for it tells where the message went:
//!
//! ```sh
//! sort /tmp/*.trace | grep msg=5d1f2ab0c3e49786
//! ```

use alloc::boxed::Box;
use core::error::Error;
use std::fs::OpenOptions;
use std::path::PathBuf;

use clap::Args;
use tracing_subscriber::Layer as _;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::fmt::format::FmtSpan;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

/// What a silo writes of its work, and where.
#[derive(Debug, Args)]
pub struct TraceArgs {
    /// File to append the silo's spans and events to; each silo needs one
    /// of its own. Nothing is traced by default.
    #[arg(long, env = "HVAC_TRACE")]
    trace: Option<PathBuf>,
    /// What to trace: levels by target, such as
    /// `teatro::message=debug,teatro::cluster=warn`.
    #[arg(long, default_value = "teatro=debug")]
    trace_filter: Targets,
}

impl TraceArgs {
    /// Start tracing, when asked to.
    ///
    /// # Errors
    ///
    /// When the file does not open, or something else traces the process.
    pub fn start(self) -> Result<(), Box<dyn Error>> {
        let Some(path) = self.trace else {
            return Ok(());
        };
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        let written = tracing_subscriber::fmt::layer()
            .with_writer(file)
            .with_ansi(false)
            .with_span_events(FmtSpan::CLOSE)
            .with_filter(self.trace_filter);
        tracing_subscriber::registry().with(written).try_init()?;
        Ok(())
    }
}
