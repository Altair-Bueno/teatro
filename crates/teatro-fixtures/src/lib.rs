//! Private etcd and NATS servers for teatro's integration tests.
//!
//! Every test starts its own server through an [`rstest`] fixture and gets
//! a clean one: the server lives in a [`Scratch`] directory of its own,
//! listens where no other test can, and is killed, waited for and wiped
//! when the fixture's value drops. The directories are made in cargo's
//! target directory, so `cargo clean` removes those of tests that were
//! killed before they could wipe them. A watchdog process per server kills
//! it when its test dies without dropping the fixture, even when the test
//! is killed with `SIGKILL`. The logs of the servers are wiped as well, but
//! kept when a panic fails the test, which is told where. A fixture yields
//! `None` when the server's binary is not installed, so the test can skip.
//! [`Patience`] polls a condition until it holds, [`rerun()`] runs a test in a
//! process of its own, and [`channels`] holds the checks of what every
//! `Channels` must do.

#![expect(
    clippy::panic,
    clippy::print_stderr,
    reason = "fixtures fail the test loudly and say why it skips"
)]
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

extern crate alloc;

pub mod channels;
mod cluster;
mod etcd_server;
mod forward;
mod nats_server;
mod patience;
mod rerun;
mod scratch;
mod server;

pub use cluster::NatsCluster;
pub use cluster::NatsClusterSetup;
pub use cluster::nats_cluster;
pub use etcd_server::Etcd;
pub use etcd_server::EtcdSetup;
pub use etcd_server::etcd;
pub use nats_server::Nats;
pub use nats_server::NatsDetour;
pub use nats_server::NatsSetup;
pub use nats_server::nats;
pub use patience::Patience;
pub use patience::eventually;
pub use rerun::Ended;
pub use rerun::part;
pub use rerun::rerun;
pub use rerun::tell;
pub use scratch::Scratch;
pub use scratch::ScratchSetup;

/// The binary `name`, from the environment variable `variable` when it is
/// set, else from the `PATH`.
fn binary(variable: &std::ffi::OsStr, name: &str) -> Option<std::path::PathBuf> {
    if let Some(path) = std::env::var_os(variable) {
        return Some(std::path::PathBuf::from(path));
    }
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join(name))
        .find(|candidate| candidate.is_file())
}
