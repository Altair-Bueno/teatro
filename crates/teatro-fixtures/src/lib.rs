//! Private etcd and NATS servers for teatro's integration tests.
//!
//! Every test starts its own server through an [`rstest`] fixture and gets
//! a clean one: the server lives in a temporary directory of its own,
//! listens where no other test can, and is killed, waited for and wiped
//! when the fixture's value drops. A fixture yields `None` when the
//! server's binary is not installed, so the test can skip.

#![expect(
    clippy::panic,
    clippy::print_stderr,
    reason = "fixtures fail the test loudly and say why it skips"
)]
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

mod etcd_server;
mod forward;

pub use etcd_server::Etcd;
pub use etcd_server::EtcdSetup;
pub use etcd_server::etcd;
