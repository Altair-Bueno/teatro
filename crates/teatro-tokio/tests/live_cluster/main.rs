//! The conformance scenarios between silos and on an executor out of room,
//! on a tokio runtime.

extern crate alloc;

#[path = "../harness/live.rs"]
mod harness;

mod conformance {
    use crate::harness::Harness;

    teatro_conformance::conformance_tests!(Harness, cluster);

    teatro_conformance::conformance_tests!(Harness, room);
}
