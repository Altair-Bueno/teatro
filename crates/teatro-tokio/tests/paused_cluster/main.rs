//! The conformance scenarios between silos and on an executor out of room,
//! on a tokio runtime with a paused clock.

extern crate alloc;

#[path = "../harness/paused.rs"]
mod harness;

mod conformance_paused {
    use crate::harness::Harness;

    teatro_conformance::conformance_tests!(Harness, cluster);

    teatro_conformance::conformance_tests!(Harness, room);
}
