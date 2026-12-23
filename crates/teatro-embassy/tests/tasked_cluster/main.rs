//! The conformance scenarios between silos and on an executor out of room,
//! on a real embassy executor.

extern crate alloc;

#[path = "../harness/clock.rs"]
mod clock;
#[path = "../harness/tasked.rs"]
mod harness;

mod conformance_executor {
    use crate::harness::Harness;

    teatro_conformance::conformance_tests!(Harness, cluster);

    teatro_conformance::conformance_tests!(Harness, room);
}
