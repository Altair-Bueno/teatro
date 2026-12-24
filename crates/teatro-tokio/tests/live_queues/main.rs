//! The conformance scenarios on a silo's own behaviour, its full grains, queues
//! and refusals,
//! on a tokio runtime.

extern crate alloc;

#[path = "../harness/live.rs"]
mod harness;

mod conformance {
    use crate::harness::Harness;

    teatro_conformance::conformance_tests!(Harness, on_silo);

    teatro_conformance::conformance_tests!(Harness, queues);
}
