//! The conformance scenarios on a silo's own behaviour, its full grains,
//! queues, refusals and stops,
//! on a tokio runtime with a paused clock.

extern crate alloc;

#[path = "../harness/paused.rs"]
mod harness;

mod conformance_paused {
    use crate::harness::Harness;

    teatro_conformance::conformance_tests!(Harness, on_silo);

    teatro_conformance::conformance_tests!(Harness, queues);

    teatro_conformance::conformance_tests!(Harness, stopping);
}
