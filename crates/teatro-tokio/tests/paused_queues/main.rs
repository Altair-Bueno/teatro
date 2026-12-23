//! The conformance scenarios on a silo's own behaviour, its full grains, queues
//! and refusals,
//! on a tokio runtime with a paused clock.

extern crate alloc;

#[path = "../harness/paused.rs"]
mod harness;

mod conformance_paused {
    use crate::harness::Harness;

    teatro_conformance::conformance_tests!(Harness, local);

    teatro_conformance::conformance_tests!(Harness, queues);
}
