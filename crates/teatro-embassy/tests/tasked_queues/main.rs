//! The conformance scenarios on a silo's own behaviour, its full grains, queues
//! and refusals,
//! on a real embassy executor.

extern crate alloc;

#[path = "../harness/clock.rs"]
mod clock;
#[path = "../harness/tasked.rs"]
mod harness;

mod conformance_executor {
    use crate::harness::Harness;

    teatro_conformance::conformance_tests!(Harness, on_silo);

    teatro_conformance::conformance_tests!(Harness, queues);

    teatro_conformance::fair_tests!(Harness);
}
