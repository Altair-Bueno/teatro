//! The conformance scenarios on a silo's own behaviour, its full grains, queues
//! and refusals,
//! on embassy, polled by a pool of futures.

extern crate alloc;

#[path = "../harness/clock.rs"]
mod clock;
#[path = "../harness/pooled.rs"]
mod harness;
#[path = "../harness/pool.rs"]
mod pool;

mod conformance {
    use crate::harness::Harness;

    teatro_conformance::conformance_tests!(Harness, on_silo);

    teatro_conformance::conformance_tests!(Harness, queues);

    teatro_conformance::fair_tests!(Harness);
}
